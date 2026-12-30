//! Messages on their way: they wait in the store for the network, in order, also while the app is closed.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use futures_util::{StreamExt, stream};
use matrix_sdk::{
    Client, ComposerDraft, ComposerDraftType, Room, RoomMemberships, RoomState,
    attachment::{
        AttachmentConfig, AttachmentInfo, BaseAudioInfo, BaseFileInfo, BaseImageInfo,
        BaseVideoInfo, Thumbnail,
    },
    deserialized_responses::TimelineEvent,
    room::reply::ReplyError,
    ruma::{
        EventId, OwnedEventId, OwnedRoomId, OwnedTransactionId, OwnedUserId, RoomId, UInt,
        api::client::typing::create_typing_event::v3 as typing,
        events::{
            AnyMessageLikeEventContent, Mentions, MessageLikeEventType,
            room::member::SyncRoomMemberEvent,
        },
        serde::Raw,
    },
    send_queue::{AbstractProgress, LocalEcho, LocalEchoContent, RoomSendQueueUpdate, SendHandle},
};
use matrix_sdk_base::store::QueuedRequestKind;
use mime::Mime;
use serde_json::{Map, Value, json};
use tokio::{
    runtime::Handle,
    sync::{
        Mutex, OwnedMutexGuard,
        broadcast::{Receiver, error::RecvError},
        mpsc::{self, UnboundedReceiver, UnboundedSender},
        oneshot, watch,
    },
    time::{Instant, sleep_until, timeout_at},
};

use crate::{
    BridgeClient, SyncState,
    account_data::object,
    actions::soon,
    error::{BridgeError, Result, sdk},
    identities::changed_identities,
};

/// How long a room waits after the homeserver could not be reached, once the device is online.
const RETRY_DELAY: Duration = Duration::from_secs(3);
/// How long the homeserver has to tell who replaced their identity, before it is asked again.
const ASKING_TIME: Duration = Duration::from_secs(30);
/// How long something that goes past the queue waits for the device to be online, and may take then.
const ONLINE_TIME: Duration = Duration::from_secs(15);
const SENDING_TIME: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(50);
/// How long the homeserver has to tell how large a file may be.
const LIMIT_TIME: Duration = Duration::from_secs(30);
/// How long the homeserver shows a user as typing.
const TYPING_TIME: Duration = Duration::from_secs(30);

/// What the user is writing in a room.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Draft {
    pub text: String,
    /// The same with its formatting, as whom it mentions; the app writes and reads it.
    pub html: Option<String>,
}

/// A file to send, with what the app knows of it: the homeserver only sees it encrypted, so nobody else can tell.
#[derive(Debug, Clone, Default)]
pub struct OutgoingFile {
    pub name: String,
    /// Tells whether the message is of a picture, a video, a sound or another file.
    pub mime_type: String,
    pub data: Vec<u8>,
    /// Of a picture or a video, in pixels.
    pub size: Option<(u32, u32)>,
    /// Of a video or a sound.
    pub duration: Option<Duration>,
    /// A smaller picture to show before the file is loaded, for a picture or a video.
    pub thumbnail: Option<FileThumbnail>,
}

#[derive(Debug, Clone)]
pub struct FileThumbnail {
    pub mime_type: String,
    pub data: Vec<u8>,
    pub size: (u32, u32),
}

impl OutgoingFile {
    fn info(&self, mime_type: &Mime) -> AttachmentInfo {
        let size = Some(byte_count(&self.data));
        let width = self.size.map(|(width, _)| width.into());
        let height = self.size.map(|(_, height)| height.into());
        let duration = self.duration;
        match mime_type.type_() {
            mime::IMAGE => AttachmentInfo::Image(BaseImageInfo {
                size,
                width,
                height,
                ..BaseImageInfo::default()
            }),
            mime::VIDEO => AttachmentInfo::Video(BaseVideoInfo {
                size,
                width,
                height,
                duration,
                ..BaseVideoInfo::default()
            }),
            mime::AUDIO => AttachmentInfo::Audio(BaseAudioInfo {
                size,
                duration,
                ..BaseAudioInfo::default()
            }),
            _ => AttachmentInfo::File(BaseFileInfo { size }),
        }
    }
}

fn byte_count(data: &[u8]) -> UInt {
    UInt::new_saturating(data.len() as u64)
}

/// Which queues may be open.
#[derive(Default)]
pub(crate) struct SendingGate {
    /// Whether the device is online and knows who replaced their identity meanwhile.
    is_open: bool,
    /// The rooms where something is sent past the queue.
    held: HashSet<OwnedRoomId>,
    /// How many changes of who is in a room this device waits to hear of.
    changing: HashMap<OwnedRoomId, usize>,
}

impl SendingGate {
    pub(crate) fn may_open(&self, room_id: &RoomId) -> bool {
        self.is_open && !self.held.contains(room_id) && !self.changing.contains_key(room_id)
    }
}

/// Keeps anything from being encrypted for a room while the store may not know who is in it. Dropping it ends that, as
/// `open` does.
pub(crate) struct ClosedQueue {
    room: Option<Room>,
    gate: Arc<Mutex<SendingGate>>,
    sync_state: watch::Receiver<SyncState>,
    runtime: Handle,
}

impl ClosedQueue {
    /// What is being sent at this moment still goes.
    pub(crate) async fn new(client: &BridgeClient, room: Room) -> Self {
        let mut gate = client.sending_gate.lock().await;
        *gate.changing.entry(room.room_id().to_owned()).or_default() += 1;
        room.send_queue().set_enabled(false);
        Self {
            room: Some(room),
            gate: client.sending_gate.clone(),
            sync_state: client.sync_state(),
            runtime: Handle::current(),
        }
    }

    pub(crate) async fn open(mut self) {
        if let Some(room) = self.room.take() {
            Self::reopen(room, self.gate.clone(), self.sync_state.clone()).await;
        }
    }

    async fn reopen(
        room: Room,
        gate: Arc<Mutex<SendingGate>>,
        sync_state: watch::Receiver<SyncState>,
    ) {
        let mut gate = gate.lock().await;
        if let Some(changes) = gate.changing.get_mut(room.room_id()) {
            *changes -= 1;
            if *changes == 0 {
                gate.changing.remove(room.room_id());
            }
        }
        let is_online = *sync_state.borrow() == SyncState::Online;
        // When this fails, `keep_sending` looks at the queue again.
        let _ = update_queue(&room, is_online && gate.may_open(room.room_id())).await;
    }
}

impl Drop for ClosedQueue {
    fn drop(&mut self) {
        if let Some(room) = self.room.take() {
            let (gate, sync_state) = (self.gate.clone(), self.sync_state.clone());
            self.runtime.spawn(Self::reopen(room, gate, sync_state));
        }
    }
}

/// Opens the queue of a room again when what is sent past it ends, also when it is dropped or panics.
struct HeldQueue {
    /// Taken only by `drop`.
    alone: Option<OwnedMutexGuard<()>>,
    room: Room,
    gate: Arc<Mutex<SendingGate>>,
    sync_state: watch::Receiver<SyncState>,
    runtime: Handle,
}

impl Drop for HeldQueue {
    fn drop(&mut self) {
        let (alone, room) = (self.alone.take(), self.room.clone());
        let (gate, sync_state) = (self.gate.clone(), self.sync_state.clone());
        self.runtime.spawn(async move {
            let mut gate = gate.lock().await;
            gate.held.remove(room.room_id());
            let is_online = *sync_state.borrow() == SyncState::Online;
            // When this fails, `keep_sending` looks at the queue again.
            let _ = update_queue(&room, is_online && gate.may_open(room.room_id())).await;
            // Only now the next one may hold it.
            drop(alone);
        });
    }
}

/// A message of this device that the room does not have yet.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingMessage {
    pub transaction_id: String,
    /// When the user sent it, in milliseconds.
    pub created_at: u64,
    /// Its `type` and `content`.
    pub event: Value,
    pub state: PendingState,
    /// How much of a file is uploaded, in percent, once that began. The message itself goes after it. When the upload
    /// starts again after an error of the network, this stays where it was until there is more.
    pub uploaded: Option<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingState {
    Sending,
    /// For the network, for a message before it that failed, or for the user to accept the new identity of someone in
    /// the room.
    Waiting,
    /// The homeserver refused it, or it could not be encrypted: `retry` or `cancel` it. Those after it wait.
    Failed,
}

impl BridgeClient {
    /// Queues a message; never in clear, never from a device that is not verified, and never to someone who replaced their
    /// identity (`changed_identities`). It needs no network: what the store knows decides. It goes once a sync was
    /// answered. Returns its transaction ID.
    ///
    /// Refuses `m.reaction`, which the SDK sends in clear, as every Matrix client does.
    pub async fn send(
        &self,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
    ) -> Result<String> {
        if MessageLikeEventType::from(event_type) == MessageLikeEventType::Reaction {
            return Err(BridgeError::NeverEncrypted);
        }
        let content: Raw<AnyMessageLikeEventContent> = object(content)?;
        let gate = self.sending_gate.lock().await;
        let may_open = self.is_online() && gate.may_open(room_id);
        let room = self.writable_room(room_id, may_open).await?;
        let handle = room
            .send_queue()
            .send_raw(content, event_type.to_owned())
            .await
            .map_err(sdk)?;
        Ok(handle.transaction_id().to_string())
    }

    /// Queues a file as `send` does a message. The store keeps it until it is uploaded. With `reply_to` it answers a
    /// message, whose sender it mentions unless that is the user; that message must be known to the device or, with
    /// network, the homeserver.
    ///
    /// One over `max_upload_size` is not uploaded: it is `Failed` and holds those after it, so check before.
    pub async fn send_file(
        &self,
        room_id: &RoomId,
        file: OutgoingFile,
        reply_to: Option<OwnedEventId>,
    ) -> Result<String> {
        let mime_type: Mime = file.mime_type.parse().map_err(sdk)?;
        let info = file.info(&mime_type);
        let thumbnail = match file.thumbnail {
            Some(thumbnail) => Some(Thumbnail {
                size: byte_count(&thumbnail.data),
                content_type: thumbnail.mime_type.parse().map_err(sdk)?,
                width: thumbnail.size.0.into(),
                height: thumbnail.size.1.into(),
                data: thumbnail.data,
            }),
            None => None,
        };
        let mut config = AttachmentConfig::new().info(info).thumbnail(thumbnail);
        if let Some(event_id) = reply_to {
            // The SDK would look for it while the file is queued, which holds everything else that is sent.
            let sender = self.sender_of(room_id, &event_id).await?;
            let relation = json!({ "m.in_reply_to": { "event_id": event_id } });
            config = config
                .mentions(sender.map(|sender| Mentions::with_user_ids([sender])))
                .extra_content(Some(Map::from_iter([(
                    "m.relates_to".to_owned(),
                    relation,
                )])));
        }
        let gate = self.sending_gate.lock().await;
        let may_open = self.is_online() && gate.may_open(room_id);
        let room = self.writable_room(room_id, may_open).await?;
        let queue = room.send_queue();
        // Boxed, as its type is too deep for the compiler.
        let handle = Box::pin(queue.send_attachment(file.name, mime_type, file.data, config))
            .await
            .map_err(sdk)?;
        Ok(handle.transaction_id().to_string())
    }

    /// The size of the largest file the homeserver takes, in bytes. It needs the network once.
    pub async fn max_upload_size(&self) -> Result<u64> {
        // The SDK tries for a quarter of an hour, and what is uploaded waits for this answer too.
        let size = self.client.load_or_fetch_max_upload_size();
        let size = tokio::time::timeout(LIMIT_TIME, size).await;
        Ok(size.map_err(sdk)?.map_err(sdk)?.into())
    }

    /// Who sent a message that is answered; none for the user, who is not to mention themselves.
    async fn sender_of(&self, room_id: &RoomId, event_id: &EventId) -> Result<Option<OwnedUserId>> {
        let room = self.room(room_id)?;
        let event = room.load_or_fetch_event(event_id, Some(soon())).await;
        let event = event.map_err(sdk)?;
        if matches!(event.raw().get_field::<Value>("state_key"), Ok(Some(_))) {
            return Err(sdk(ReplyError::StateEvent));
        }
        let sender = event.sender().ok_or(ReplyError::Deserialization);
        let sender = sender.map_err(sdk)?;
        Ok((sender != room.own_user_id()).then_some(sender))
    }

    /// Tries a message that failed again. One that is no longer pending is left alone.
    pub async fn retry(&self, room_id: &RoomId, transaction_id: &str) -> Result<()> {
        let room = self.room(room_id)?;
        let gate = self.sending_gate.lock().await;
        let may_open = self.is_online() && gate.may_open(room_id);
        if let Some(handle) = handle(&room, transaction_id).await? {
            // Before, as this wakes the queue.
            update_queue(&room, may_open).await?;
            handle.unwedge().await.map_err(sdk)?;
        }
        Ok(())
    }

    /// Drops a pending message. Tells whether it was still there; one on its way at that moment is taken back.
    pub async fn cancel(&self, room_id: &RoomId, transaction_id: &str) -> Result<bool> {
        let room = self.room(room_id)?;
        let gate = self.sending_gate.lock().await;
        let may_open = self.is_online() && gate.may_open(room_id);
        match handle(&room, transaction_id).await? {
            Some(handle) => {
                // Before, as this wakes the queue.
                update_queue(&room, may_open).await?;
                handle.abort().await.map_err(sdk)
            }
            None => Ok(false),
        }
    }

    /// Tells the others that the user types, for 30 seconds: say it again before then while they do.
    pub async fn typing(&self, room_id: &RoomId, is_typing: bool) -> Result<()> {
        let room = self.room(room_id)?;
        let state = if is_typing {
            typing::Typing::Yes(typing::TypingInfo::new(TYPING_TIME))
        } else {
            typing::Typing::No
        };
        let request =
            typing::Request::new(room.own_user_id().to_owned(), room_id.to_owned(), state);
        self.client.send(request).await.map_err(sdk)?;
        Ok(())
    }

    /// What the user was writing in a room, from the encrypted store.
    pub async fn draft(&self, room_id: &RoomId) -> Result<Draft> {
        let draft = self
            .room(room_id)?
            .load_composer_draft(None)
            .await
            .map_err(sdk)?;
        Ok(draft.map_or_else(Draft::default, |draft| Draft {
            text: draft.plain_text,
            html: draft.html_text,
        }))
    }

    /// Keeps what the user is writing in a room; an empty text removes it.
    pub async fn save_draft(&self, room_id: &RoomId, draft: Draft) -> Result<()> {
        let room = self.room(room_id)?;
        if draft.text.is_empty() {
            return room.clear_composer_draft(None).await.map_err(sdk);
        }
        let draft = ComposerDraft {
            plain_text: draft.text,
            html_text: draft.html,
            draft_type: ComposerDraftType::NewMessage,
            attachments: Vec::new(),
        };
        room.save_composer_draft(draft, None).await.map_err(sdk)
    }

    /// Removes what the user was writing in every room.
    pub async fn clear_drafts(&self) -> Result<()> {
        for room in self.client.rooms() {
            room.clear_composer_draft(None).await.map_err(sdk)?;
        }
        Ok(())
    }

    /// Waits until a sync told who replaced their identity.
    pub(crate) async fn knows_identities(&self) -> Result<()> {
        let known = async {
            while !self.knows_identities_now().await {
                tokio::time::sleep(POLL).await;
            }
        };
        let known = tokio::time::timeout(ONLINE_TIME, known).await;
        known.map_err(|_| BridgeError::SyncTimeout)
    }

    /// Runs `send`, which encrypts for a room, with nothing else encrypted for it meanwhile: the SDK panics when two
    /// messages are encrypted at once and the first one uses the room key up, and its queue never sends again then.
    /// It fails when the sync stopped before its turn came.
    pub(crate) async fn send_alone<T>(
        &self,
        room_id: &RoomId,
        send: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let deadline = Instant::now() + SENDING_TIME;
        let alone = {
            let mut rooms = self.sending_alone.lock().expect("sending lock");
            rooms.entry(room_id.to_owned()).or_default().clone()
        };
        let alone = timeout_at(deadline, alone.lock_owned()).await;
        let _held = HeldQueue {
            alone: Some(alone.map_err(sdk)?),
            room: self.room(room_id)?,
            gate: self.sending_gate.clone(),
            sync_state: self.sync_state(),
            runtime: Handle::current(),
        };
        let sent = timeout_at(deadline, async {
            self.hold_queue(room_id).await?;
            if !self.knows_identities_now().await {
                return Err(BridgeError::SyncTimeout);
            }
            send.await
        });
        sent.await.map_err(sdk).flatten()
    }

    /// Closes the queue of a room between two of its messages, once this device heard of every change of who is in the room
    /// that it made. Both are looked at with the gate locked: a change that begins while this waits is waited for too.
    async fn hold_queue(&self, room_id: &RoomId) -> Result<()> {
        let room = self.room(room_id)?;
        let queue = room.send_queue();
        let mut changing_since = None;
        loop {
            {
                let mut gate = self.sending_gate.lock().await;
                if gate.changing.contains_key(room_id) {
                    let since = *changing_since.get_or_insert_with(Instant::now);
                    if since.elapsed() > ONLINE_TIME {
                        return Err(BridgeError::SyncTimeout);
                    }
                } else {
                    changing_since = None;
                    let store = self.client.state_store();
                    let requests = store.load_send_queue_requests(room_id).await.map_err(sdk)?;
                    // A file is not encrypted with the room key, only its message is, which goes after it.
                    let is_encrypting = queue.is_enabled()
                        && requests.first().is_some_and(|request| {
                            !request.is_wedged()
                                && !matches!(request.kind, QueuedRequestKind::MediaUpload { .. })
                        });
                    if !is_encrypting {
                        gate.held.insert(room_id.to_owned());
                        queue.set_enabled(false);
                        return Ok(());
                    }
                }
            }
            tokio::time::sleep(POLL).await;
        }
    }

    pub(crate) async fn knows_identities_now(&self) -> bool {
        self.is_online() && self.sending_gate.lock().await.is_open
    }

    /// `keep_sending` takes a moment to note in the gate that the network is gone.
    fn is_online(&self) -> bool {
        *self.sync_state().borrow() == SyncState::Online
    }

    /// The room, with its queue ready. To be called with the `sending_gate` held.
    pub(crate) async fn writable_room(&self, room_id: &RoomId, may_open: bool) -> Result<Room> {
        self.require_known_verified().await?;
        let room = self.room(room_id)?;
        if room.state() != RoomState::Joined {
            return Err(BridgeError::NotJoined);
        }
        // A sync brings all state of a room, so one whose encryption is still unknown has none, or was not synced yet.
        if !room.encryption_state().is_encrypted() {
            return Err(BridgeError::RoomNotEncrypted);
        }
        if !changed_identities(&room).await?.is_empty() {
            return Err(BridgeError::IdentityChanged);
        }
        // Before a sync nobody knows whether someone changed theirs meanwhile: `keep_sending` opens the queue then.
        room.send_queue().set_enabled(may_open);
        Ok(room)
    }
}

async fn handle(room: &Room, transaction_id: &str) -> Result<Option<SendHandle>> {
    let (echoes, _) = room.send_queue().subscribe().await.map_err(sdk)?;
    Ok(echoes
        .into_iter()
        .filter(|echo| echo.transaction_id == transaction_id)
        .find_map(|echo| match echo.content {
            LocalEchoContent::Event { send_handle, .. } => Some(send_handle),
            _ => None,
        }))
}

/// Sends what waits in the store, while the device is online. The SDK stops the queue of a room when the network fails;
/// this starts it again. It holds back what goes to someone who replaced their identity.
pub(crate) async fn keep_sending(
    client: Client,
    gate: Arc<Mutex<SendingGate>>,
    mut sync_state: watch::Receiver<SyncState>,
) {
    let mut errors = client.send_queue().subscribe_errors();
    client.send_queue().enable_upload_progress(true);
    let encryption = client.encryption();
    let Ok(identities) = encryption.user_identities_stream().await else {
        return;
    };
    let mut identities = identities.boxed();
    let (came, mut members) = mpsc::unbounded_channel();
    let handler = client.add_event_handler(move |_: SyncRoomMemberEvent| {
        let _ = came.send(());
        std::future::ready(())
    });
    let _handler = client.event_handler_drop_guard(handler);
    let mut may_open = false;
    let mut retry_at = None;
    loop {
        tokio::select! {
            changed = sync_state.changed() => {
                if changed.is_err() {
                    return;
                }
                sync_state.mark_unchanged();
                // Also when it is online again already: who replaced their identity meanwhile is not known yet.
                may_open = false;
                update_queues(&client, &gate, may_open).await;
            }
            update = identities.next() => if update.is_none() { return },
            _ = members.recv() => while members.try_recv().is_ok() {},
            error = errors.recv() => {
                match error {
                    Ok(error) if !error.is_recoverable => {}
                    Ok(_) | Err(RecvError::Lagged(_)) => {
                        retry_at.get_or_insert_with(|| Instant::now() + RETRY_DELAY);
                    }
                    Err(RecvError::Closed) => return,
                }
                continue;
            }
            () = sleep_until(retry_at.unwrap_or_else(Instant::now)), if retry_at.is_some() => {
                retry_at = None;
            }
        }
        if *sync_state.borrow() == SyncState::Online && !may_open {
            // The sync may stop, or the network go, while this waits for the answers.
            may_open = ask_identities(&client).await && !sync_state.has_changed().unwrap_or(true);
            if !may_open {
                retry_at.get_or_insert_with(|| Instant::now() + RETRY_DELAY);
            }
        }
        update_queues(&client, &gate, may_open).await;
    }
}

/// Asks who the people that messages wait for are now. The SDK does so after a sync, but does not tell when that failed,
/// and the queue would then ask only when it is too late to hold a message back.
async fn ask_identities(client: &Client) -> bool {
    let Ok(rooms) = client.state_store().load_rooms_with_unsent_requests().await else {
        return false;
    };
    let mut users = HashSet::new();
    for room in rooms.iter().filter_map(|room| client.get_room(room)) {
        let Ok(members) = room.members_no_sync(RoomMemberships::ACTIVE).await else {
            return false;
        };
        users.extend(members.iter().map(|member| member.user_id().to_owned()));
    }
    let encryption = client.encryption();
    let asked = stream::iter(users)
        .map(|user| {
            let encryption = encryption.clone();
            async move { encryption.request_user_identity(&user).await.is_ok() }
        })
        .buffer_unordered(8)
        .all(std::future::ready);
    tokio::time::timeout(ASKING_TIME, asked).await == Ok(true)
}

/// Closes the queues of the rooms with someone who replaced their identity and, when they may be open, opens the others.
async fn update_queues(client: &Client, gate: &Mutex<SendingGate>, is_open: bool) {
    let mut gate = gate.lock().await;
    gate.is_open = is_open;
    let rooms = client.state_store().load_rooms_with_unsent_requests().await;
    for room in rooms.into_iter().flatten() {
        if let Some(room) = client.get_room(&room) {
            // What the store cannot tell waits: the queue is closed then.
            let _ = update_queue(&room, gate.may_open(room.room_id())).await;
        }
    }
}

async fn update_queue(room: &Room, may_open: bool) -> Result<()> {
    let changed = changed_identities(room).await;
    let is_safe = changed.as_ref().is_ok_and(Vec::is_empty);
    room.send_queue().set_enabled(may_open && is_safe);
    changed.map(|_| ())
}

/// The pending messages of a room, for its timeline. The queue drops a message a moment before the room has it: here it
/// stays until then, so it is always in one of the two.
pub(crate) struct Outbox {
    room: Room,
    updates: UnboundedReceiver<QueueUpdate>,
    /// Asks `forward` for what the queue told until now.
    asks: UnboundedSender<oneshot::Sender<()>>,
    pending: Vec<PendingMessage>,
    /// The transaction IDs of the events it sent.
    sent: HashMap<String, String>,
    cancelled: HashSet<String>,
    /// How much of the file of each transaction is uploaded, in percent.
    uploaded: HashMap<String, u8>,
}

type QueueUpdate = std::result::Result<RoomSendQueueUpdate, RecvError>;

/// Hands the updates of a queue on. The SDK tells of every few kilobytes of a file and keeps only the latest updates, so
/// while the store is read those that tell more could be lost: only each new percent is handed on.
///
/// Who asks gets an answer once everything the queue told until then was handed on.
async fn forward(
    mut updates: Receiver<RoomSendQueueUpdate>,
    to: UnboundedSender<QueueUpdate>,
    mut asked: UnboundedReceiver<oneshot::Sender<()>>,
) {
    let mut uploaded = HashMap::new();
    loop {
        let update = tokio::select! {
            biased;
            update = updates.recv() => update,
            Some(answer) = asked.recv() => {
                let _ = answer.send(());
                continue;
            }
            () = to.closed() => return,
        };
        match &update {
            Ok(RoomSendQueueUpdate::MediaUpload {
                related_to,
                file: None,
                progress,
                ..
            }) => {
                // The SDK counts another attempt beside the one before, so it tells less at first.
                let percent = percent(*progress);
                if uploaded
                    .get(related_to)
                    .is_some_and(|before| percent <= *before)
                {
                    continue;
                }
                uploaded.insert(related_to.clone(), percent);
            }
            Ok(
                RoomSendQueueUpdate::SendError { transaction_id, .. }
                | RoomSendQueueUpdate::SentEvent { transaction_id, .. }
                | RoomSendQueueUpdate::CancelledLocalEvent { transaction_id },
            ) => {
                uploaded.remove(transaction_id);
            }
            _ => {}
        }
        let is_closed = matches!(update, Err(RecvError::Closed));
        if to.send(update).is_err() || is_closed {
            return;
        }
    }
}

/// The SDK does not know the total at first.
fn percent(progress: AbstractProgress) -> u8 {
    let percent = (progress.current as u128 * 100).checked_div(progress.total as u128);
    percent.map_or(0, |percent| percent.min(100) as u8)
}

/// What an update of the queue means for what is pending.
#[derive(PartialEq, Eq)]
enum Noted {
    Queue,
    /// More of a file is uploaded; what is in the queue stays the same.
    Progress,
    Closed,
}

impl Outbox {
    pub(crate) async fn open(room: Room) -> Result<Self> {
        let (_, updates) = room.send_queue().subscribe().await.map_err(sdk)?;
        let (sender, receiver) = mpsc::unbounded_channel();
        let (asks, asked) = mpsc::unbounded_channel();
        tokio::spawn(forward(updates, sender, asked));
        Ok(Self {
            room,
            updates: receiver,
            asks,
            pending: Vec::new(),
            sent: HashMap::new(),
            cancelled: HashSet::new(),
            uploaded: HashMap::new(),
        })
    }

    /// Waits until something may have changed. False when the client is closing.
    pub(crate) async fn changed(&mut self) -> bool {
        let update = self.updates.recv().await;
        self.note(update.unwrap_or(Err(RecvError::Closed))) != Noted::Closed
    }

    fn note(&mut self, update: std::result::Result<RoomSendQueueUpdate, RecvError>) -> Noted {
        match update {
            Ok(RoomSendQueueUpdate::SentEvent {
                transaction_id,
                event_id,
            }) => {
                self.sent
                    .insert(event_id.to_string(), transaction_id.to_string());
            }
            Ok(RoomSendQueueUpdate::CancelledLocalEvent { transaction_id }) => {
                self.cancelled.insert(transaction_id.to_string());
            }
            Ok(RoomSendQueueUpdate::MediaUpload {
                related_to,
                file,
                progress,
                ..
            }) => {
                let uploaded = self.uploaded.entry(related_to.to_string()).or_default();
                let percent = percent(progress);
                // What is uploaded for good may be only the thumbnail.
                *uploaded = file.as_ref().map_or(percent, |_| percent.max(*uploaded));
                if file.is_none() {
                    return Noted::Progress;
                }
            }
            Ok(_) => {}
            // What became of them was missed; the queue tells which are left.
            Err(RecvError::Lagged(_)) => self.pending.clear(),
            Err(RecvError::Closed) => return Noted::Closed,
        }
        Noted::Queue
    }

    /// Notes the updates that are there already. Tells whether the queue changed.
    async fn note_waiting(&mut self) -> bool {
        let (answer, told) = oneshot::channel();
        if self.asks.send(answer).is_ok() {
            // Without an answer the client is closing.
            let _ = told.await;
        }
        let mut any = false;
        loop {
            let Ok(update) = self.updates.try_recv() else {
                return any;
            };
            let noted = self.note(update);
            any |= noted == Noted::Queue;
        }
    }

    /// What is pending beside `events`, which must have been read before this is called.
    pub(crate) async fn beside(&mut self, events: &[TimelineEvent]) -> Result<Vec<PendingMessage>> {
        let queue = self.room.send_queue();
        // What the queue tells while it is read may be missing from what was read, so it is read again then.
        let echoes = loop {
            let (mut echoes, _) = queue.subscribe().await.map_err(sdk)?;
            let order = self.queue_order().await?;
            // One that is not there was just uploaded or sent, so it comes first.
            echoes.sort_by_key(|echo| order.get(&echo.transaction_id));
            if !self.note_waiting().await {
                break echoes;
            }
        };
        let mut queued = pending(echoes, queue.is_enabled());
        let mut before: HashMap<_, _> = self
            .pending
            .iter()
            .map(|message| (message.transaction_id.as_str(), message))
            .collect();
        for message in &mut queued {
            // The SDK gives a file a new time once it is uploaded.
            if let Some(known) = before.remove(message.transaction_id.as_str()) {
                message.created_at = known.created_at;
            }
        }
        // What the queue dropped was sent before what it still has.
        let mut all: Vec<_> = self
            .pending
            .iter()
            .filter(|message| before.contains_key(message.transaction_id.as_str()))
            .cloned()
            .collect();
        all.extend(queued);
        all.retain(|message| !self.cancelled.contains(&message.transaction_id));
        if !all.is_empty() {
            // An event may come before the queue tells that it was sent.
            self.sent.extend(events.iter().filter_map(sent_as));
            let arrived: HashSet<_> = events
                .iter()
                .filter_map(|event| self.sent.get(event.event_id()?.as_str()))
                .collect();
            all.retain(|message| !arrived.contains(&message.transaction_id));
        }
        self.cancelled.clear();
        for message in &mut all {
            // What the message says is certain: an empty file has no progress to tell.
            let uploaded = self.uploaded.get(&message.transaction_id).copied();
            message.uploaded = message.uploaded.or(uploaded);
        }
        self.uploaded
            .retain(|id, _| all.iter().any(|message| message.transaction_id == *id));
        self.pending.clone_from(&all);
        Ok(all)
    }

    /// The place of each message in the queue. The SDK lists the files that are not uploaded yet after everything else.
    async fn queue_order(&self) -> Result<HashMap<OwnedTransactionId, usize>> {
        let client = self.room.client();
        let requests = client
            .state_store()
            .load_send_queue_requests(self.room.room_id())
            .await
            .map_err(sdk)?;
        let ids = requests.into_iter().map(|request| match request.kind {
            QueuedRequestKind::MediaUpload { related_to, .. } => related_to,
            _ => request.transaction_id,
        });
        Ok(ids.enumerate().map(|(place, id)| (id, place)).collect())
    }

    /// What an event was as a pending message, for one that was since the timeline opened.
    pub(crate) fn transaction_id(&self, event_id: &str) -> Option<String> {
        self.sent.get(event_id).cloned()
    }
}

/// The ID of an event and its transaction ID, when this device sent it.
fn sent_as(event: &TimelineEvent) -> Option<(String, String)> {
    let unsigned: Value = event.raw().get_field("unsigned").ok()??;
    let transaction_id = unsigned.get("transaction_id")?.as_str()?;
    Some((event.event_id()?.to_string(), transaction_id.to_owned()))
}

fn pending(echoes: Vec<LocalEcho>, is_enabled: bool) -> Vec<PendingMessage> {
    let mut is_blocked = !is_enabled;
    echoes
        .into_iter()
        .filter_map(|echo| {
            let LocalEchoContent::Event {
                serialized_event,
                send_handle,
                send_error,
            } = echo.content
            else {
                return None;
            };
            let (content, event_type) = serialized_event.into_raw();
            let content: Value = content.deserialize_as_unchecked().ok()?;
            let state = if send_error.is_some() {
                is_blocked = true;
                PendingState::Failed
            } else if is_blocked {
                PendingState::Waiting
            } else {
                PendingState::Sending
            };
            Some(PendingMessage {
                transaction_id: echo.transaction_id.to_string(),
                created_at: send_handle.created_at.get().into(),
                // As when the room was opened again after the upload.
                uploaded: is_uploaded(&content).then_some(100),
                event: json!({ "type": event_type, "content": content }),
                state,
            })
        })
        .collect()
}

/// Whether the file of a message has its address on the homeserver. The SDK gives it one of its own before.
fn is_uploaded(content: &Value) -> bool {
    let url = content["file"]["url"].as_str().or(content["url"].as_str());
    url.is_some_and(|url| !url.starts_with("mxc://send-queue.localhost/"))
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::{OwnedEventId, OwnedTransactionId};
    use tokio::sync::{broadcast, mpsc, oneshot};

    use super::{AbstractProgress, RoomSendQueueUpdate, forward, percent};

    #[tokio::test]
    async fn a_large_upload_does_not_push_other_updates_out() {
        let (sender, updates) = broadcast::channel(32);
        let (to, mut told) = mpsc::unbounded_channel();
        let (_asks, asked) = mpsc::unbounded_channel();
        let forwarding = tokio::spawn(forward(updates, to, asked));
        let id = OwnedTransactionId::from("a");
        for current in 0..=5000 {
            let progress = AbstractProgress {
                current,
                total: 5000,
            };
            let update = RoomSendQueueUpdate::MediaUpload {
                related_to: id.clone(),
                file: None,
                index: 0,
                progress,
            };
            sender.send(update).unwrap();
            if current == 10 {
                // Of another message.
                let sent = RoomSendQueueUpdate::SentEvent {
                    transaction_id: OwnedTransactionId::from("b"),
                    event_id: OwnedEventId::try_from("$b").unwrap(),
                };
                sender.send(sent).unwrap();
            }
            tokio::task::yield_now().await;
        }
        // Nobody read them meanwhile.
        let (mut percents, mut sent) = (Vec::new(), 0);
        while let Ok(update) = told.try_recv() {
            match update.unwrap() {
                RoomSendQueueUpdate::MediaUpload { progress, .. } => {
                    percents.push(percent(progress));
                }
                _ => sent += 1,
            }
        }
        assert_eq!(percents, (0..=100).collect::<Vec<u8>>());
        assert_eq!(sent, 1);

        drop(told);
        forwarding.await.unwrap();
        let unknown = AbstractProgress {
            current: 0,
            total: 0,
        };
        assert_eq!(percent(unknown), 0);
    }

    #[test]
    fn the_percent_of_a_huge_file_is_right() {
        // A 32-bit device counts in 32 bits, where 43 MB times 100 is too much.
        let progress = AbstractProgress {
            current: usize::MAX / 4 * 3,
            total: usize::MAX / 4 * 4,
        };
        assert_eq!(percent(progress), 75);
    }

    #[tokio::test]
    async fn who_asks_has_everything_the_queue_told_before() {
        let (sender, updates) = broadcast::channel(32);
        let (to, mut told) = mpsc::unbounded_channel();
        let (asks, asked) = mpsc::unbounded_channel();
        tokio::spawn(forward(updates, to, asked));
        let id = OwnedTransactionId::from("a");
        let upload = |current| RoomSendQueueUpdate::MediaUpload {
            related_to: id.clone(),
            file: None,
            index: 0,
            progress: AbstractProgress {
                current,
                total: 100,
            },
        };
        // Another attempt begins at less than the one before.
        for current in [10, 60, 30, 59, 61] {
            sender.send(upload(current)).unwrap();
        }
        let cancelled = RoomSendQueueUpdate::CancelledLocalEvent {
            transaction_id: id.clone(),
        };
        sender.send(cancelled).unwrap();
        let (answer, answered) = oneshot::channel();
        asks.send(answer).unwrap();
        answered.await.unwrap();
        let mut percents = Vec::new();
        while let Ok(Ok(RoomSendQueueUpdate::MediaUpload { progress, .. })) = told.try_recv() {
            percents.push(percent(progress));
        }
        assert_eq!(percents, [10, 60, 61]);
        // The last one was told as well: it ended the loop.
        assert!(told.try_recv().is_err());
    }
}
