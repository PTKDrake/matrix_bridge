//! Messages on their way: they wait in the store for the network, in order, also while the app is closed.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use futures_util::StreamExt;
use matrix_sdk::{
    Client, ComposerDraft, ComposerDraftType, Room, RoomState,
    attachment::{
        AttachmentConfig, AttachmentInfo, BaseAudioInfo, BaseFileInfo, BaseImageInfo,
        BaseVideoInfo, Thumbnail,
    },
    deserialized_responses::TimelineEvent,
    room::reply::{EnforceThread, Reply},
    ruma::{
        OwnedEventId, OwnedTransactionId, RoomId, UInt,
        api::client::typing::create_typing_event::v3 as typing,
        events::{AnyMessageLikeEventContent, MessageLikeEventType, room::message::AddMentions},
        serde::Raw,
    },
    send_queue::{AbstractProgress, LocalEcho, LocalEchoContent, RoomSendQueueUpdate, SendHandle},
};
use matrix_sdk_base::store::QueuedRequestKind;
use mime::Mime;
use serde_json::{Value, json};
use tokio::{
    sync::{
        Mutex,
        broadcast::{Receiver, error::RecvError},
        mpsc::{self, UnboundedReceiver, UnboundedSender},
        watch,
    },
    time::{Instant, sleep_until},
};

use crate::{
    BridgeClient, SyncState,
    error::{BridgeError, Result, sdk},
    identities::changed_identities,
};

/// How long a room waits after the homeserver could not be reached, once the device is online.
const RETRY_DELAY: Duration = Duration::from_secs(3);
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

/// A message of this device that the room does not have yet.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingMessage {
    pub transaction_id: String,
    /// When the user sent it, in milliseconds.
    pub created_at: u64,
    /// Its `type` and `content`.
    pub event: Value,
    pub state: PendingState,
    /// How much of a file is uploaded, in percent, once that began. The message itself goes after it.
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
        let _gate = self.sending_gate.lock().await;
        let room = self.writable_room(room_id).await?;
        let content = Raw::new(content)
            .map_err(sdk)?
            .cast_unchecked::<AnyMessageLikeEventContent>();
        let handle = room
            .send_queue()
            .send_raw(content, event_type.to_owned())
            .await
            .map_err(sdk)?;
        Ok(handle.transaction_id().to_string())
    }

    /// Queues a file as `send` does a message. The store keeps it until it is uploaded. With `reply_to` it answers a
    /// message, whose sender it mentions; that message must be known to the device or, with network, the homeserver.
    ///
    /// One over `max_upload_size` is refused only once it is uploaded, and holds those after it: check before.
    pub async fn send_file(
        &self,
        room_id: &RoomId,
        file: OutgoingFile,
        reply_to: Option<OwnedEventId>,
    ) -> Result<String> {
        let _gate = self.sending_gate.lock().await;
        let room = self.writable_room(room_id).await?;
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
        let queue = room.send_queue();
        let config = AttachmentConfig::new()
            .info(info)
            .thumbnail(thumbnail)
            .reply(reply_to.map(|event_id| Reply {
                event_id,
                enforce_thread: EnforceThread::Unthreaded,
                add_mentions: AddMentions::Yes,
            }));
        // Boxed, as its type is too deep for the compiler.
        let handle = Box::pin(queue.send_attachment(file.name, mime_type, file.data, config))
            .await
            .map_err(sdk)?;
        Ok(handle.transaction_id().to_string())
    }

    /// The size of the largest file the homeserver takes, in bytes. It needs the network once.
    pub async fn max_upload_size(&self) -> Result<u64> {
        let size = self.client.load_or_fetch_max_upload_size().await;
        Ok(size.map_err(sdk)?.into())
    }

    /// Tries a message that failed again. One that is no longer pending is left alone.
    pub async fn retry(&self, room_id: &RoomId, transaction_id: &str) -> Result<()> {
        let room = self.room(room_id)?;
        if let Some(handle) = handle(&room, transaction_id).await? {
            handle.unwedge().await.map_err(sdk)?;
            let _gate = self.sending_gate.lock().await;
            if self.is_online() && changed_identities(&room).await?.is_empty() {
                room.send_queue().set_enabled(true);
            }
        }
        Ok(())
    }

    /// Drops a pending message. Tells whether it was still there; one on its way at that moment is taken back.
    pub async fn cancel(&self, room_id: &RoomId, transaction_id: &str) -> Result<bool> {
        let room = self.room(room_id)?;
        match handle(&room, transaction_id).await? {
            Some(handle) => handle.abort().await.map_err(sdk),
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

    fn is_online(&self) -> bool {
        *self.sync_state().borrow() == SyncState::Online
    }

    /// The room, with its queue ready. To be called with the `sending_gate`.
    pub(crate) async fn writable_room(&self, room_id: &RoomId) -> Result<Room> {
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
        room.send_queue().set_enabled(self.is_online());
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
    gate: Arc<Mutex<()>>,
    mut sync_state: watch::Receiver<SyncState>,
) {
    let mut errors = client.send_queue().subscribe_errors();
    client.send_queue().enable_upload_progress(true);
    let encryption = client.encryption();
    let Ok(identities) = encryption.user_identities_stream().await else {
        return;
    };
    let mut identities = identities.boxed();
    let mut is_online = false;
    let mut retry_at = None;
    loop {
        tokio::select! {
            changed = sync_state.changed() => {
                if changed.is_err() {
                    return;
                }
                let was_online = is_online;
                is_online = *sync_state.borrow_and_update() == SyncState::Online;
                if is_online && !was_online {
                    update_queues(&client, &gate, is_online).await;
                }
            }
            update = identities.next() => {
                if update.is_none() {
                    return;
                }
                update_queues(&client, &gate, is_online).await;
            }
            error = errors.recv() => match error {
                Ok(error) if !error.is_recoverable => {}
                Ok(_) | Err(RecvError::Lagged(_)) => {
                    retry_at.get_or_insert_with(|| Instant::now() + RETRY_DELAY);
                }
                Err(RecvError::Closed) => return,
            },
            () = sleep_until(retry_at.unwrap_or_else(Instant::now)), if retry_at.is_some() => {
                retry_at = None;
                update_queues(&client, &gate, is_online).await;
            }
        }
    }
}

/// Closes the queues of the rooms with someone who replaced their identity and, while online, opens the others.
async fn update_queues(client: &Client, gate: &Mutex<()>, is_online: bool) {
    let _gate = gate.lock().await;
    let rooms = client.state_store().load_rooms_with_unsent_requests().await;
    for room in rooms.into_iter().flatten() {
        let Some(room) = client.get_room(&room) else {
            continue;
        };
        // What the store cannot tell waits.
        let is_safe = changed_identities(&room)
            .await
            .is_ok_and(|changed| changed.is_empty());
        if !is_safe {
            room.send_queue().set_enabled(false);
        } else if is_online {
            room.send_queue().set_enabled(true);
        }
    }
}

/// The pending messages of a room, for its timeline. The queue drops a message a moment before the room has it: here it
/// stays until then, so it is always in one of the two.
pub(crate) struct Outbox {
    room: Room,
    updates: UnboundedReceiver<QueueUpdate>,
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
async fn forward(mut updates: Receiver<RoomSendQueueUpdate>, to: UnboundedSender<QueueUpdate>) {
    let mut uploaded = HashMap::new();
    loop {
        let update = tokio::select! {
            update = updates.recv() => update,
            () = to.closed() => return,
        };
        if let Ok(RoomSendQueueUpdate::MediaUpload {
            related_to,
            file: None,
            progress,
            ..
        }) = &update
        {
            let percent = percent(*progress);
            if uploaded.insert(related_to.clone(), percent) == Some(percent) {
                continue;
            }
        }
        let is_closed = matches!(update, Err(RecvError::Closed));
        if to.send(update).is_err() || is_closed {
            return;
        }
    }
}

/// The SDK does not know the total at first.
fn percent(progress: AbstractProgress) -> u8 {
    let percent = (progress.current * 100).checked_div(progress.total);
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
        tokio::spawn(forward(updates, sender));
        Ok(Self {
            room,
            updates: receiver,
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
                self.uploaded
                    .insert(related_to.to_string(), percent(progress));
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
    fn note_waiting(&mut self) -> bool {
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
            if !self.note_waiting() {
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
            message.uploaded = self.uploaded.get(&message.transaction_id).copied();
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
                event: json!({ "type": event_type, "content": content }),
                state,
                uploaded: None,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::{OwnedEventId, OwnedTransactionId};
    use tokio::sync::{broadcast, mpsc};

    use super::{AbstractProgress, RoomSendQueueUpdate, forward, percent};

    #[tokio::test]
    async fn a_large_upload_does_not_push_other_updates_out() {
        let (sender, updates) = broadcast::channel(32);
        let (to, mut told) = mpsc::unbounded_channel();
        let forwarding = tokio::spawn(forward(updates, to));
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
                let sent = RoomSendQueueUpdate::SentEvent {
                    transaction_id: id.clone(),
                    event_id: OwnedEventId::try_from("$a").unwrap(),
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
}
