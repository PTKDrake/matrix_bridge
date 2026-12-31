//! What Dart sees. Everything here is a thin cover over the crate, which is tested on its own.

use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{
        Arc, LazyLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use flutter_rust_bridge::{for_generated::anyhow, frb};
use matrix_sdk::ruma::{EventId, RoomId, UserId};
use tokio::{runtime::Handle, sync::mpsc::UnboundedReceiver};

use crate::{
    AccountDevice, BridgeClient, BridgeError, ClientConfig, Draft, FileThumbnail, HistoryDelivery,
    IdentityReset, IncomingVerification, Message, OutgoingFile, PendingMessage, PendingState,
    PushRuleKind, QrFlow, RoomSummary, RoomsRequest, RoomsUpdate, Session, SyncState, TimelineItem,
    TimelineUpdate, VerificationFlow, frb_generated::StreamSink,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixTrust {
    NoIdentity,
    Unverified,
    Verified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixErrorKind {
    IdentityExists,
    NoIdentity,
    IdentityIncomplete,
    NotVerified,
    RoomNotEncrypted,
    /// The type of the event is one that is always sent in clear.
    NeverEncrypted,
    UnknownRoom,
    /// The room with the alias of two people has others in it, can be entered or read by anyone, or hides from an
    /// invited person what is sent before they join.
    InvalidDirectRoom,
    /// The other person of a direct room left it.
    PeerNotInRoom,
    /// The device is offline, or the homeserver is slow.
    SyncTimeout,
    NotJoined,
    /// Someone in the room replaced their chat identity: `approve_identity` first.
    IdentityChanged,
    InvalidRoomKeys,
    OtherSession,
    UnsupportedVerification,
    VerificationCancelled,
    /// The other device did not answer in time.
    VerificationTimedOut,
    /// Another device of the account took the verification.
    VerificationTaken,
    /// No verification code, or one of another verification or account.
    InvalidQrCode,
    /// What the user typed is no recovery key: a character is missing, wrong or too many.
    MalformedRecoveryKey,
    /// A recovery key that was replaced, or one of another account.
    WrongRecoveryKey,
    UnsupportedAuth,
    /// What the homeserver sent is not the file its message tells of.
    BrokenFile,
    /// The file is larger than what was asked for.
    FileTooLarge,
    /// The homeserver, the network or the store failed.
    Other,
}

/// `message` is for logs, not for people.
#[derive(Debug, Clone)]
pub struct MatrixException {
    pub kind: MatrixErrorKind,
    pub message: String,
}

impl From<BridgeError> for MatrixException {
    fn from(error: BridgeError) -> Self {
        let kind = match &error {
            BridgeError::IdentityExists => MatrixErrorKind::IdentityExists,
            BridgeError::NoIdentity => MatrixErrorKind::NoIdentity,
            BridgeError::IdentityIncomplete => MatrixErrorKind::IdentityIncomplete,
            BridgeError::NotVerified => MatrixErrorKind::NotVerified,
            BridgeError::RoomNotEncrypted => MatrixErrorKind::RoomNotEncrypted,
            BridgeError::NeverEncrypted => MatrixErrorKind::NeverEncrypted,
            BridgeError::UnknownRoom => MatrixErrorKind::UnknownRoom,
            BridgeError::InvalidDirectRoom => MatrixErrorKind::InvalidDirectRoom,
            BridgeError::PeerNotInRoom => MatrixErrorKind::PeerNotInRoom,
            BridgeError::SyncTimeout => MatrixErrorKind::SyncTimeout,
            BridgeError::NotJoined => MatrixErrorKind::NotJoined,
            BridgeError::IdentityChanged => MatrixErrorKind::IdentityChanged,
            BridgeError::OtherSession => MatrixErrorKind::OtherSession,
            BridgeError::InvalidRoomKeys => MatrixErrorKind::InvalidRoomKeys,
            BridgeError::UnsupportedVerification => MatrixErrorKind::UnsupportedVerification,
            BridgeError::VerificationCancelled(_) => MatrixErrorKind::VerificationCancelled,
            BridgeError::VerificationTimedOut => MatrixErrorKind::VerificationTimedOut,
            BridgeError::VerificationTaken => MatrixErrorKind::VerificationTaken,
            BridgeError::InvalidQrCode => MatrixErrorKind::InvalidQrCode,
            BridgeError::MalformedRecoveryKey => MatrixErrorKind::MalformedRecoveryKey,
            BridgeError::WrongRecoveryKey => MatrixErrorKind::WrongRecoveryKey,
            BridgeError::UnsupportedAuth => MatrixErrorKind::UnsupportedAuth,
            BridgeError::BrokenFile => MatrixErrorKind::BrokenFile,
            BridgeError::FileTooLarge => MatrixErrorKind::FileTooLarge,
            BridgeError::Sdk(_) => MatrixErrorKind::Other,
        };
        Self {
            kind,
            message: error.to_string(),
        }
    }
}

fn invalid(error: impl std::error::Error) -> MatrixException {
    MatrixException {
        kind: MatrixErrorKind::Other,
        message: error.to_string(),
    }
}

const DOWNLOAD_TOLD_EVERY: Duration = Duration::from_millis(200);

type Answer<T> = Result<T, MatrixException>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixDownloadState {
    Loading,
    /// The file is whole, and what its message tells of.
    Done,
    Failed,
}

/// How far a file is. One that is `Done` or `Failed` is the last.
#[derive(Debug, Clone)]
pub struct MatrixDownload {
    pub state: MatrixDownloadState,
    /// In bytes; none of a file the store has.
    pub received: i64,
    /// Why it `Failed`.
    pub error: Option<MatrixException>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixMessageState {
    Readable,
    /// This device has no key for it, for now.
    Undecryptable,
    /// A device its owner did not sign sent it.
    UntrustedDevice,
}

#[derive(Debug, Clone)]
pub struct MatrixMessage {
    pub state: MatrixMessageState,
    /// The event in clear, as JSON, when it is readable.
    pub event: Option<String>,
}

/// What the user is writing in a room. `html` has its formatting, as whom it mentions; the app writes and reads it.
#[derive(Debug, Clone)]
pub struct MatrixDraft {
    pub text: String,
    pub html: Option<String>,
}

/// A file to send, with what the app knows of it: the homeserver only sees it encrypted, so nobody else can tell.
#[derive(Debug, Clone)]
pub struct MatrixFile {
    pub name: String,
    /// Tells whether the message is of a picture, a video, a sound or another file.
    pub mime_type: String,
    pub data: Vec<u8>,
    /// Of a picture or a video, in pixels; both or neither.
    pub width: Option<u32>,
    pub height: Option<u32>,
    /// Of a video or a sound, in milliseconds.
    pub duration: Option<u32>,
    /// A smaller picture to show before the file is loaded, for a picture or a video.
    pub thumbnail: Option<MatrixFileThumbnail>,
}

#[derive(Debug, Clone)]
pub struct MatrixFileThumbnail {
    pub mime_type: String,
    pub data: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

impl From<MatrixFile> for OutgoingFile {
    fn from(file: MatrixFile) -> Self {
        Self {
            name: file.name,
            mime_type: file.mime_type,
            data: file.data,
            size: file.width.zip(file.height),
            duration: file
                .duration
                .map(|duration| Duration::from_millis(duration.into())),
            thumbnail: file.thumbnail.map(|thumbnail| FileThumbnail {
                mime_type: thumbnail.mime_type,
                data: thumbnail.data,
                size: (thumbnail.width, thumbnail.height),
            }),
        }
    }
}

fn shown(message: Message) -> MatrixMessage {
    let (state, event) = match message {
        Message::Content(event) => (MatrixMessageState::Readable, Some(event.to_string())),
        Message::Undecryptable => (MatrixMessageState::Undecryptable, None),
        Message::UntrustedDevice => (MatrixMessageState::UntrustedDevice, None),
    };
    MatrixMessage { state, event }
}

/// One chat device, with its session and encrypted store.
///
/// Opening a store that is already open in this process, as from the isolate of a push in the background,
/// gives the same device: a store must have one client per process.
#[frb(opaque)]
pub struct MatrixDevice {
    client: Option<Arc<BridgeClient>>,
    runtime: Handle,
}

struct OpenStore {
    key: String,
    client: Weak<BridgeClient>,
}

static OPEN_STORES: LazyLock<tokio::sync::Mutex<HashMap<PathBuf, OpenStore>>> =
    LazyLock::new(Default::default);

/// Dart's garbage collector drops the device on a thread of its own, where the stores cannot close.
impl Drop for MatrixDevice {
    fn drop(&mut self) {
        let _guard = self.runtime.enter();
        drop(self.client.take());
    }
}

impl MatrixDevice {
    fn client(&self) -> &BridgeClient {
        self.client
            .as_ref()
            .expect("the client lives as long as the device")
    }

    pub async fn open(
        homeserver_url: String,
        store_path: String,
        store_key: String,
    ) -> Answer<MatrixDevice> {
        let store_path = PathBuf::from(store_path);
        let mut open = OPEN_STORES.lock().await;
        open.retain(|_, store| store.client.strong_count() > 0);
        let client = match open.get(&store_path) {
            Some(store) if store.key != store_key => {
                return Err(MatrixException {
                    kind: MatrixErrorKind::Other,
                    message: "the store is open with another key".to_owned(),
                });
            }
            Some(store) => store.client.upgrade().expect("only stores in use are kept"),
            None => {
                let config = ClientConfig {
                    homeserver_url,
                    store_path: store_path.clone(),
                    store_key: store_key.clone(),
                };
                let client = Arc::new(BridgeClient::open(config).await?);
                let store = OpenStore {
                    key: store_key,
                    client: Arc::downgrade(&client),
                };
                open.insert(store_path, store);
                client
            }
        };
        Ok(Self {
            client: Some(client),
            runtime: Handle::current(),
        })
    }

    pub async fn restore(
        &self,
        user_id: String,
        device_id: String,
        access_token: String,
    ) -> Answer<()> {
        Ok(self
            .client()
            .restore(Session {
                user_id,
                device_id,
                access_token,
            })
            .await?)
    }

    pub async fn start_sync(&self) {
        self.client().start_sync();
    }

    pub async fn stop_sync(&self) {
        self.client().stop_sync().await;
    }

    pub async fn trust(&self) -> Answer<MatrixTrust> {
        Ok(match self.client().trust().await? {
            crate::DeviceTrust::NoIdentity => MatrixTrust::NoIdentity,
            crate::DeviceTrust::Unverified => MatrixTrust::Unverified,
            crate::DeviceTrust::Verified => MatrixTrust::Verified,
        })
    }

    /// Returns the recovery key.
    pub async fn create_identity(&self) -> Answer<String> {
        Ok(self.client().create_identity().await?)
    }

    /// Verifies this device. It is `IdentityIncomplete` when the key is right but the homeserver has no keys of the
    /// identity for it: another device must verify this one then.
    pub async fn recover(&self, recovery_key: String) -> Answer<()> {
        Ok(self.client().recover(&recovery_key).await?)
    }

    /// Replaces the recovery key; the old one stops working. It is `IdentityIncomplete` while this device waits for the
    /// private keys of the identity or of the key backup.
    pub async fn new_recovery_key(&self) -> Answer<String> {
        Ok(self.client().new_recovery_key().await?)
    }

    /// Starts replacing the identity of the account. Nothing changes before `finish_reset`, which has to be called on the
    /// same device object, unless the homeserver asks for no authentication: then the identity is replaced already.
    pub async fn reset_identity(&self) -> Answer<MatrixIdentityReset> {
        Ok(MatrixIdentityReset {
            reset: self.client().reset_identity().await?,
        })
    }

    /// `auth` is the JSON answer to the homeserver's challenge. Returns the new recovery key. It is `IdentityExists`, and
    /// changes nothing, when the identity was replaced or finished, or this device verified, since the reset began. When
    /// the homeserver refuses, everything is as before. After an error later on, `trust` is `NoIdentity` and `create_identity` goes on. When only the
    /// answer of the homeserver is lost, `trust` is `Unverified` and it takes another reset.
    pub async fn finish_reset(&self, reset: MatrixIdentityReset, auth: String) -> Answer<String> {
        let auth = serde_json::from_str(&auth).map_err(invalid)?;
        Ok(self.client().finish_reset(reset.reset, auth).await?)
    }

    /// Returns the event ID. It is `SyncTimeout` when the device is not online.
    pub async fn send_text(&self, room_id: String, body: String) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().send_text(&room_id, &body).await?)
    }

    /// Queues a message, its `content` as JSON, and returns its transaction ID. The timeline of the room tells what
    /// becomes of it. It needs no network, and waits in the store for it, also while the app is closed.
    pub async fn send(
        &self,
        room_id: String,
        event_type: String,
        content: String,
    ) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let content = serde_json::from_str(&content).map_err(invalid)?;
        Ok(self.client().send(&room_id, &event_type, &content).await?)
    }

    /// Queues a file as `send` does a message. With `reply_to`, the ID of a message, it answers that one.
    pub async fn send_file(
        &self,
        room_id: String,
        file: MatrixFile,
        reply_to: Option<String>,
    ) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let reply_to = reply_to.map(EventId::parse).transpose().map_err(invalid)?;
        Ok(self
            .client()
            .send_file(&room_id, file.into(), reply_to)
            .await?)
    }

    /// The size of the largest file the homeserver takes, in bytes. A larger one is not uploaded: it is `Failed` and holds
    /// the messages after it, so check before. It needs the network once.
    pub async fn max_upload_size(&self) -> Answer<i64> {
        Ok(self.client().max_upload_size().await?.cast_signed())
    }

    /// Tries a message that failed again.
    pub async fn retry(&self, room_id: String, transaction_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().retry(&room_id, &transaction_id).await?)
    }

    /// Drops a pending message. Tells whether it was still there; one on its way at that moment is taken back.
    pub async fn cancel(&self, room_id: String, transaction_id: String) -> Answer<bool> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().cancel(&room_id, &transaction_id).await?)
    }

    /// Tells the others that the user types, for 30 seconds: say it again before then while they do.
    pub async fn typing(&self, room_id: String, is_typing: bool) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().typing(&room_id, is_typing).await?)
    }

    /// What the user was writing in a room, from the encrypted store; an empty text when that is nothing.
    pub async fn draft(&self, room_id: String) -> Answer<MatrixDraft> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let Draft { text, html } = self.client().draft(&room_id).await?;
        Ok(MatrixDraft { text, html })
    }

    /// Keeps what the user is writing in a room; an empty text removes it.
    pub async fn save_draft(&self, room_id: String, draft: MatrixDraft) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let MatrixDraft { text, html } = draft;
        Ok(self
            .client()
            .save_draft(&room_id, Draft { text, html })
            .await?)
    }

    /// Removes what the user was writing in every room.
    pub async fn clear_drafts(&self) -> Answer<()> {
        Ok(self.client().clear_drafts().await?)
    }

    pub async fn message(&self, room_id: String, event_id: String) -> Answer<MatrixMessage> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let event_id = EventId::parse(event_id).map_err(invalid)?;
        Ok(shown(self.client().message(&room_id, &event_id).await?))
    }

    /// A message a push announced, waiting a few seconds for its key if this device has none yet.
    pub async fn notification(&self, room_id: String, event_id: String) -> Answer<MatrixMessage> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let event_id = EventId::parse(event_id).map_err(invalid)?;
        Ok(shown(
            self.client().notification(&room_id, &event_id).await?,
        ))
    }

    /// Joins a room the user was invited to, with the history shared with the invitation.
    pub async fn join(&self, room_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().join(&room_id).await?)
    }

    /// Opens the encrypted room of the user and `user_id` that has the alias `#alias_name` on this homeserver, and
    /// creates it when there is none, with `power_levels`, JSON, over the default ones. Two devices that do this at once
    /// get one room, and after an error it can be called again. A message sent once it answers reaches both.
    ///
    /// `InvalidDirectRoom`: others are in the room or could enter it, or the other person could not read what is sent now. `PeerNotInRoom`: the other person left, and
    /// `invite_again` was not asked. `NotJoined`: the user left, and only the other person can invite them again.
    pub async fn open_direct_room(
        &self,
        user_id: String,
        alias_name: String,
        power_levels: String,
        invite_again: bool,
    ) -> Answer<String> {
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        let power_levels = serde_json::from_str(&power_levels).map_err(invalid)?;
        Ok(self
            .client()
            .open_direct_room(&user_id, &alias_name, &power_levels, invite_again)
            .await?
            .to_string())
    }

    /// Creates an encrypted room, which nobody enters without an invitation, and invites `user_ids`. `power_levels`, JSON,
    /// goes over the default ones. Returns its ID once a sync brought it, or after 15 seconds without one.
    ///
    /// It is asked for once: after an error of the network there may be a room all the same, which `rooms` then tells.
    pub async fn create_group(
        &self,
        name: Option<String>,
        user_ids: Vec<String>,
        power_levels: String,
    ) -> Answer<String> {
        let user_ids = user_ids
            .into_iter()
            .map(|user_id| UserId::parse(user_id).map_err(invalid))
            .collect::<Answer<Vec<_>>>()?;
        let power_levels = serde_json::from_str(&power_levels).map_err(invalid)?;
        Ok(self
            .client()
            .create_group(name.as_deref(), user_ids, &power_levels)
            .await?
            .to_string())
    }

    /// Creates a room of the user alone that is not encrypted, for state an app keeps in a room, as a pack of stickers.
    /// `state` is a JSON list of objects with the `type`, the `state_key` and the `content` of an event. It is asked for
    /// once, as a group is. `rooms` tells it after the next sync.
    pub async fn create_state_room(
        &self,
        name: String,
        room_type: String,
        state: String,
    ) -> Answer<String> {
        let state = serde_json::from_str(&state).map_err(invalid)?;
        Ok(self
            .client()
            .create_state_room(&name, &room_type, state)
            .await?
            .to_string())
    }

    /// Invites someone, without the history: they read what is sent from now on. Someone in the room or invited already
    /// stays so.
    pub async fn invite(&self, room_id: String, user_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        Ok(self.client().invite(&room_id, &user_id).await?)
    }

    /// Invites someone and shares everything this device can read of the room with them. When only the history fails they
    /// are invited all the same, and the answer is `undelivered`.
    ///
    /// `setting` is the type of a state event by which the people of a room allow this, if the app has one: a room that has
    /// it, with an empty state key, shares nothing unless its `allowed` is true, by what the homeserver says right before
    /// each message with keys goes.
    pub async fn invite_with_history(
        &self,
        room_id: String,
        user_id: String,
        setting: Option<String>,
    ) -> Answer<MatrixHistoryDelivery> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        let delivery = self
            .client()
            .invite_with_history(&room_id, &user_id, setting.as_deref())
            .await?;
        Ok(delivery.into())
    }

    /// Shares the latest `count` messages of a room with someone `invite` brought in, and nothing older. Their signed
    /// devices get `event_type` through `signed_to_device`, with the `room_id` and the `keys` for `import_room_keys`.
    /// After an error it can be called again. `setting` is as for `invite_with_history`.
    pub async fn share_recent_history(
        &self,
        room_id: String,
        user_id: String,
        count: u32,
        event_type: String,
        setting: Option<String>,
    ) -> Answer<MatrixHistoryDelivery> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        let delivery = self
            .client()
            .share_recent_history(&room_id, &user_id, count, &event_type, setting.as_deref())
            .await?;
        Ok(delivery.into())
    }

    /// Removes someone from the room, or takes their invitation back. They get no keys of what is sent afterwards: until a
    /// sync told this device that they are out, messages to the room wait. Someone who is not in it stays so.
    pub async fn remove(&self, room_id: String, user_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        Ok(self.client().remove(&room_id, &user_id).await?)
    }

    /// Leaves a room, or declines an invitation, and drops what the store has of it: at once, or as soon as the homeserver
    /// can be asked to forget it. Only this room, not those it replaced. Calling it again after an error is fine.
    pub async fn leave(&self, room_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().leave(&room_id).await?)
    }

    /// Changes the power levels of a room, as the homeserver has them now. In `changes`, a JSON object, an object goes into
    /// the one that is there, null removes, and anything else replaces: `{"users": {"@a:b.c": 50}}` touches one person.
    pub async fn change_power_levels(&self, room_id: String, changes: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let changes = serde_json::from_str(&changes).map_err(invalid)?;
        Ok(self
            .client()
            .change_power_levels(&room_id, &changes)
            .await?)
    }

    /// The content of a state event, as JSON, by what the store has; for most types the state key is empty.
    pub async fn room_state(
        &self,
        room_id: String,
        event_type: String,
        state_key: String,
    ) -> Answer<Option<String>> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self
            .client()
            .room_state(&room_id, &event_type, &state_key)
            .await?
            .map(|content| content.to_string()))
    }

    /// As `room_state`, by what the homeserver has now: for a change that keeps the rest of the content, as the store can
    /// be behind. It fails without an answer.
    pub async fn latest_room_state(
        &self,
        room_id: String,
        event_type: String,
        state_key: String,
    ) -> Answer<Option<String>> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self
            .client()
            .latest_room_state(&room_id, &event_type, &state_key)
            .await?
            .map(|content| content.to_string()))
    }

    pub async fn may_invite(&self, room_id: String, user_id: String) -> Answer<bool> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        Ok(self.client().may_invite(&room_id, &user_id).await?)
    }

    /// `keys` is a JSON list in the format of a key export, all of the room. Returns how many were new.
    pub async fn import_room_keys(&self, room_id: String, keys: String) -> Answer<u32> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let keys: Vec<serde_json::Value> = serde_json::from_str(&keys).map_err(invalid)?;
        let imported = self.client().import_room_keys(&room_id, keys).await?;
        Ok(u32::try_from(imported).unwrap_or(u32::MAX))
    }

    /// The rooms of the account, starting with those in the store, until Dart stops listening. A device has one list:
    /// a new one ends the one before.
    pub async fn rooms(&self, request: MatrixRoomsRequest, sink: StreamSink<MatrixRoomsUpdate>) {
        let mut updates = self.client().rooms(RoomsRequest {
            state: request.state,
            room_account_data: request.room_account_data,
            account_data: request.account_data,
            removed_messages: request.removed_messages,
        });
        self.runtime.spawn(async move {
            while let Some(update) = updates.recv().await {
                if sink.add(update.into()).is_err() {
                    return;
                }
            }
        });
    }

    /// Whether the device keeps up with the homeserver, starting with how it is now, until Dart stops listening.
    pub async fn sync_state(&self, sink: StreamSink<MatrixSyncState>) {
        let mut states = self.client().sync_state();
        states.mark_changed();
        self.runtime.spawn(async move {
            while states.changed().await.is_ok() {
                let state = match *states.borrow_and_update() {
                    SyncState::Waiting => MatrixSyncState::Waiting,
                    SyncState::Online => MatrixSyncState::Online,
                    SyncState::Offline => MatrixSyncState::Offline,
                    SyncState::SignedOut => MatrixSyncState::SignedOut,
                };
                if sink.add(state).is_err() {
                    return;
                }
            }
        });
    }

    /// Marks a room as read up to its last event. With `private`, the others are not told.
    pub async fn mark_read(&self, room_id: String, private: bool) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().mark_read(&room_id, private).await?)
    }

    /// Marks a room as read up to one event. With `private`, the others are not told. The homeserver keeps what the user
    /// read further, as on another device.
    pub async fn mark_read_to(
        &self,
        room_id: String,
        event_id: String,
        private: bool,
    ) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let event_id = EventId::parse(event_id).map_err(invalid)?;
        Ok(self
            .client()
            .mark_read_to(&room_id, &event_id, private)
            .await?)
    }

    /// Sends a message at once, past the queue of `send`, and returns its event ID; no pending message tells of it.
    /// `content` is a JSON object. Refuses what `send` does, and is `SyncTimeout` when the device is not online: only a sync
    /// tells who replaced their identity. After a failure the room may have it all the same: trying again with the same
    /// `transaction_id`, on this device, never sends it twice.
    pub async fn send_now(
        &self,
        room_id: String,
        event_type: String,
        content: String,
        transaction_id: String,
    ) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let content = serde_json::from_str(&content).map_err(invalid)?;
        Ok(self
            .client()
            .send_now(&room_id, &event_type, &content, &transaction_id)
            .await?)
    }

    /// Replaces the state event with this state key, for most types an empty one; `rooms` tells it after the next sync.
    /// `content` is a JSON object. State is never encrypted.
    pub async fn set_room_state(
        &self,
        room_id: String,
        event_type: String,
        state_key: String,
        content: String,
    ) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let content = serde_json::from_str(&content).map_err(invalid)?;
        Ok(self
            .client()
            .set_room_state(&room_id, &event_type, &state_key, &content)
            .await?)
    }

    /// Reacts to a message with `key`, in clear as every Matrix client does. Returns the ID of the reaction, with which
    /// `redact` removes it.
    pub async fn react(&self, room_id: String, event_id: String, key: String) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let event_id = EventId::parse(event_id).map_err(invalid)?;
        Ok(self.client().react(&room_id, &event_id, &key).await?)
    }

    /// Takes a message or a reaction of the user back, for everyone. One already taken back stays so.
    pub async fn redact(&self, room_id: String, event_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let event_id = EventId::parse(event_id).map_err(invalid)?;
        Ok(self.client().redact(&room_id, &event_id).await?)
    }

    /// The content of one piece of account data of a room as JSON, as the homeserver has it now.
    pub async fn fetch_room_account_data(
        &self,
        room_id: String,
        event_type: String,
    ) -> Answer<Option<String>> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let content = self
            .client()
            .fetch_room_account_data(&room_id, &event_type)
            .await?;
        Ok(content.map(|content| content.to_string()))
    }

    /// Replaces one piece of account data of a room with a JSON object. `rooms` has it after the next sync.
    pub async fn set_room_account_data(
        &self,
        room_id: String,
        event_type: String,
        content: String,
    ) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        let content = serde_json::from_str(&content).map_err(invalid)?;
        Ok(self
            .client()
            .set_room_account_data(&room_id, &event_type, &content)
            .await?)
    }

    /// The messages of a room, starting with those in the store, until Dart stops listening. A room has one timeline:
    /// a new one ends the one before. The stream ends at once for a room the device does not know.
    pub async fn timeline(&self, room_id: String, sink: StreamSink<MatrixTimelineUpdate>) {
        // An error returned here would not reach Dart: a stream has only what its sink gives.
        let Ok(room_id) = RoomId::parse(room_id) else {
            return;
        };
        let Ok(mut updates) = self.client().timeline(&room_id) else {
            return;
        };
        self.runtime.spawn(async move {
            while let Some(update) = updates.recv().await {
                if sink.add(update.into()).is_err() {
                    return;
                }
            }
        });
    }

    /// Brings about `count` older messages into the timeline of a room. Tells whether there are more.
    pub async fn load_older(&self, room_id: String, count: u16) -> Answer<bool> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().load_older(&room_id, count).await?)
    }

    /// A picture that is not encrypted, as the avatar of a room is, cropped to a square of `size` pixels by the
    /// homeserver. The store keeps it.
    pub async fn thumbnail(&self, url: String, size: u32) -> Answer<Vec<u8>> {
        Ok(self.client().thumbnail(&url, size).await?)
    }

    /// Adds a rule of what notifies the user, on all their devices, or replaces the one with its ID. `rule` is a JSON object
    /// with the `rule_id`, the `actions` and, for `override_`, the `conditions`. The last one added comes first among those
    /// of its kind; `after` puts it right behind another one of the user. The rules are the account data `m.push_rules`.
    pub async fn set_push_rule(
        &self,
        kind: MatrixPushRuleKind,
        rule: String,
        after: Option<String>,
    ) -> Answer<()> {
        let rule = serde_json::from_str(&rule).map_err(invalid)?;
        Ok(self
            .client()
            .set_push_rule(kind.into(), &rule, after.as_deref())
            .await?)
    }

    /// Removes a rule of what notifies the user. One that is not there is no error.
    pub async fn remove_push_rule(&self, kind: MatrixPushRuleKind, rule_id: String) -> Answer<()> {
        Ok(self
            .client()
            .remove_push_rule(kind.into(), &rule_id)
            .await?)
    }

    /// Uploads a file in clear, as state needs it: the avatar of a room. The homeserver and everyone on it who knows its
    /// address can read it. Returns the `mxc://` address, which `thumbnail` and `download_public` take.
    pub async fn upload_public(&self, data: Vec<u8>, content_type: String) -> Answer<String> {
        Ok(self.client().upload_public(data, &content_type).await?)
    }

    /// A file that is not encrypted, by its `mxc://` address, just as it was uploaded: `thumbnail` may give a picture that
    /// moves as one that stands still. Everyone who writes in a room chooses what an address in it leads to, so one of more
    /// than `max_size` bytes is `FileTooLarge` and not read further. The store keeps one of up to 20 MB for a while.
    pub async fn download_public(&self, url: String, max_size: u32) -> Answer<Vec<u8>> {
        Ok(self.client().download_public(&url, max_size.into()).await?)
    }

    /// Encrypts a file and uploads it. Returns the `EncryptedFile` of Matrix as JSON, with its key: only an encrypted
    /// message may carry it.
    pub async fn upload_encrypted(&self, data: Vec<u8>) -> Answer<String> {
        Ok(self.client().upload_encrypted(data).await?.to_string())
    }

    /// The content of an `EncryptedFile` of a message, given as JSON. The store keeps one of up to 20 MB for a
    /// while.
    pub async fn download_encrypted(&self, file: String) -> Answer<Vec<u8>> {
        let file = serde_json::from_str(&file).map_err(invalid)?;
        Ok(self.client().download_encrypted(file).await?)
    }

    /// Writes the content of an `EncryptedFile` of a message, given as JSON, to a file at `path`, without holding it in
    /// memory: for a video or a document, or anything whose size is not known to be small. Nothing may be at `path`: it
    /// `Failed` then, and what is there stays. The file comes to `path` whole, right before it is `Done`; until then it
    /// has a random name in the same folder. When Dart stops listening before `Done`, the download ends and leaves
    /// nothing, except a file that was `Done` in that moment, which is at `path` already. `BrokenFile` is the error when
    /// trying again does not help. The store keeps one of up to 20 MB for a while. Give the `size` the message tells: the store gives a
    /// file only as a whole, and is not asked for a larger one.
    pub async fn download_file(
        &self,
        file: String,
        size: Option<i64>,
        path: String,
        sink: StreamSink<MatrixDownload>,
    ) {
        let received = AtomicU64::new(0);
        let told = |state, error| {
            let received = received.load(Ordering::Relaxed) as i64;
            sink.add(MatrixDownload {
                state,
                received,
                error,
            })
        };
        let listened = async {
            while told(MatrixDownloadState::Loading, None).is_ok() {
                tokio::time::sleep(DOWNLOAD_TOLD_EVERY).await;
            }
        };
        let file = serde_json::from_str(&file).unwrap_or_default();
        let size = size.and_then(|size| u64::try_from(size).ok());
        tokio::select! {
            () = listened => {}
            done = self.client().download_file(file, size, Path::new(&path), &received) => {
                match done {
                    Ok(()) => {
                        if told(MatrixDownloadState::Done, None).is_err() {
                            // Nobody hears of it. It is what this download put there, as nothing was before.
                            let _ = std::fs::remove_file(&path);
                        }
                    }
                    Err(error) => {
                        let _ = told(MatrixDownloadState::Failed, Some(error.into()));
                    }
                }
            }
        }
    }

    pub async fn mark_unread(&self, room_id: String) -> Answer<()> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().mark_unread(&room_id).await?)
    }

    /// Drops a message of `signed_to_device` the app is done with.
    pub async fn forget_to_device(&self, id: String) -> Answer<()> {
        Ok(self.client().forget_to_device(&id).await?)
    }

    /// Encrypted to-device messages from devices their owners signed, until Dart stops listening. Those of the app's own
    /// types come again each time Dart listens, also after a restart, until `forget_to_device` or for a week.
    pub async fn signed_to_device(&self, sink: StreamSink<MatrixToDevice>) {
        let mut messages = self.client().signed_to_device();
        self.runtime.spawn(async move {
            while let Some(message) = messages.recv().await {
                let message = MatrixToDevice {
                    id: message.id,
                    event_type: message.event_type,
                    sender: message.sender.to_string(),
                    device_id: message.device_id.to_string(),
                    content: message.content.to_string(),
                };
                if sink.add(message).is_err() {
                    return;
                }
            }
        });
    }

    pub async fn request_verification(&self) -> Answer<MatrixVerification> {
        Ok(MatrixVerification {
            flow: self.client().request_verification().await?,
        })
    }

    /// Requests from other devices of the account: the last one when nobody answered it yet, and those to come, until
    /// Dart stops listening.
    pub async fn incoming_verifications(&self, sink: StreamSink<MatrixVerificationRequest>) {
        let (open, mut incoming) = self.client().incoming_verifications();
        self.runtime.spawn(async move {
            if let Some(request) = open {
                let _ = sink.add(MatrixVerificationRequest { request });
            }
            loop {
                match incoming.recv().await {
                    Ok(request) => {
                        if sink.add(MatrixVerificationRequest { request }).is_err() {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });
    }

    /// The content of one piece of account data as JSON, as the last sync brought it. It needs no network.
    /// For a type of the Matrix specification with content it should not have, it is what was before.
    pub async fn account_data(&self, event_type: String) -> Answer<Option<String>> {
        let content = self.client().account_data(&event_type).await?;
        Ok(content.map(|content| content.to_string()))
    }

    /// As `account_data`, as the homeserver has it now.
    pub async fn fetch_account_data(&self, event_type: String) -> Answer<Option<String>> {
        let content = self.client().fetch_account_data(&event_type).await?;
        Ok(content.map(|content| content.to_string()))
    }

    /// Replaces one piece of account data with a JSON object. `account_data` has it after the next sync.
    pub async fn set_account_data(&self, event_type: String, content: String) -> Answer<()> {
        let content = serde_json::from_str(&content).map_err(invalid)?;
        Ok(self
            .client()
            .set_account_data(&event_type, &content)
            .await?)
    }

    /// The types of the account data every sync brings, until Dart stops listening. `account_data` has the new content
    /// by then, unless it is not what a type of the Matrix specification should have, as after another device turned
    /// recovery off: ask `fetch_account_data` when that matters.
    pub async fn account_data_changes(&self, sink: StreamSink<String>) {
        let mut changes = self.client().account_data_changes();
        self.runtime.spawn(async move {
            while let Some(event_type) = changes.recv().await {
                if sink.add(event_type).is_err() {
                    return;
                }
            }
        });
    }

    /// The ID of the key of secret storage that this recovery key is, while it brings the identity of the account back;
    /// none once another device replaced it, or when the homeserver has no private keys of the identity for it. Asks the
    /// homeserver. A passphrase is a `MalformedRecoveryKey`.
    pub async fn recovery_key_id(&self, recovery_key: String) -> Answer<Option<String>> {
        Ok(self.client().recovery_key_id(&recovery_key).await?)
    }

    /// The devices of the account, as the homeserver lists them now.
    pub async fn devices(&self) -> Answer<Vec<MatrixAccountDevice>> {
        let devices = self.client().devices().await?;
        Ok(devices.into_iter().map(Into::into).collect())
    }

    /// The IDs of the devices of the account that logged in, were signed, or changed otherwise, until Dart stops
    /// listening. One that logged out is not told. Before `restore` the stream has only an error.
    pub async fn device_changes(&self, sink: StreamSink<Vec<String>>) {
        self.tell(self.client().device_changes().await, sink);
    }

    /// Passes the changes on until Dart stops listening, or the error for which there are none: one returned to Dart
    /// would not reach who listens. The sink knows no other type of error.
    fn tell(
        &self,
        changes: crate::Result<UnboundedReceiver<Vec<String>>>,
        sink: StreamSink<Vec<String>>,
    ) {
        let mut changes = match changes {
            Ok(changes) => changes,
            Err(error) => {
                let _ = sink.add_error(anyhow::Error::from(error));
                return;
            }
        };
        self.runtime.spawn(async move {
            while let Some(changed) = changes.recv().await {
                if sink.add(changed).is_err() {
                    return;
                }
            }
        });
    }

    /// The members of a room whose chat identity is not the one this device knew, now and after every change, until Dart
    /// stops listening. Nothing can be sent there while there is one. A room the device does not know has only an error.
    pub async fn identity_changes(&self, room_id: String, sink: StreamSink<Vec<String>>) {
        let changes = async {
            let room_id = RoomId::parse(room_id).map_err(crate::error::sdk)?;
            self.client().identity_changes(&room_id).await
        };
        self.tell(changes.await, sink);
    }

    /// Accepts the identity a person has now, for every room.
    pub async fn approve_identity(&self, user_id: String) -> Answer<()> {
        let user_id = UserId::parse(user_id).map_err(invalid)?;
        Ok(self.client().approve_identity(&user_id).await?)
    }
}

/// A device of the account.
#[derive(Debug, Clone)]
pub struct MatrixAccountDevice {
    pub device_id: String,
    pub display_name: Option<String>,
    pub is_current: bool,
    /// Whether the identity of the account signed it.
    pub is_verified: bool,
    /// Milliseconds since 1970.
    pub last_seen_at: Option<i64>,
}

impl From<AccountDevice> for MatrixAccountDevice {
    fn from(device: AccountDevice) -> Self {
        Self {
            device_id: device.device_id,
            display_name: device.display_name,
            is_current: device.is_current,
            is_verified: device.is_verified,
            last_seen_at: device.last_seen_at.map(u64::cast_signed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixSyncState {
    /// Not syncing, or no answer yet.
    Waiting,
    /// The last sync was answered.
    Online,
    /// The last sync failed; it is tried again.
    Offline,
    /// This device was signed out. Nothing syncs again.
    SignedOut,
}

/// What sharing the history with someone came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixHistoryDelivery {
    /// The homeserver took the keys for at least one device the person signed.
    Delivered,
    /// This device has no key it could share.
    Empty,
    /// No device of the person has all the keys, or the room does not show or share its history. What went before that
    /// was known, or to a device that did not get the rest, stays with them.
    Undelivered,
}

impl From<HistoryDelivery> for MatrixHistoryDelivery {
    fn from(delivery: HistoryDelivery) -> Self {
        match delivery {
            HistoryDelivery::Delivered => Self::Delivered,
            HistoryDelivery::Empty => Self::Empty,
            HistoryDelivery::Undelivered => Self::Undelivered,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixPushRuleKind {
    /// Before everything else.
    Override,
    /// For one room, whose ID is that of the rule.
    Room,
}

impl From<MatrixPushRuleKind> for PushRuleKind {
    fn from(kind: MatrixPushRuleKind) -> Self {
        match kind {
            MatrixPushRuleKind::Override => Self::Override,
            MatrixPushRuleKind::Room => Self::Room,
        }
    }
}

/// What an app wants to know of each room beside what every Matrix room has.
#[derive(Debug, Clone)]
pub struct MatrixRoomsRequest {
    /// Types of state events, each with all its state keys.
    pub state: Vec<String>,
    /// Types of room account data.
    pub room_account_data: Vec<String>,
    /// Types of account data that belong to no room.
    pub account_data: Vec<String>,
    /// The type of room account data whose `event_ids` are messages the user removed for themselves; none of them is
    /// a last message.
    pub removed_messages: Option<String>,
}

/// What changed. The first update has every room of the account.
#[derive(Debug, Clone)]
pub struct MatrixRoomsUpdate {
    pub rooms: Vec<MatrixRoomSummary>,
    /// Rooms the user is no longer in or invited to.
    pub removed: Vec<String>,
    /// The content, as JSON, of the account data asked for that is new or changed, by type.
    pub account_data: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct MatrixRoomSummary {
    pub room_id: String,
    /// Invited and not joined yet.
    pub is_invitation: bool,
    pub room_type: Option<String>,
    /// The main alias first.
    pub aliases: Vec<String>,
    pub name: Option<String>,
    pub avatar_url: Option<String>,
    /// In milliseconds, as every time here.
    pub created_at: Option<i64>,
    /// Who is in the room or invited, the user too.
    pub members: Vec<MatrixRoomMember>,
    pub last_message: Option<MatrixLastMessage>,
    /// Messages not read that notify, by the push rules of the user.
    pub unread_count: u32,
    /// The user marked the room as unread.
    pub is_marked_unread: bool,
    pub state: Vec<MatrixStateContent>,
    /// The content, as JSON, of the room account data asked for, by type.
    pub account_data: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct MatrixRoomMember {
    pub user_id: String,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
    /// When their membership last changed.
    pub since: Option<i64>,
    pub is_invited: bool,
    /// What they may do is what the `m.room.power_levels` of the room ask at most this for; the largest integer for
    /// who made a room whose version gives them everything.
    pub power_level: i64,
}

#[derive(Debug, Clone)]
pub struct MatrixLastMessage {
    pub event_id: String,
    pub sender: String,
    pub sent_at: i64,
    /// The message with its last edit applied; none when it was taken back.
    pub message: Option<MatrixMessage>,
    /// Whether the user has read it, or anything after it.
    pub is_read: bool,
    /// For a message of the user: who else has read it, or anything after it.
    pub readers: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct MatrixStateContent {
    pub event_type: String,
    pub state_key: String,
    /// As JSON.
    pub content: String,
    pub sender: String,
    /// When the homeserver took it, in milliseconds.
    pub sent_at: i64,
}

fn json_by_type(content: BTreeMap<String, serde_json::Value>) -> HashMap<String, String> {
    content
        .into_iter()
        .map(|(event_type, content)| (event_type, content.to_string()))
        .collect()
}

impl From<RoomsUpdate> for MatrixRoomsUpdate {
    fn from(update: RoomsUpdate) -> Self {
        Self {
            rooms: update.rooms.into_iter().map(Into::into).collect(),
            removed: update.removed.iter().map(ToString::to_string).collect(),
            account_data: json_by_type(update.account_data),
        }
    }
}

impl From<RoomSummary> for MatrixRoomSummary {
    fn from(room: RoomSummary) -> Self {
        Self {
            room_id: room.room_id.to_string(),
            is_invitation: room.is_invitation,
            room_type: room.room_type,
            aliases: room.aliases,
            name: room.name,
            avatar_url: room.avatar_url,
            created_at: room.created_at.map(u64::cast_signed),
            members: room
                .members
                .into_iter()
                .map(|member| MatrixRoomMember {
                    user_id: member.user_id,
                    display_name: member.display_name,
                    avatar_url: member.avatar_url,
                    since: member.since.map(u64::cast_signed),
                    is_invited: member.is_invited,
                    power_level: member.power_level,
                })
                .collect(),
            last_message: room.last_message.map(|last| MatrixLastMessage {
                event_id: last.event_id,
                sender: last.sender,
                sent_at: last.sent_at.cast_signed(),
                message: last.message.map(shown),
                is_read: last.is_read,
                readers: last.readers,
            }),
            unread_count: u32::try_from(room.unread_count).unwrap_or(u32::MAX),
            is_marked_unread: room.is_marked_unread,
            state: room
                .state
                .into_iter()
                .map(|state| MatrixStateContent {
                    event_type: state.event_type,
                    state_key: state.state_key,
                    content: state.content.to_string(),
                    sender: state.sender,
                    sent_at: state.sent_at.cast_signed(),
                })
                .collect(),
            account_data: json_by_type(room.account_data),
        }
    }
}

/// Replaces `removed` items from `index` on with `items`. The first update has everything the device holds.
#[derive(Debug, Clone)]
pub struct MatrixTimelineUpdate {
    pub index: u32,
    pub removed: u32,
    pub items: Vec<MatrixTimelineItem>,
    /// All that this device has yet to send, the oldest first. They come after the items.
    pub pending: Vec<MatrixPendingMessage>,
    /// Who else is typing now.
    pub typing: Vec<String>,
    /// The device was away for so many messages that the items before them are gone from the timeline. `load_older`
    /// brings them back, also after it told that there were no more.
    pub was_cut: bool,
}

/// An event of the room, oldest first. Edits and reactions are part of what they are about, not items.
#[derive(Debug, Clone)]
pub struct MatrixTimelineItem {
    pub event_id: String,
    /// The one it had as a pending message of this timeline.
    pub transaction_id: Option<String>,
    pub sender: String,
    pub sent_at: i64,
    /// The event with its last edit applied; none for a message taken back. A state event stays, with what is left of it.
    pub message: Option<MatrixMessage>,
    /// False for state events, which never are, and for a message sent in clear: the homeserver could have written it.
    pub is_encrypted: bool,
    pub is_edited: bool,
    pub taken_back: Option<MatrixTakenBack>,
    /// In the order they came.
    pub reactions: Vec<MatrixReaction>,
    /// Who read up to this item and no further, the user too. Someone who read less than what is loaded is on no item.
    pub readers: Vec<MatrixReader>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixPendingState {
    Sending,
    /// For the network, or for a message before it that failed.
    Waiting,
    /// The homeserver refused it, or it could not be encrypted: `retry` or `cancel` it. Those after it wait.
    Failed,
}

/// A message of this device that the room does not have yet.
#[derive(Debug, Clone)]
pub struct MatrixPendingMessage {
    pub transaction_id: String,
    pub created_at: i64,
    /// Its `type` and `content`, as JSON.
    pub event: String,
    pub state: MatrixPendingState,
    /// How much of a file is uploaded, in percent, once that began. The message itself goes after it. When the upload
    /// starts again after an error of the network, this stays where it was until there is more.
    pub uploaded: Option<u8>,
}

impl From<PendingMessage> for MatrixPendingMessage {
    fn from(message: PendingMessage) -> Self {
        Self {
            transaction_id: message.transaction_id,
            created_at: message.created_at.cast_signed(),
            event: message.event.to_string(),
            state: match message.state {
                PendingState::Sending => MatrixPendingState::Sending,
                PendingState::Waiting => MatrixPendingState::Waiting,
                PendingState::Failed => MatrixPendingState::Failed,
            },
            uploaded: message.uploaded,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MatrixTakenBack {
    pub by: String,
    pub at: i64,
}

#[derive(Debug, Clone)]
pub struct MatrixReaction {
    pub event_id: String,
    pub sender: String,
    pub key: String,
}

#[derive(Debug, Clone)]
pub struct MatrixReader {
    pub user_id: String,
    pub at: Option<i64>,
}

impl From<TimelineUpdate> for MatrixTimelineUpdate {
    fn from(update: TimelineUpdate) -> Self {
        let count = |count| u32::try_from(count).unwrap_or(u32::MAX);
        Self {
            index: count(update.index),
            removed: count(update.removed),
            items: update.items.into_iter().map(Into::into).collect(),
            pending: update.pending.into_iter().map(Into::into).collect(),
            typing: update.typing,
            was_cut: update.was_cut,
        }
    }
}

impl From<TimelineItem> for MatrixTimelineItem {
    fn from(item: TimelineItem) -> Self {
        Self {
            event_id: item.event_id,
            transaction_id: item.transaction_id,
            sender: item.sender,
            sent_at: item.sent_at.cast_signed(),
            message: item.message.map(shown),
            is_encrypted: item.is_encrypted,
            is_edited: item.is_edited,
            taken_back: item.taken_back.map(|taken_back| MatrixTakenBack {
                by: taken_back.by,
                at: taken_back.at.cast_signed(),
            }),
            reactions: item
                .reactions
                .into_iter()
                .map(|reaction| MatrixReaction {
                    event_id: reaction.event_id,
                    sender: reaction.sender,
                    key: reaction.key,
                })
                .collect(),
            readers: item
                .readers
                .into_iter()
                .map(|reader| MatrixReader {
                    user_id: reader.user_id,
                    at: reader.at.map(u64::cast_signed),
                })
                .collect(),
        }
    }
}

/// A to-device message that arrived encrypted from a device its owner signed.
#[derive(Debug, Clone)]
pub struct MatrixToDevice {
    /// For `forget_to_device`.
    pub id: String,
    pub event_type: String,
    pub sender: String,
    pub device_id: String,
    /// As JSON.
    pub content: String,
}

#[frb(opaque)]
pub struct MatrixIdentityReset {
    reset: IdentityReset,
}

impl MatrixIdentityReset {
    #[frb(sync)]
    pub fn auth_session(&self) -> Answer<Option<String>> {
        Ok(self.reset.auth_session()?)
    }
}

#[frb(opaque)]
pub struct MatrixVerificationRequest {
    request: IncomingVerification,
}

impl MatrixVerificationRequest {
    #[frb(sync, getter)]
    pub fn device_id(&self) -> String {
        self.request.device_id.clone()
    }

    /// What the other device can do, such as `m.qr_code.scan.v1`.
    #[frb(sync, getter)]
    pub fn methods(&self) -> Vec<String> {
        self.request.methods.clone()
    }

    /// Completes when the verification is done, and throws when it was cancelled, or another device took it.
    pub async fn ended(&self) -> Answer<()> {
        Ok(self.request.ended().await?)
    }

    /// Throws `identityIncomplete` while this device still waits for a key it needs to sign the other one.
    pub async fn accept(&self) -> Answer<MatrixVerification> {
        Ok(MatrixVerification {
            flow: self.request.accept().await?,
        })
    }

    pub async fn decline(&self) -> Answer<()> {
        Ok(self.request.decline().await?)
    }
}

#[frb(opaque)]
pub struct MatrixVerification {
    flow: VerificationFlow,
}

impl MatrixVerification {
    /// Waits for the other device, and returns the methods it offers.
    pub async fn ready(&self) -> Answer<Vec<String>> {
        Ok(self.flow.ready().await?)
    }

    /// The device that takes part, once `ready` completed.
    #[frb(sync)]
    pub fn device_id(&self) -> Option<String> {
        self.flow.device_id()
    }

    /// Completes when the verification is done, and throws when either device cancelled it.
    pub async fn ended(&self) -> Answer<()> {
        Ok(self.flow.ended().await?)
    }

    /// The code this device shows, one for the whole verification. For a new code, ask for a new verification.
    pub async fn show_qr(&self) -> Answer<MatrixQr> {
        let (bytes, flow) = self.flow.show_qr().await?;
        Ok(MatrixQr { bytes, flow })
    }

    /// Takes the code the other device shows. `invalidQrCode` changes nothing: another code can be scanned.
    pub async fn scan_qr(&self, bytes: Vec<u8>) -> Answer<MatrixQr> {
        let flow = self.flow.scan_qr(&bytes).await?;
        Ok(MatrixQr { bytes, flow })
    }

    pub async fn cancel(&self) -> Answer<()> {
        Ok(self.flow.cancel().await?)
    }
}

#[frb(opaque)]
pub struct MatrixQr {
    bytes: Vec<u8>,
    flow: QrFlow,
}

impl MatrixQr {
    #[frb(sync, getter)]
    pub fn bytes(&self) -> Vec<u8> {
        self.bytes.clone()
    }

    /// Waits until the other device has scanned the code.
    pub async fn scanned(&self) -> Answer<()> {
        Ok(self.flow.scanned().await?)
    }

    pub async fn confirm(&self) -> Answer<()> {
        Ok(self.flow.confirm().await?)
    }

    pub async fn done(&self) -> Answer<()> {
        Ok(self.flow.done().await?)
    }
}
