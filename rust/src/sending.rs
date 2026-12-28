//! Messages on their way: they wait in the store for the network, in order, also while the app is closed.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use matrix_sdk::{
    Client, Room, RoomState,
    attachment::AttachmentConfig,
    deserialized_responses::TimelineEvent,
    ruma::{RoomId, events::AnyMessageLikeEventContent, serde::Raw},
    send_queue::{LocalEcho, LocalEchoContent, RoomSendQueueUpdate, SendHandle},
};
use serde_json::{Value, json};
use tokio::sync::{
    broadcast::{Receiver, error::RecvError, error::TryRecvError},
    watch,
};

use crate::{
    BridgeClient, SyncState,
    error::{BridgeError, Result, sdk},
};

/// How long a room waits after the homeserver could not be reached, once the device is online.
const RETRY_DELAY: Duration = Duration::from_secs(3);

/// A message of this device that the room does not have yet.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingMessage {
    pub transaction_id: String,
    /// When the user sent it, in milliseconds.
    pub created_at: u64,
    /// Its `type` and `content`.
    pub event: Value,
    pub state: PendingState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingState {
    Sending,
    /// For the network, or for a message before it that failed.
    Waiting,
    /// The homeserver refused it, or it could not be encrypted: `retry` or `cancel` it. Those after it wait.
    Failed,
}

impl BridgeClient {
    /// Queues a message; never in clear, and never from a device that is not verified. It needs no network: what the
    /// store knows decides. Returns its transaction ID.
    pub async fn send(
        &self,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
    ) -> Result<String> {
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

    /// Queues a file as `send` does a message. The store keeps it until it is uploaded.
    pub async fn send_file(
        &self,
        room_id: &RoomId,
        name: &str,
        mime_type: &str,
        data: Vec<u8>,
    ) -> Result<String> {
        let room = self.writable_room(room_id).await?;
        let mime_type = mime_type.parse().map_err(sdk)?;
        let queue = room.send_queue();
        // Boxed, as its type is too deep for the compiler.
        let handle =
            Box::pin(queue.send_attachment(name, mime_type, data, AttachmentConfig::new()))
                .await
                .map_err(sdk)?;
        Ok(handle.transaction_id().to_string())
    }

    /// Tries a message that failed again. One that is no longer pending is left alone.
    pub async fn retry(&self, room_id: &RoomId, transaction_id: &str) -> Result<()> {
        let room = self.room(room_id)?;
        if let Some(handle) = handle(&room, transaction_id).await? {
            handle.unwedge().await.map_err(sdk)?;
            room.send_queue().set_enabled(true);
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

    /// Tells the others that the user types, for a few seconds: say it again while they do.
    pub async fn typing(&self, room_id: &RoomId, is_typing: bool) -> Result<()> {
        self.room(room_id)?
            .typing_notice(is_typing)
            .await
            .map_err(sdk)
    }

    async fn writable_room(&self, room_id: &RoomId) -> Result<Room> {
        let encryption = self.client.encryption();
        encryption.wait_for_e2ee_initialization_tasks().await;
        let device = encryption.get_own_device().await.map_err(sdk)?;
        if !device.is_some_and(|device| device.is_cross_signed_by_owner()) {
            return Err(BridgeError::NotVerified);
        }
        let room = self.room(room_id)?;
        if room.state() != RoomState::Joined {
            return Err(BridgeError::NotJoined);
        }
        let encryption = room.latest_encryption_state().await.map_err(sdk)?;
        if !encryption.is_encrypted() {
            return Err(BridgeError::RoomNotEncrypted);
        }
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

/// Sends what waits in the store. The SDK stops the queue of a room when the network fails; this starts it again.
pub(crate) async fn keep_sending(client: Client, mut sync_state: watch::Receiver<SyncState>) {
    let queue = client.send_queue();
    let mut errors = queue.subscribe_errors();
    queue.respawn_tasks_for_rooms_with_unsent_requests().await;
    loop {
        match errors.recv().await {
            Ok(error) if !error.is_recoverable => continue,
            Ok(_) | Err(RecvError::Lagged(_)) => {}
            Err(RecvError::Closed) => return,
        }
        tokio::time::sleep(RETRY_DELAY).await;
        if sync_state
            .wait_for(|state| *state == SyncState::Online)
            .await
            .is_err()
        {
            return;
        }
        queue.set_enabled(true).await;
    }
}

/// The pending messages of a room, for its timeline. The queue drops a message a moment before the room has it: here it
/// stays until then, so it is always in one of the two.
pub(crate) struct Outbox {
    room: Room,
    updates: Receiver<RoomSendQueueUpdate>,
    pending: Vec<PendingMessage>,
    sent: HashMap<String, String>,
    cancelled: HashSet<String>,
}

impl Outbox {
    pub(crate) async fn open(room: Room) -> Result<Self> {
        let (_, updates) = room.send_queue().subscribe().await.map_err(sdk)?;
        Ok(Self {
            room,
            updates,
            pending: Vec::new(),
            sent: HashMap::new(),
            cancelled: HashSet::new(),
        })
    }

    /// Waits until something may have changed. False when the client is closing.
    pub(crate) async fn changed(&mut self) -> bool {
        let update = self.updates.recv().await;
        self.note(update)
    }

    fn note(&mut self, update: std::result::Result<RoomSendQueueUpdate, RecvError>) -> bool {
        match update {
            Ok(RoomSendQueueUpdate::SentEvent {
                transaction_id,
                event_id,
            }) => {
                self.sent
                    .insert(transaction_id.to_string(), event_id.to_string());
            }
            Ok(RoomSendQueueUpdate::CancelledLocalEvent { transaction_id }) => {
                self.cancelled.insert(transaction_id.to_string());
            }
            Ok(_) => {}
            // What became of them was missed; the queue tells which are left.
            Err(RecvError::Lagged(_)) => self.pending.clear(),
            Err(RecvError::Closed) => return false,
        }
        true
    }

    /// What is pending beside `events`, which must have been read before this is called.
    pub(crate) async fn beside(&mut self, events: &[TimelineEvent]) -> Result<Vec<PendingMessage>> {
        let queue = self.room.send_queue();
        let (echoes, _) = queue.subscribe().await.map_err(sdk)?;
        loop {
            match self.updates.try_recv() {
                Ok(update) => self.note(Ok(update)),
                Err(TryRecvError::Lagged(missed)) => self.note(Err(RecvError::Lagged(missed))),
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            };
        }
        let queued = pending(echoes, queue.is_enabled());
        let is_queued = |id: &str| queued.iter().any(|message| message.transaction_id == id);
        let mut all: Vec<_> = self
            .pending
            .iter()
            .filter(|message| {
                !is_queued(&message.transaction_id)
                    && !self.cancelled.contains(&message.transaction_id)
            })
            .cloned()
            .collect();
        all.extend(queued);
        if !all.is_empty() {
            let arrived = arrived(events);
            all.retain(|message| {
                let id = &message.transaction_id;
                !arrived.contains(id) && !self.sent.get(id).is_some_and(|id| arrived.contains(id))
            });
        }
        self.sent
            .retain(|id, _| all.iter().any(|message| message.transaction_id == *id));
        self.cancelled.clear();
        self.pending.clone_from(&all);
        Ok(all)
    }
}

/// The IDs of events, and the transaction IDs of those this device sent.
fn arrived(events: &[TimelineEvent]) -> HashSet<String> {
    events
        .iter()
        .flat_map(|event| {
            let transaction_id = event
                .raw()
                .get_field::<Value>("unsigned")
                .ok()
                .flatten()
                .and_then(|unsigned| Some(unsigned.get("transaction_id")?.as_str()?.to_owned()));
            [event.event_id().map(ToString::to_string), transaction_id]
        })
        .flatten()
        .collect()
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
            })
        })
        .collect()
}
