//! Giving someone who is added to a room what was said before: all of it, or the latest messages.

use std::{collections::HashMap, time::Duration};

use matrix_sdk::{
    Room,
    deserialized_responses::TimelineEventKind,
    encryption::identities::Device,
    ruma::{
        RoomId, UInt, UserId,
        api::{client::message::get_message_events::v3 as messages, error::ErrorKind},
        events::{AnySyncTimelineEvent, room::history_visibility::HistoryVisibility},
        serde::Raw,
    },
};
use matrix_sdk_base::crypto::{
    CollectStrategy,
    olm::ExportedRoomKey,
    store::CryptoStore,
    types::events::room::encrypted::{RoomEncryptedEventContent, RoomEventEncryptionScheme},
};
use matrix_sdk_sqlite::SqliteCryptoStore;
use serde_json::json;
use tokio::{sync::oneshot, time::timeout};

use crate::{
    BridgeClient,
    actions::soon,
    error::{BridgeError, Result, sdk},
    groups::ask_in,
    identities::has_changed_identity,
};

/// How long sharing may take, with all its requests.
const SHARE_TIMEOUT: Duration = Duration::from_secs(60);
/// The most keys one to-device message holds, well under the 64 KiB an event may take.
const KEYS_PER_MESSAGE: usize = 40;
const EVENTS_PER_REQUEST: u32 = 100;

/// What sharing the history with someone came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryDelivery {
    /// The homeserver took the keys for at least one device the person signed.
    Delivered,
    /// This device has no key it could share.
    Empty,
    /// No device of the person gets the keys, or the room does not show its history to new members.
    Undelivered,
}

impl BridgeClient {
    /// Invites someone and shares all keys of the room this device has, or finds in the key backup, as MSC4268 has it. The
    /// SDK leaves out those whose sender did not say that new members may read them.
    ///
    /// When only the history fails they are invited all the same, and the answer is `Undelivered`, as it is for someone in
    /// the room or invited already: `share_recent_history` is for them.
    pub async fn invite_with_history(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<HistoryDelivery> {
        self.require_verified().await?;
        let room = self.room(room_id)?;
        self.refuse_changed_identity(&room, user_id).await?;
        // The SDK sends the keys before it asks for the invitation, which must not be refused then.
        let own_id = room.own_user_id();
        if !shows_history(&room) || !self.may_invite(room_id, own_id).await? {
            self.invite(room_id, user_id).await?;
            return Ok(HistoryDelivery::Undelivered);
        }
        let (client, invited) = (self.client.clone(), user_id.to_owned());
        let (tell, mut shared) = oneshot::channel();
        let asked = async move {
            let done = timeout(SHARE_TIMEOUT, room.invite_user_by_id(&invited)).await;
            let is_shared = match &done {
                Ok(Ok(())) => true,
                // Of all it asks for, only the invitation is refused so: the keys went before it.
                Ok(Err(error)) => {
                    matches!(error.client_api_error_kind(), Some(ErrorKind::Forbidden))
                }
                Err(_) => false,
            };
            let _ = tell.send(is_shared);
            if matches!(done, Ok(Ok(()))) {
                return Ok(());
            }
            ask_in(client, room.room_id().to_owned(), invited).await
        };
        self.change_membership(room_id, user_id, true, asked)
            .await?;
        if !shared.try_recv().unwrap_or(false) {
            return Ok(HistoryDelivery::Undelivered);
        }
        // The SDK skips what it cannot share without a word.
        let store = self.crypto_store().await?;
        let sessions = store
            .get_inbound_group_sessions_by_room_id(room_id)
            .await
            .map_err(sdk)?;
        if !sessions.iter().any(|session| session.shared_history()) {
            return Ok(HistoryDelivery::Empty);
        }
        for device in self.signed_devices(user_id).await? {
            let Some(key) = device.curve25519_key() else {
                continue;
            };
            let sessions = store.get_sessions(&key.to_base64()).await.map_err(sdk)?;
            if sessions.is_some_and(|sessions| !sessions.is_empty()) {
                return Ok(HistoryDelivery::Delivered);
            }
        }
        Ok(HistoryDelivery::Undelivered)
    }

    /// Shares the latest `count` messages of a room with someone who was invited before: the keys of their sessions, each
    /// moved on to the first of these messages, so it opens nothing older. Each device the person signed gets them in
    /// encrypted to-device messages of `event_type`, with the `room_id` and the `keys` `import_room_keys` takes.
    ///
    /// Messages are `m.room.message` and `m.sticker`. An edit is none, while one that was taken back, or that this device
    /// cannot read, counts: less than was asked for may be shared, and never more.
    pub async fn share_recent_history(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        count: u32,
        event_type: &str,
    ) -> Result<HistoryDelivery> {
        let shared = self.share_recent(room_id, user_id, count, event_type);
        timeout(SHARE_TIMEOUT, shared)
            .await
            .unwrap_or(Err(BridgeError::SyncTimeout))
    }

    async fn share_recent(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        count: u32,
        event_type: &str,
    ) -> Result<HistoryDelivery> {
        self.require_verified().await?;
        let room = self.room(room_id)?;
        self.refuse_changed_identity(&room, user_id).await?;
        if !shows_history(&room) {
            return Ok(HistoryDelivery::Undelivered);
        }
        let keys = self.recent_keys(&room, count).await?;
        if keys.is_empty() {
            return Ok(HistoryDelivery::Empty);
        }
        let mut devices = self.signed_devices(user_id).await?;
        for keys in keys.chunks(KEYS_PER_MESSAGE) {
            if devices.is_empty() {
                break;
            }
            let content = Raw::new(&json!({ "room_id": room_id, "keys": keys })).map_err(sdk)?;
            let missed = self
                .client
                .encryption()
                .encrypt_and_send_raw_to_device(
                    devices.iter().collect(),
                    event_type,
                    content.cast_unchecked(),
                    CollectStrategy::IdentityBasedStrategy,
                )
                .await
                .map_err(sdk)?;
            // Only who gets everything counts.
            devices.retain(|device| {
                missed
                    .iter()
                    .all(|(_, missed)| missed != device.device_id())
            });
        }
        Ok(if devices.is_empty() {
            HistoryDelivery::Undelivered
        } else {
            HistoryDelivery::Delivered
        })
    }

    /// The keys this device has of the latest `count` messages, each from the first of them on.
    async fn recent_keys(&self, room: &Room, count: u32) -> Result<Vec<ExportedRoomKey>> {
        let store = self.crypto_store().await?;
        let mut first_indexes = HashMap::<String, u32>::new();
        let mut left = count;
        let mut request = messages::Request::backward(room.room_id().to_owned());
        request.limit = UInt::from(count.min(EVENTS_PER_REQUEST));
        request.filter.types = Some(vec!["m.room.encrypted".to_owned()]);
        'messages: while left > 0 {
            let page = self
                .client
                .send(request.clone())
                .with_request_config(soon())
                .await
                .map_err(sdk)?;
            for event in &page.chunk {
                let event = event.cast_ref_unchecked::<AnySyncTimelineEvent>();
                // Matrix strips the content of one that was taken back.
                let content = event
                    .get_field::<RoomEncryptedEventContent>("content")
                    .ok()
                    .flatten();
                if let Some(RoomEncryptedEventContent {
                    scheme: RoomEventEncryptionScheme::MegolmV1AesSha2(message),
                    ..
                }) = &content
                {
                    let index = message.ciphertext.message_index();
                    let known = first_indexes.get(&message.session_id);
                    if known.is_none_or(|known| index < *known) {
                        first_indexes.insert(message.session_id.clone(), index);
                        self.find_key(&store, room.room_id(), &message.session_id, index)
                            .await?;
                    }
                }
                if is_message(room, event, content.as_ref()).await? {
                    left -= 1;
                    if left == 0 {
                        break 'messages;
                    }
                }
            }
            if page.end.is_none() || page.end == request.from {
                break;
            }
            request.from = page.end;
        }
        let mut keys = Vec::new();
        for (session_id, index) in first_indexes {
            let session = store
                .get_inbound_group_session(room.room_id(), &session_id)
                .await
                .map_err(sdk)?;
            if let Some(session) = session {
                // From where this device has it, when that is later.
                keys.push(session.export_at_index(index).await);
            }
        }
        Ok(keys)
    }

    /// Looks in the key backup for what this device cannot open yet.
    async fn find_key(
        &self,
        store: &SqliteCryptoStore,
        room_id: &RoomId,
        session_id: &str,
        index: u32,
    ) -> Result<()> {
        let session = store
            .get_inbound_group_session(room_id, session_id)
            .await
            .map_err(sdk)?;
        if session.is_none_or(|session| session.first_known_index() > index) {
            let backups = self.client.encryption().backups();
            // A backup without it, or no answer: the message counts as one this device cannot read.
            let _ = backups.download_room_key(room_id, session_id).await;
        }
        Ok(())
    }

    /// As `send`, nothing goes to someone who replaced their identity until the user agrees. It asks the homeserver.
    async fn refuse_changed_identity(&self, room: &Room, user_id: &UserId) -> Result<()> {
        self.client
            .encryption()
            .request_user_identity(user_id)
            .await
            .map_err(sdk)?;
        if has_changed_identity(room, user_id).await {
            Err(BridgeError::IdentityChanged)
        } else {
            Ok(())
        }
    }

    /// By what the store knows: `refuse_changed_identity` has just asked.
    async fn signed_devices(&self, user_id: &UserId) -> Result<Vec<Device>> {
        let devices = self.client.encryption().get_user_devices(user_id).await;
        Ok(devices
            .map_err(sdk)?
            .devices()
            .filter(Device::is_cross_signed_by_owner)
            .collect())
    }
}

/// Whether the homeserver gives new members what was said before them.
fn shows_history(room: &Room) -> bool {
    !matches!(
        room.history_visibility_or_default(),
        HistoryVisibility::Joined | HistoryVisibility::Invited
    )
}

/// Whether an encrypted event is a message as people see it, or may be one.
async fn is_message(
    room: &Room,
    event: &Raw<AnySyncTimelineEvent>,
    content: Option<&RoomEncryptedEventContent>,
) -> Result<bool> {
    let Some(content) = content else {
        return Ok(true);
    };
    let event = room
        .decrypt_event(event.cast_ref_unchecked(), None)
        .await
        .map_err(sdk)?;
    if !matches!(event.kind, TimelineEventKind::Decrypted(_)) {
        return Ok(true);
    }
    let is_edit = content
        .relates_to
        .as_ref()
        .is_some_and(|relation| relation["rel_type"] == "m.replace");
    let event_type = event.raw().get_field::<String>("type").map_err(sdk)?;
    Ok(!is_edit && matches!(event_type.as_deref(), Some("m.room.message" | "m.sticker")))
}
