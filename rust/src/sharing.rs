//! Giving someone who is added to a room what was said before: all of it, or the latest messages.

use std::{collections::HashMap, time::Duration};

use matrix_sdk::{
    Client, Room,
    deserialized_responses::{TimelineEventKind, WithheldCode},
    encryption::identities::Device,
    ruma::{
        RoomId, UInt, UserId,
        api::client::message::get_message_events::v3 as messages,
        events::{AnySyncTimelineEvent, StateEventType},
        serde::Raw,
    },
};
use matrix_sdk_base::crypto::{
    CollectStrategy,
    olm::ExportedRoomKey,
    store::CryptoStore,
    types::{
        events::{
            EventType,
            room::encrypted::{RoomEncryptedEventContent, RoomEventEncryptionScheme},
            room_key_bundle::RoomKeyBundleContent,
            room_key_withheld::RoomKeyWithheldContent,
        },
        room_history::RoomKeyBundle,
    },
};
use matrix_sdk_sqlite::SqliteCryptoStore;
use serde_json::{Value, json};
use tokio::{sync::oneshot, time::timeout};

use crate::{
    BridgeClient,
    actions::soon,
    error::{BridgeError, Result, sdk},
    groups::{ask_in, is_member, state_now},
    identities::has_changed_identity,
};

/// How long sharing may take, with all its requests.
const SHARE_TIMEOUT: Duration = Duration::from_secs(60);
/// How much of that the key backup may take.
const BACKUP_TIMEOUT: Duration = Duration::from_secs(20);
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
    /// No device of the person has all the keys, or the room does not show or share its history. What went before that
    /// was known, or to a device that did not get the rest, stays with them.
    Undelivered,
}

impl BridgeClient {
    /// Invites someone and then shares all keys of the room this device has, or finds in the key backup, in the form of
    /// MSC4268: a file, and encrypted to-device messages that tell where it is. It leaves out those whose sender did not say
    /// that new members may read them. No key leaves this device before the homeserver took the invitation, as the SDK's own
    /// way does: the other device would keep them, and use them with the next invitation, also one of `invite`.
    ///
    /// When only the history fails they are invited all the same, and the answer is `Undelivered`, as it is for someone in
    /// the room or invited already: `share_recent_history` is for them.
    ///
    /// `setting` is the type of a state event by which the people of a room allow this, if the app has one: a room that has
    /// it, with an empty state key, shares nothing unless its `allowed` is true at the moment the keys would go.
    pub async fn invite_with_history(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        setting: Option<&str>,
    ) -> Result<HistoryDelivery> {
        self.require_verified().await?;
        let room = self.room(room_id)?;
        self.refuse_changed_identity(&room, user_id).await?;
        let (tell, mut invited) = oneshot::channel();
        let asked = ask_in(self.client.clone(), room_id.to_owned(), user_id.to_owned());
        let asked = async move {
            asked.await?;
            let _ = tell.send(());
            Ok(())
        };
        self.change_membership(room_id, user_id, true, asked)
            .await?;
        if invited.try_recv().is_err() {
            return Ok(HistoryDelivery::Undelivered);
        }
        let shared = timeout(SHARE_TIMEOUT, self.share_all(&room, user_id, setting)).await;
        Ok(shared
            .unwrap_or(Err(BridgeError::SyncTimeout))
            .unwrap_or(HistoryDelivery::Undelivered))
    }

    async fn share_all(
        &self,
        room: &Room,
        user_id: &UserId,
        setting: Option<&str>,
    ) -> Result<HistoryDelivery> {
        let room_id = room.room_id();
        let encryption = self.client.encryption();
        let backups = encryption.backups();
        // Without an answer, what this device has already goes all the same: there is no second try.
        let _ = timeout(BACKUP_TIMEOUT, backups.download_room_keys_for_room(room_id)).await;
        let bundle = self.key_bundle(room_id).await?;
        if bundle.room_keys.is_empty() {
            return Ok(HistoryDelivery::Empty);
        }
        let bundle = serde_json::to_vec(&bundle).map_err(sdk)?;
        let file = self
            .client
            .upload_encrypted_file(&mut bundle.as_slice())
            .await
            .map_err(sdk)?;
        let content = json!({ "room_id": room_id, "file": file });
        let event_type = RoomKeyBundleContent::EVENT_TYPE;
        self.deliver(room, user_id, setting, event_type, &[content])
            .await
    }

    /// All keys of a room that may be shared, and which may not, so the other side can say why it cannot read those.
    async fn key_bundle(&self, room_id: &RoomId) -> Result<RoomKeyBundle> {
        let store = self.crypto_store().await?;
        let own_device = self.client.device_id().ok_or(BridgeError::NotVerified)?;
        let mut bundle = RoomKeyBundle::default();
        let sessions = store.get_inbound_group_sessions_by_room_id(room_id).await;
        for session in sessions.map_err(sdk)? {
            if session.shared_history() {
                bundle.room_keys.push(session.export().await.into());
            } else {
                bundle.withheld.push(RoomKeyWithheldContent::new(
                    session.algorithm().to_owned(),
                    WithheldCode::HistoryNotShared,
                    room_id.to_owned(),
                    session.session_id().to_owned(),
                    session.sender_key().to_owned(),
                    own_device.to_owned(),
                ));
            }
        }
        // Those this device was told so of itself.
        let withheld = store.get_withheld_sessions_by_room_id(room_id).await;
        for withheld in withheld.map_err(sdk)? {
            if withheld.content.withheld_code() == WithheldCode::HistoryNotShared {
                bundle.withheld.push(withheld.content);
            }
        }
        Ok(bundle)
    }

    /// Sends keys to the devices the person signed. Right before each message the homeserver is asked whether the person is
    /// in the room or invited, and whether the room shows and shares its history: the store can be behind, and all of it can
    /// change while the message before is sent. This device removes nobody between that answer and the message.
    async fn deliver(
        &self,
        room: &Room,
        user_id: &UserId,
        setting: Option<&str>,
        event_type: &str,
        contents: &[Value],
    ) -> Result<HistoryDelivery> {
        let _members = self.changing_members.lock().await;
        // Again, as finding and uploading the keys can take a while.
        self.refuse_changed_identity(room, user_id).await?;
        let mut devices = self.signed_devices(user_id).await?;
        for content in contents {
            if devices.is_empty() {
                break;
            }
            if !is_member(&self.client, room.room_id(), user_id).await?
                || !shows_history(&self.client, room.room_id()).await?
                || !allows_sharing(&self.client, room.room_id(), setting).await?
            {
                return Ok(HistoryDelivery::Undelivered);
            }
            let content = Raw::new(content).map_err(sdk)?;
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

    /// Shares the latest `count` messages of a room with someone who was invited before: the keys of their sessions, each
    /// moved on to the first of these messages, so it opens nothing older. Each device the person signed gets them in
    /// encrypted to-device messages of `event_type`, with the `room_id` and the `keys` `import_room_keys` takes.
    ///
    /// Messages are `m.room.message` and `m.sticker`. An edit is none, while one that was taken back, or that this device
    /// cannot read, counts: less than was asked for may be shared, and never more. `setting` is as for `invite_with_history`.
    pub async fn share_recent_history(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        count: u32,
        event_type: &str,
        setting: Option<&str>,
    ) -> Result<HistoryDelivery> {
        let shared = self.share_recent(room_id, user_id, count, event_type, setting);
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
        setting: Option<&str>,
    ) -> Result<HistoryDelivery> {
        self.require_verified().await?;
        let room = self.room(room_id)?;
        self.refuse_changed_identity(&room, user_id).await?;
        let keys = self.recent_keys(&room, count).await?;
        if keys.is_empty() {
            return Ok(HistoryDelivery::Empty);
        }
        let contents: Vec<_> = keys
            .chunks(KEYS_PER_MESSAGE)
            .map(|keys| json!({ "room_id": room_id, "keys": keys }))
            .collect();
        self.deliver(&room, user_id, setting, event_type, &contents)
            .await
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

/// Whether the homeserver gives new members what was said before them, as it has it now. Only what is known to do so counts;
/// a room that says nothing does, by the specification.
async fn shows_history(client: &Client, room_id: &RoomId) -> Result<bool> {
    let visibility = state_now(client, room_id, StateEventType::RoomHistoryVisibility, "").await?;
    Ok(visibility.is_none_or(|content| {
        matches!(
            content["history_visibility"].as_str(),
            Some("shared" | "world_readable")
        )
    }))
}

/// Whether the setting the app has for this, if it has one, lets the history be shared.
async fn allows_sharing(client: &Client, room_id: &RoomId, setting: Option<&str>) -> Result<bool> {
    let Some(setting) = setting else {
        return Ok(true);
    };
    let content = state_now(client, room_id, setting.into(), "").await?;
    Ok(content.is_none_or(|content| content["allowed"] == true))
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
