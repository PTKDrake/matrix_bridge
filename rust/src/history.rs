//! Pieces an app needs to share the history of a room its own way, beside what the SDK shares on invite.

use std::path::PathBuf;

use matrix_sdk::{
    Client, RoomState,
    deserialized_responses::{AlgorithmInfo, EncryptionInfo, RawAnySyncOrStrippedState},
    ruma::{
        OwnedDeviceId, OwnedUserId, RoomId, UserId,
        events::{AnyToDeviceEvent, StateEventType, room::member::MembershipState},
        serde::Raw,
    },
};
use matrix_sdk_base::crypto::{encrypt_room_key_export, olm::ExportedRoomKey};
use rand::{Rng, distributions::Alphanumeric};
use serde_json::Value;
use tokio::sync::broadcast;

use crate::{
    BridgeClient,
    error::{BridgeError, Result, sdk},
};

/// A to-device message that arrived encrypted from a device its owner cross-signed.
#[derive(Debug, Clone)]
pub struct SignedToDevice {
    pub event_type: String,
    pub sender: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub content: Value,
}

pub(crate) fn listen(client: &Client, signed: broadcast::Sender<SignedToDevice>) {
    client.add_event_handler(
        move |raw: Raw<AnyToDeviceEvent>, info: Option<EncryptionInfo>, client: Client| {
            let signed = signed.clone();
            async move {
                // Checking the sender may ask the homeserver for their devices, which must not hold up the sync.
                tokio::spawn(async move {
                    if let Some(message) = check(&client, raw, info).await {
                        let _ = signed.send(message);
                    }
                });
            }
        },
    );
}

async fn check(
    client: &Client,
    raw: Raw<AnyToDeviceEvent>,
    info: Option<EncryptionInfo>,
) -> Option<SignedToDevice> {
    let info = info?;
    let AlgorithmInfo::OlmV1Curve25519AesSha2 {
        curve25519_public_key_base64,
    } = &info.algorithm_info
    else {
        return None;
    };
    let sender: OwnedUserId = raw.get_field("sender").ok()??;
    if sender != info.sender {
        return None;
    }
    let device_id = info.sender_device.clone()?;
    let encryption = client.encryption();
    if encryption
        .get_device(&sender, &device_id)
        .await
        .ok()?
        .is_none()
    {
        // The first message of someone not met before may arrive before their devices are known.
        encryption.request_user_identity(&sender).await.ok()?;
    }
    let device = encryption.get_device(&sender, &device_id).await.ok()??;
    let signed = device.is_cross_signed_by_owner()
        && device
            .curve25519_key()
            .is_some_and(|key| key.to_base64() == *curve25519_public_key_base64);
    if !signed {
        return None;
    }
    Some(SignedToDevice {
        event_type: raw.get_field("type").ok()??,
        sender,
        device_id,
        content: raw.get_field("content").ok()??,
    })
}

impl BridgeClient {
    /// Encrypted to-device messages from devices their owners signed; anything else is dropped.
    pub fn signed_to_device(&self) -> broadcast::Receiver<SignedToDevice> {
        self.signed.subscribe()
    }

    /// Adds room keys in the format of a key export, all of one room. Returns how many were new or better.
    pub async fn import_room_keys(&self, room_id: &RoomId, keys: Vec<Value>) -> Result<usize> {
        let keys = keys
            .into_iter()
            .map(serde_json::from_value::<ExportedRoomKey>)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| BridgeError::InvalidRoomKeys)?;
        if keys.is_empty() || keys.iter().any(|key| key.room_id != room_id) {
            return Err(BridgeError::InvalidRoomKeys);
        }
        // The SDK imports keys only from an export file. This one lives a moment, encrypted with a passphrase
        // nobody keeps, so no key reaches the disk in clear.
        let passphrase: String = rand::thread_rng()
            .sample_iter(&Alphanumeric)
            .take(32)
            .map(char::from)
            .collect();
        let export = encrypt_room_key_export(&keys, &passphrase, 1).map_err(sdk)?;
        let path = self.store_path.join(format!("import-{}", &passphrase[..8]));
        std::fs::write(&path, export).map_err(sdk)?;
        let imported = self
            .client
            .encryption()
            .import_room_keys(PathBuf::from(&path), &passphrase)
            .await;
        std::fs::remove_file(&path).map_err(sdk)?;
        Ok(imported.map_err(sdk)?.imported_count)
    }

    /// Joins a room the user was invited to, taking the history shared with the invitation.
    pub async fn join(&self, room_id: &RoomId) -> Result<()> {
        self.client.join_room_by_id(room_id).await.map_err(sdk)?;
        Ok(())
    }

    /// The content of a state event of a joined room, for most types with an empty state key, by what the store has.
    pub async fn room_state(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<Option<Value>> {
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        if room.state() != RoomState::Joined {
            return Err(BridgeError::NotJoined);
        }
        Ok(
            match room
                .get_state_event(StateEventType::from(event_type), state_key)
                .await
                .map_err(sdk)?
            {
                Some(RawAnySyncOrStrippedState::Sync(raw)) => {
                    raw.get_field("content").map_err(sdk)?
                }
                _ => None,
            },
        )
    }

    /// Whether a user is a member of a joined room and may invite others into it.
    pub async fn may_invite(&self, room_id: &RoomId, user_id: &UserId) -> Result<bool> {
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        if room.state() != RoomState::Joined {
            return Err(BridgeError::NotJoined);
        }
        Ok(room
            .get_member(user_id)
            .await
            .map_err(sdk)?
            .is_some_and(|member| {
                *member.membership() == MembershipState::Join && member.can_invite()
            }))
    }
}
