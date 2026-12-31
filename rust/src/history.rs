//! Pieces an app needs to share the history of a room its own way, beside what the SDK shares on invite.

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};

use matrix_sdk::{
    Client, RoomState,
    deserialized_responses::{AlgorithmInfo, EncryptionInfo, RawAnySyncOrStrippedState},
    ruma::{
        MilliSecondsSinceUnixEpoch, OwnedDeviceId, OwnedUserId, RoomId, UserId,
        events::{AnyToDeviceEvent, StateEventType, room::member::MembershipState},
        serde::Raw,
    },
};
use matrix_sdk_base::crypto::{
    encrypt_room_key_export,
    olm::ExportedRoomKey,
    store::{
        CryptoStore,
        types::{Changes, RoomPendingKeyBundleDetails},
    },
};
use rand::{Rng, distributions::Alphanumeric};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{
        Mutex,
        broadcast::{self, error::RecvError},
        mpsc,
    },
    time::{Instant, sleep},
};

use crate::{
    BridgeClient,
    error::{BridgeError, Result, sdk},
    groups::state_now,
};

/// The arrivals the app has not forgotten, in the store.
const ARRIVALS: &[u8] = b"matrix_bridge.to_device";
/// Someone may be away for days before their app takes what came.
const KEPT_FOR: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const MOST_KEPT: usize = 100;
/// When to look for a sender again whom the homeserver could not tell of.
const ASK_AGAIN: Duration = Duration::from_secs(30);

/// A to-device message that arrived encrypted from a device its owner cross-signed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignedToDevice {
    /// Of this device, for `forget_to_device`.
    pub id: String,
    pub event_type: String,
    pub sender: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub content: Value,
}

/// An encrypted to-device message whose sender may still have to be checked.
#[derive(Clone, Serialize, Deserialize)]
struct Arrival {
    message: SignedToDevice,
    sender_key: String,
    received_at: SystemTime,
}

impl Arrival {
    fn new(raw: &Raw<AnyToDeviceEvent>, info: EncryptionInfo) -> Option<Self> {
        let AlgorithmInfo::OlmV1Curve25519AesSha2 {
            curve25519_public_key_base64: sender_key,
        } = info.algorithm_info
        else {
            return None;
        };
        let sender: OwnedUserId = raw.get_field("sender").ok()??;
        if sender != info.sender {
            return None;
        }
        Some(Self {
            message: SignedToDevice {
                id: random_text(16),
                event_type: raw.get_field("type").ok()??,
                sender,
                device_id: info.sender_device?,
                content: raw.get_field("content").ok()??,
            },
            sender_key,
            received_at: SystemTime::now(),
        })
    }

    /// Those of Matrix are for the SDK, which has taken them.
    fn is_for_the_app(&self) -> bool {
        let event_type = &self.message.event_type;
        !event_type.starts_with("m.") && !event_type.starts_with("io.element.")
    }

    fn is_fresh(&self) -> bool {
        self.received_at.elapsed().is_ok_and(|age| age < KEPT_FOR)
    }

    /// Whether the sender's owner signed it. An error is no answer: the homeserver may have to tell their devices.
    async fn is_signed(&self, client: &Client) -> Result<bool> {
        let (sender, device_id) = (&self.message.sender, &self.message.device_id);
        let encryption = client.encryption();
        let mut device = encryption
            .get_device(sender, device_id)
            .await
            .map_err(sdk)?;
        if device.is_none() {
            // The first message of someone not met before may arrive before their devices are known.
            encryption
                .request_user_identity(sender)
                .await
                .map_err(sdk)?;
            device = encryption
                .get_device(sender, device_id)
                .await
                .map_err(sdk)?;
        }
        Ok(device.is_some_and(|device| {
            device.is_cross_signed_by_owner()
                && device
                    .curve25519_key()
                    .is_some_and(|key| key.to_base64() == self.sender_key)
        }))
    }
}

/// The to-device messages for the app. Matrix gives each to the device once, so they stay in the store until the app has
/// done with them.
#[derive(Clone)]
pub(crate) struct Inbox {
    /// What arrives from now on, or none when its sender could not be looked up and it is only in the store. Who listens
    /// and falls behind reads the store again.
    told: broadcast::Sender<Option<SignedToDevice>>,
    /// Held while the kept ones change.
    changing: Arc<Mutex<()>>,
}

impl Inbox {
    pub(crate) fn listen(client: &Client) -> Self {
        let inbox = Self {
            told: broadcast::channel(64).0,
            changing: Arc::default(),
        };
        let listening = inbox.clone();
        client.add_event_handler(
            move |raw: Raw<AnyToDeviceEvent>, info: Option<EncryptionInfo>, client: Client| {
                let inbox = listening.clone();
                async move {
                    let Some(arrival) = info.and_then(|info| Arrival::new(&raw, info)) else {
                        return;
                    };
                    if arrival.is_for_the_app() {
                        // Without a store it is told all the same.
                        let _ = inbox
                            .change(&client, |kept| kept.push(arrival.clone()))
                            .await;
                    }
                    // Checking the sender may ask the homeserver for their devices, which must not hold up the sync.
                    tokio::spawn(async move {
                        let message = match inbox.is_signed(&client, &arrival).await {
                            Ok(true) => Some(arrival.message),
                            Ok(false) => return,
                            Err(_) => None,
                        };
                        let _ = inbox.told.send(message);
                    });
                }
            },
        );
        inbox
    }

    /// Drops one that is not. An error is no answer.
    async fn is_signed(&self, client: &Client, arrival: &Arrival) -> Result<bool> {
        let is_signed = arrival.is_signed(client).await?;
        if !is_signed {
            let _ = self.forget(client, &arrival.message.id).await;
        }
        Ok(is_signed)
    }

    /// Tells what is kept, and then what arrives, each message once.
    async fn follow(
        &self,
        client: &Client,
        mut told: broadcast::Receiver<Option<SignedToDevice>>,
        listener: mpsc::UnboundedSender<SignedToDevice>,
    ) {
        // Those kept, which can arrive while they are read.
        let mut seen = HashSet::new();
        loop {
            let mut has_unknown = false;
            // It also drops what is too old by now.
            for arrival in self.change(client, |_| {}).await.unwrap_or_default() {
                if seen.contains(&arrival.message.id) {
                    continue;
                }
                match self.is_signed(client, &arrival).await {
                    Ok(true) => {
                        seen.insert(arrival.message.id.clone());
                        if listener.send(arrival.message).is_err() {
                            return;
                        }
                    }
                    Ok(false) => {}
                    Err(_) => has_unknown = true,
                }
            }
            let again = sleep(ASK_AGAIN);
            tokio::pin!(again);
            loop {
                let message = tokio::select! {
                    message = told.recv() => message,
                    () = listener.closed() => return,
                    () = &mut again, if has_unknown => break,
                };
                match message {
                    Ok(Some(message)) => {
                        if seen.insert(message.id.clone()) && listener.send(message).is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        if !has_unknown {
                            has_unknown = true;
                            again.as_mut().reset(Instant::now() + ASK_AGAIN);
                        }
                    }
                    Err(RecvError::Lagged(_)) => break,
                    Err(RecvError::Closed) => return,
                }
            }
        }
    }

    async fn forget(&self, client: &Client, id: &str) -> Result<()> {
        self.change(client, |kept| {
            kept.retain(|arrival| arrival.message.id != id)
        })
        .await?;
        Ok(())
    }

    /// Returns those that are kept now.
    async fn change(
        &self,
        client: &Client,
        change: impl FnOnce(&mut Vec<Arrival>),
    ) -> Result<Vec<Arrival>> {
        let _changing = self.changing.lock().await;
        let mut kept = kept(client).await?;
        change(&mut kept);
        kept.retain(Arrival::is_fresh);
        let too_many = kept.len().saturating_sub(MOST_KEPT);
        kept.drain(..too_many);
        let written = serde_json::to_vec(&kept).map_err(sdk)?;
        client
            .state_store()
            .set_custom_value_no_read(ARRIVALS, written)
            .await
            .map_err(sdk)?;
        Ok(kept)
    }
}

async fn kept(client: &Client) -> Result<Vec<Arrival>> {
    let kept = client.state_store().get_custom_value(ARRIVALS).await;
    match kept.map_err(sdk)? {
        Some(kept) => serde_json::from_slice(&kept).map_err(sdk),
        None => Ok(Vec::new()),
    }
}

fn random_text(length: usize) -> String {
    rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from)
        .collect()
}

impl BridgeClient {
    /// Encrypted to-device messages from devices their owners signed; anything else is dropped. Those of the app's own
    /// types come again each time it listens, also after a restart, until `forget_to_device` or for a week.
    pub fn signed_to_device(&self) -> mpsc::UnboundedReceiver<SignedToDevice> {
        let (listener, messages) = mpsc::unbounded_channel();
        let (client, inbox) = (self.client.clone(), self.inbox.clone());
        let told = inbox.told.subscribe();
        self.run(async move { inbox.follow(&client, told, listener).await });
        messages
    }

    /// Drops a message of `signed_to_device` the app is done with.
    pub async fn forget_to_device(&self, id: &str) -> Result<()> {
        self.inbox.forget(&self.client, id).await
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
        let passphrase = random_text(32);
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
        // Joining matters more than the history.
        let _ = self.expect_history(room_id).await;
        self.client.join_room_by_id(room_id).await.map_err(sdk)?;
        Ok(())
    }

    /// Notes who invited the user, whose history the SDK then takes for a day, also when it comes after the user joined.
    /// The SDK notes it itself, but only when the homeserver's answer is faster than the sync that tells of the joining.
    async fn expect_history(&self, room_id: &RoomId) -> Result<()> {
        let room = self.room(room_id)?;
        if room.state() != RoomState::Invited {
            return Ok(());
        }
        let Some(inviter) = room.invite_details().await.map_err(sdk)?.inviter else {
            return Ok(());
        };
        let details = RoomPendingKeyBundleDetails {
            room_id: room_id.to_owned(),
            invite_accepted_at: MilliSecondsSinceUnixEpoch::now(),
            inviter: inviter.user_id().to_owned(),
        };
        let changes = Changes {
            rooms_pending_key_bundle: HashMap::from([(room_id.to_owned(), Some(details))]),
            ..Changes::default()
        };
        let store = self.crypto_store().await?;
        store.save_changes(changes).await.map_err(sdk)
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

    /// The content of a state event as the homeserver has it now, for a change that keeps the rest of it: the store can be
    /// behind. It fails without an answer.
    pub async fn latest_room_state(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
    ) -> Result<Option<Value>> {
        state_now(&self.client, room_id, event_type.into(), state_key).await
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
