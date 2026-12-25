//! What Dart sees. Everything here is a thin cover over the crate, which is tested on its own.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, LazyLock, Weak},
};

use flutter_rust_bridge::frb;
use matrix_sdk::ruma::{EventId, RoomId, UserId};
use tokio::runtime::Handle;

use crate::{
    BridgeClient, BridgeError, ClientConfig, IdentityReset, IncomingVerification, Message, QrFlow,
    Session, VerificationFlow, frb_generated::StreamSink,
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
    UnknownRoom,
    NotJoined,
    InvalidRoomKeys,
    OtherSession,
    UnsupportedVerification,
    VerificationCancelled,
    InvalidQrCode,
    /// What the user typed is no recovery key: a character is missing, wrong or too many.
    MalformedRecoveryKey,
    /// A recovery key that was replaced, or one of another account.
    WrongRecoveryKey,
    UnsupportedAuth,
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
            BridgeError::UnknownRoom => MatrixErrorKind::UnknownRoom,
            BridgeError::NotJoined => MatrixErrorKind::NotJoined,
            BridgeError::OtherSession => MatrixErrorKind::OtherSession,
            BridgeError::InvalidRoomKeys => MatrixErrorKind::InvalidRoomKeys,
            BridgeError::UnsupportedVerification => MatrixErrorKind::UnsupportedVerification,
            BridgeError::VerificationCancelled(_) => MatrixErrorKind::VerificationCancelled,
            BridgeError::InvalidQrCode => MatrixErrorKind::InvalidQrCode,
            BridgeError::MalformedRecoveryKey => MatrixErrorKind::MalformedRecoveryKey,
            BridgeError::WrongRecoveryKey => MatrixErrorKind::WrongRecoveryKey,
            BridgeError::UnsupportedAuth => MatrixErrorKind::UnsupportedAuth,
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

type Answer<T> = Result<T, MatrixException>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatrixMessageState {
    Readable,
    /// This device has no key for it, for now.
    Undecryptable,
    /// A device its owner did not sign sent it.
    UntrustedDevice,
}

pub struct MatrixMessage {
    pub state: MatrixMessageState,
    /// The event in clear, as JSON, when it is readable.
    pub event: Option<String>,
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

    pub async fn recover(&self, recovery_key: String) -> Answer<()> {
        Ok(self.client().recover(&recovery_key).await?)
    }

    pub async fn new_recovery_key(&self) -> Answer<String> {
        Ok(self.client().new_recovery_key().await?)
    }

    pub async fn reset_identity(&self) -> Answer<MatrixIdentityReset> {
        Ok(MatrixIdentityReset {
            reset: self.client().reset_identity().await?,
        })
    }

    /// `auth` is the JSON answer to the homeserver's challenge. Returns the new recovery key.
    pub async fn finish_reset(&self, reset: MatrixIdentityReset, auth: String) -> Answer<String> {
        let auth = serde_json::from_str(&auth).map_err(invalid)?;
        Ok(self.client().finish_reset(reset.reset, auth).await?)
    }

    /// Returns the event ID.
    pub async fn send_text(&self, room_id: String, body: String) -> Answer<String> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self.client().send_text(&room_id, &body).await?)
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

    /// The content of a state event with an empty state key, as JSON.
    pub async fn room_state(&self, room_id: String, event_type: String) -> Answer<Option<String>> {
        let room_id = RoomId::parse(room_id).map_err(invalid)?;
        Ok(self
            .client()
            .room_state(&room_id, &event_type)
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

    /// Encrypted to-device messages from devices their owners signed, until Dart stops listening.
    pub async fn signed_to_device(&self, sink: StreamSink<MatrixToDevice>) {
        let mut messages = self.client().signed_to_device();
        self.runtime.spawn(async move {
            loop {
                match messages.recv().await {
                    Ok(message) => {
                        let message = MatrixToDevice {
                            event_type: message.event_type,
                            sender: message.sender.to_string(),
                            device_id: message.device_id.to_string(),
                            content: message.content.to_string(),
                        };
                        if sink.add(message).is_err() {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        });
    }

    pub async fn request_verification(&self) -> Answer<MatrixVerification> {
        Ok(MatrixVerification {
            flow: self.client().request_verification().await?,
        })
    }

    /// Requests from other devices of the account, until Dart stops listening.
    pub async fn incoming_verifications(&self, sink: StreamSink<MatrixVerificationRequest>) {
        let mut incoming = self.client().incoming_verifications();
        self.runtime.spawn(async move {
            while let Ok(request) = incoming.recv().await {
                if sink.add(MatrixVerificationRequest { request }).is_err() {
                    return;
                }
            }
        });
    }
}

/// A to-device message that arrived encrypted from a device its owner signed.
#[derive(Debug, Clone)]
pub struct MatrixToDevice {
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

    pub async fn show_qr(&self) -> Answer<MatrixQr> {
        let (bytes, flow) = self.flow.show_qr().await?;
        Ok(MatrixQr { bytes, flow })
    }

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
