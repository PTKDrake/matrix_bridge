//! What Dart sees. Everything here is a thin cover over the crate, which is tested on its own.

use std::path::PathBuf;

use flutter_rust_bridge::frb;
use matrix_sdk::ruma::{EventId, RoomId};
use tokio::runtime::Handle;

use crate::{
    BridgeClient, BridgeError, ClientConfig, IdentityReset, IncomingVerification, Message, QrFlow,
    Session, VerificationFlow, frb_generated::StreamSink,
};

#[frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
}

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
    UnsupportedVerification,
    VerificationCancelled,
    InvalidQrCode,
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
            BridgeError::UnsupportedVerification => MatrixErrorKind::UnsupportedVerification,
            BridgeError::VerificationCancelled(_) => MatrixErrorKind::VerificationCancelled,
            BridgeError::InvalidQrCode => MatrixErrorKind::InvalidQrCode,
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

/// One chat device, with its session and encrypted store.
#[frb(opaque)]
pub struct MatrixDevice {
    client: Option<BridgeClient>,
    runtime: Handle,
}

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
        let config = ClientConfig {
            homeserver_url,
            store_path: PathBuf::from(store_path),
            store_key,
        };
        Ok(Self {
            client: Some(BridgeClient::open(config).await?),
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
        let (state, event) = match self.client().message(&room_id, &event_id).await? {
            Message::Content(event) => (MatrixMessageState::Readable, Some(event.to_string())),
            Message::Undecryptable => (MatrixMessageState::Undecryptable, None),
            Message::UntrustedDevice => (MatrixMessageState::UntrustedDevice, None),
        };
        Ok(MatrixMessage { state, event })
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
