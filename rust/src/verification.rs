use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::{
    Client,
    encryption::verification::{
        QrVerification, QrVerificationData, QrVerificationState, Verification, VerificationRequest,
        VerificationRequestState,
    },
    ruma::events::key::verification::{
        VerificationMethod, request::ToDeviceKeyVerificationRequestEvent,
    },
};
use tokio::sync::broadcast;

use crate::{
    client::BridgeClient,
    error::{BridgeError, Result, sdk},
};

/// Emoji are not offered: one device shows a QR code and the other scans it.
fn methods() -> Vec<VerificationMethod> {
    vec![
        VerificationMethod::QrCodeScanV1,
        VerificationMethod::QrCodeShowV1,
        VerificationMethod::ReciprocateV1,
    ]
}

/// Another device of the account asks this one to verify it.
#[derive(Clone)]
pub struct IncomingVerification {
    pub device_id: String,
    request: VerificationRequest,
}

impl IncomingVerification {
    pub async fn accept(&self) -> Result<VerificationFlow> {
        self.request
            .accept_with_methods(methods())
            .await
            .map_err(sdk)?;
        Ok(VerificationFlow {
            request: self.request.clone(),
        })
    }

    pub async fn decline(&self) -> Result<()> {
        self.request.cancel().await.map_err(sdk)
    }
}

pub(crate) fn listen(client: &Client, incoming: broadcast::Sender<IncomingVerification>) {
    client.add_event_handler(
        move |event: ToDeviceKeyVerificationRequestEvent, client: Client| {
            let incoming = incoming.clone();
            async move {
                if Some(event.sender.as_ref()) != client.user_id() {
                    return;
                }
                let request = client
                    .encryption()
                    .get_verification_request(&event.sender, &event.content.transaction_id)
                    .await;
                if let Some(request) = request {
                    // Nobody listening is fine: the app may have no screen for it open.
                    let _ = incoming.send(IncomingVerification {
                        device_id: event.content.from_device.to_string(),
                        request,
                    });
                }
            }
        },
    );
}

impl BridgeClient {
    /// Asks the verified devices of the account to verify this one.
    ///
    /// A device ignores the request of one it has not heard of yet, such as when it was offline since this one logged
    /// in and gets both with one sync. So let people ask again when nothing answers: asking ends the request before,
    /// as two open ones would cancel each other.
    pub async fn request_verification(&self) -> Result<VerificationFlow> {
        let encryption = self.sdk().encryption();
        let user_id = self.sdk().user_id().ok_or(BridgeError::NotVerified)?;
        let identity = encryption
            .request_user_identity(user_id)
            .await
            .map_err(sdk)?
            .ok_or(BridgeError::NoIdentity)?;
        let mut asked = self.asked.lock().await;
        if let Some(before) = asked.take()
            && !before.is_done()
            && !before.is_cancelled()
        {
            before.cancel().await.map_err(sdk)?;
        }
        let request = identity
            .request_verification_with_methods(methods())
            .await
            .map_err(sdk)?;
        *asked = Some(request.clone());
        Ok(VerificationFlow { request })
    }
}

pub struct VerificationFlow {
    request: VerificationRequest,
}

impl VerificationFlow {
    /// Waits until both devices take part, and returns what the other one can do.
    pub async fn ready(&self) -> Result<Vec<String>> {
        let mut changes = self.request.changes();
        let mut state = self.request.state();
        loop {
            match state {
                VerificationRequestState::Ready { their_methods, .. } => {
                    return Ok(their_methods
                        .iter()
                        .map(|method| method.as_str().to_owned())
                        .collect());
                }
                VerificationRequestState::Cancelled(info) => {
                    return Err(BridgeError::VerificationCancelled(info.reason().to_owned()));
                }
                _ => {}
            }
            state = changes
                .next()
                .await
                .ok_or_else(|| BridgeError::VerificationCancelled("closed".to_owned()))?;
        }
    }

    /// The bytes of the QR code this device shows.
    pub async fn show_qr(&self) -> Result<(Vec<u8>, QrFlow)> {
        let qr = self
            .request
            .generate_qr_code()
            .await
            .map_err(sdk)?
            .ok_or(BridgeError::UnsupportedVerification)?;
        Ok((qr.to_bytes().map_err(sdk)?, QrFlow { qr }))
    }

    /// Takes the bytes of the QR code the other device shows, and tells it the code was scanned.
    pub async fn scan_qr(&self, bytes: &[u8]) -> Result<QrFlow> {
        let data = QrVerificationData::from_bytes(bytes).map_err(|_| BridgeError::InvalidQrCode)?;
        let qr = self
            .request
            .scan_qr_code(data)
            .await
            .map_err(|_| BridgeError::InvalidQrCode)?
            .ok_or(BridgeError::UnsupportedVerification)?;
        qr.confirm().await.map_err(sdk)?;
        Ok(QrFlow { qr })
    }

    pub async fn cancel(&self) -> Result<()> {
        self.request.cancel().await.map_err(sdk)
    }

    /// The QR flow the other device started, for a device that shows no code.
    pub fn transitioned(&self) -> Option<QrFlow> {
        match self.request.state() {
            VerificationRequestState::Transitioned {
                verification: Verification::QrV1(qr),
            } => Some(QrFlow { qr }),
            _ => None,
        }
    }
}

pub struct QrFlow {
    qr: QrVerification,
}

impl QrFlow {
    /// Waits until the other device has scanned the code of this one; the user then confirms it.
    pub async fn scanned(&self) -> Result<()> {
        self.wait(|state| matches!(state, QrVerificationState::Scanned))
            .await
    }

    pub async fn confirm(&self) -> Result<()> {
        self.qr.confirm().await.map_err(sdk)
    }

    pub async fn done(&self) -> Result<()> {
        self.wait(|state| matches!(state, QrVerificationState::Done { .. }))
            .await
    }

    async fn wait(&self, reached: impl Fn(&QrVerificationState) -> bool) -> Result<()> {
        let mut changes = self.qr.changes();
        loop {
            let state = self.qr.state();
            if reached(&state) {
                return Ok(());
            }
            if let QrVerificationState::Cancelled(info) = state {
                return Err(BridgeError::VerificationCancelled(info.reason().to_owned()));
            }
            // The state is read again after a while, so a change between reading and waiting is not missed.
            let _ = tokio::time::timeout(Duration::from_secs(1), changes.next()).await;
        }
    }
}
