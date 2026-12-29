use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::{
    Client, Error,
    encryption::verification::{
        CancelInfo, QrVerification, QrVerificationData, QrVerificationState, VerificationRequest,
        VerificationRequestState,
    },
    event_handler::EventHandlerDropGuard,
    ruma::events::key::verification::{
        VerificationMethod, cancel::CancelCode, request::ToDeviceKeyVerificationRequestEvent,
        start::ToDeviceKeyVerificationStartEvent,
    },
};
use tokio::sync::broadcast;

use crate::{
    client::{BridgeClient, holds_identity},
    error::{BridgeError, Result, sdk},
};

/// How often a wait looks at the state again, so a change between reading and waiting is not missed.
const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// Emoji are not offered: one device shows a QR code and the other scans it.
fn methods() -> Vec<VerificationMethod> {
    vec![
        VerificationMethod::QrCodeScanV1,
        VerificationMethod::QrCodeShowV1,
        VerificationMethod::ReciprocateV1,
    ]
}

fn names(methods: &[VerificationMethod]) -> Vec<String> {
    methods
        .iter()
        .map(|method| method.as_str().to_owned())
        .collect()
}

fn cancelled(info: &CancelInfo) -> BridgeError {
    match info.cancel_code() {
        CancelCode::Timeout => BridgeError::VerificationTimedOut,
        CancelCode::Accepted => BridgeError::VerificationTaken,
        // The device that shows a code got the secret of another one.
        CancelCode::KeyMismatch => BridgeError::InvalidQrCode,
        _ => BridgeError::VerificationCancelled(info.reason().to_owned()),
    }
}

/// Why the code this device shows is of no use.
fn scanned_instead() -> BridgeError {
    BridgeError::VerificationCancelled("this device scanned the other code instead".to_owned())
}

/// Whether the other device scanned the code this one shows.
fn was_scanned(shown: &QrVerificationState) -> bool {
    matches!(
        shown,
        QrVerificationState::Scanned
            | QrVerificationState::Confirmed
            | QrVerificationState::Done { .. }
    )
}

/// Waits until a verification is done, or fails when it was cancelled.
async fn ended(request: &VerificationRequest) -> Result<()> {
    let mut changes = request.changes();
    loop {
        if let Some(info) = request.cancel_info() {
            return Err(cancelled(&info));
        }
        if request.is_done() {
            return Ok(());
        }
        let _ = tokio::time::timeout(LOOK_AGAIN, changes.next()).await;
    }
}

/// Another device of the account asks this one to verify it.
#[derive(Clone)]
pub struct IncomingVerification {
    pub device_id: String,
    /// What the other device can do, such as `m.qr_code.scan.v1`.
    pub methods: Vec<String>,
    client: Client,
    request: VerificationRequest,
    codes: Arc<Codes>,
}

impl IncomingVerification {
    /// Who accepts it a second time, as another part of the app that was told, takes part in the same verification.
    ///
    /// Fails with `IdentityIncomplete` while this device lacks a private key of the identity: it could not sign the
    /// other one. It asks the devices of the account for the key by itself.
    pub async fn accept(&self) -> Result<VerificationFlow> {
        if !holds_identity(&self.client).await {
            return Err(BridgeError::IdentityIncomplete);
        }
        let _one_at_a_time = self.codes.made.lock().await;
        if let Err(error) = self.request.accept_with_methods(methods()).await {
            // The SDK would not tell the other device again, so nobody could go on.
            let _ = self.request.cancel().await;
            return Err(sdk(error));
        }
        if let Some(info) = self.request.cancel_info() {
            return Err(cancelled(&info));
        }
        Ok(VerificationFlow {
            client: self.client.clone(),
            request: self.request.clone(),
            codes: self.codes.clone(),
        })
    }

    pub async fn decline(&self) -> Result<()> {
        self.request.cancel().await.map_err(sdk)
    }

    /// Waits until the verification is done, or fails when it was cancelled: `VerificationTaken` when another device
    /// of the account accepted it.
    pub async fn ended(&self) -> Result<()> {
        ended(&self.request).await
    }

    fn is_open(&self) -> bool {
        matches!(
            self.request.state(),
            VerificationRequestState::Requested { .. }
        )
    }
}

/// The requests of other devices, with the last one for who starts listening after it came.
///
/// A request holds the client of the SDK, so nothing that client holds may own this.
pub(crate) struct Incoming {
    sender: broadcast::Sender<IncomingVerification>,
    last: Mutex<Option<IncomingVerification>>,
}

impl Incoming {
    pub(crate) fn new() -> Self {
        Self {
            sender: broadcast::channel(16).0,
            last: Mutex::default(),
        }
    }

    fn tell(&self, request: IncomingVerification) {
        let mut last = self.last.lock().expect("last request lock");
        *last = Some(request.clone());
        // Nobody listening is fine: the app may have no screen for it open.
        let _ = self.sender.send(request);
    }

    /// The last request when nobody answered it yet, and those to come.
    pub(crate) fn listen(
        &self,
    ) -> (
        Option<IncomingVerification>,
        broadcast::Receiver<IncomingVerification>,
    ) {
        let mut last = self.last.lock().expect("last request lock");
        *last = last.take().filter(IncomingVerification::is_open);
        (last.clone(), self.sender.subscribe())
    }
}

pub(crate) fn listen(client: &Client, incoming: Weak<Incoming>) {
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
                if let (Some(request), Some(incoming)) = (request, incoming.upgrade()) {
                    incoming.tell(IncomingVerification {
                        device_id: event.content.from_device.to_string(),
                        methods: names(&event.content.methods),
                        client,
                        request,
                        codes: Arc::default(),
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
        Ok(VerificationFlow {
            client: self.sdk().clone(),
            request,
            codes: Arc::default(),
        })
    }
}

/// The codes of one verification, whoever in this process takes part in it. The SDK knows only the last one it made of
/// either kind: it ends a verification with a second shown code, and forgets a scan when there is another.
#[derive(Default)]
struct Codes {
    /// Also held while the SDK changes the verification, so two callers never do that at once.
    made: tokio::sync::Mutex<MadeCodes>,
    /// Whether this device scanned the code of the other one, which voids the code it shows itself.
    has_scanned: AtomicBool,
    /// Whether the other device told that it scanned the code of this one, while this one scanned too.
    was_scanned: AtomicBool,
}

#[derive(Default)]
struct MadeCodes {
    shown: Option<QrVerification>,
    /// With the bytes that were scanned.
    scanned: Option<(Vec<u8>, QrVerification)>,
    /// Follows whether the other device scanned as well.
    both: Option<EventHandlerDropGuard>,
}

pub struct VerificationFlow {
    client: Client,
    request: VerificationRequest,
    codes: Arc<Codes>,
}

impl VerificationFlow {
    /// Waits until both devices take part, and returns what the other one can do.
    pub async fn ready(&self) -> Result<Vec<String>> {
        let mut changes = self.request.changes();
        loop {
            if let Some(info) = self.request.cancel_info() {
                return Err(cancelled(&info));
            }
            // The other device may be further than that already, as when it scanned the code at once.
            if !matches!(
                self.request.state(),
                VerificationRequestState::Created { .. }
                    | VerificationRequestState::Requested { .. }
            ) {
                let methods = self.request.their_supported_methods().unwrap_or_default();
                return Ok(names(&methods));
            }
            let _ = tokio::time::timeout(LOOK_AGAIN, changes.next()).await;
        }
    }

    /// The device that takes part, once `ready` returned.
    pub fn device_id(&self) -> Option<String> {
        match self.request.state() {
            VerificationRequestState::Requested {
                other_device_data, ..
            }
            | VerificationRequestState::Ready {
                other_device_data, ..
            } => Some(other_device_data.device_id().to_string()),
            VerificationRequestState::Transitioned { verification } => verification
                .qr()
                .map(|qr| qr.other_device().device_id().to_string()),
            _ => None,
        }
    }

    /// The bytes of the QR code this device shows: one for the whole verification, as the SDK ends one that makes a
    /// second code. For a new code, ask for a new verification. Fails
    /// once this device scanned the other code instead.
    pub async fn show_qr(&self) -> Result<(Vec<u8>, QrFlow)> {
        let mut made = self.codes.made.lock().await;
        if made.scanned.is_some() {
            return Err(scanned_instead());
        }
        let qr = match made.shown.clone() {
            Some(qr) => qr,
            None => {
                let shown = self.request.generate_qr_code().await.map_err(sdk)?;
                let qr = shown.ok_or(BridgeError::UnsupportedVerification)?;
                made.shown = Some(qr.clone());
                qr
            }
        };
        Ok((qr.to_bytes().map_err(sdk)?, self.code(qr, true)))
    }

    /// Takes the bytes of the QR code the other device shows, and tells it the code was scanned. Scanning the same code
    /// again, as a camera does, gives the same scan. `InvalidQrCode` changes nothing, so another code can be scanned;
    /// it is also the answer once the other device scanned the code of this one.
    pub async fn scan_qr(&self, bytes: &[u8]) -> Result<QrFlow> {
        let data = QrVerificationData::from_bytes(bytes).map_err(|_| BridgeError::InvalidQrCode)?;
        let mut made = self.codes.made.lock().await;
        if let Some((scanned, qr)) = &made.scanned {
            if scanned != bytes {
                return Err(BridgeError::InvalidQrCode);
            }
            return Ok(self.code(qr.clone(), false));
        }
        // The other device was faster, and the user confirms its scan: a late one would take the place of that.
        if made
            .shown
            .as_ref()
            .is_some_and(|qr| was_scanned(&qr.state()))
        {
            return Err(BridgeError::InvalidQrCode);
        }
        let both = made.shown.is_some().then(|| self.end_when_both_scan());
        let qr = self
            .request
            .scan_qr_code(data)
            .await
            .map_err(|error| match error {
                Error::QrCodeScanError(_) => BridgeError::InvalidQrCode,
                error => sdk(error),
            })?
            .ok_or(BridgeError::UnsupportedVerification)?;
        made.scanned = Some((bytes.to_owned(), qr.clone()));
        made.both = both;
        self.codes.has_scanned.store(true, Ordering::SeqCst);
        if self.codes.was_scanned.load(Ordering::SeqCst) {
            let _ = self.request.cancel().await;
        }
        Ok(self.code(qr, false))
    }

    /// Two devices that scan each other at the same moment both wait for the other to confirm, and the SDK ignores that
    /// each was told of a scan. Neither trusts the other yet, so the verification ends and can be asked for again.
    fn end_when_both_scan(&self) -> EventHandlerDropGuard {
        let flow_id = self.request.flow_id().to_owned();
        // The guard is part of the codes.
        let codes = Arc::downgrade(&self.codes);
        let handler = self.client.add_event_handler(
            move |event: ToDeviceKeyVerificationStartEvent, client: Client| async move {
                let Some(codes) = codes.upgrade() else { return };
                if event.content.transaction_id != flow_id {
                    return;
                }
                codes.was_scanned.store(true, Ordering::SeqCst);
                if !codes.has_scanned.load(Ordering::SeqCst) {
                    return;
                }
                let request = client
                    .encryption()
                    .get_verification_request(&event.sender, &flow_id)
                    .await;
                if let Some(request) = request {
                    let _ = request.cancel().await;
                }
            },
        );
        self.client.event_handler_drop_guard(handler)
    }

    fn code(&self, qr: QrVerification, is_shown: bool) -> QrFlow {
        QrFlow {
            qr,
            request: self.request.clone(),
            is_shown,
            codes: self.codes.clone(),
        }
    }

    pub async fn cancel(&self) -> Result<()> {
        self.request.cancel().await.map_err(sdk)
    }

    /// Waits until the verification is done, or fails when either device cancelled it.
    pub async fn ended(&self) -> Result<()> {
        ended(&self.request).await
    }
}

pub struct QrFlow {
    qr: QrVerification,
    request: VerificationRequest,
    is_shown: bool,
    codes: Arc<Codes>,
}

impl QrFlow {
    /// Waits until the other device has scanned the code of this one; the user then confirms it. Returns as well when
    /// that was confirmed already, as by another part of the app.
    pub async fn scanned(&self) -> Result<()> {
        self.wait(was_scanned).await
    }

    /// Ends the verification when the other device cannot be told, as it cannot be told twice.
    pub async fn confirm(&self) -> Result<()> {
        if let Err(error) = self.qr.confirm().await {
            let _ = self.request.cancel().await;
            return Err(sdk(error));
        }
        Ok(())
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
                return Err(cancelled(&info));
            }
            // The SDK does not tell a code whose place another one took.
            if let Some(info) = self.request.cancel_info() {
                return Err(cancelled(&info));
            }
            if self.is_shown && self.codes.has_scanned.load(Ordering::SeqCst) {
                return Err(scanned_instead());
            }
            let _ = tokio::time::timeout(LOOK_AGAIN, changes.next()).await;
        }
    }
}
