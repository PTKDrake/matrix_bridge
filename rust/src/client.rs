use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use futures_util::{Stream, StreamExt};
use matrix_sdk::{
    AuthSession, Client, SessionMeta, SessionTokens,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    deserialized_responses::{
        DeviceLinkProblem, TimelineEvent, TimelineEventKind, VerificationLevel, VerificationState,
    },
    encryption::{
        BackupDownloadStrategy, CrossSigningResetAuthType, CrossSigningResetHandle,
        EncryptionSettings, recovery::RecoveryError, secret_storage::SecretStorageError,
        verification::VerificationRequest,
    },
    media::MediaRetentionPolicy,
    ruma::{
        EventId, OwnedRoomId, RoomId, UserId,
        api::client::{
            backup::get_latest_backup_info,
            filter::{FilterDefinition, RoomEventFilter, RoomFilter},
            keys::get_keys,
            uiaa::AuthData,
        },
        api::error::ErrorKind,
        events::{
            GlobalAccountDataEventType, room::message::RoomMessageEventContent,
            secret::request::SecretName,
            secret_storage::default_key::SecretStorageDefaultKeyEventContent,
        },
        serde::Raw,
        uint,
    },
};
use matrix_sdk_base::crypto::{
    CollectStrategy, DecryptionSettings, TrustRequirement, secret_storage::DecodeError,
    store::CryptoStore, types::RoomKeyBackupInfo,
};
use matrix_sdk_sqlite::SqliteCryptoStore;
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::{JoinHandle, JoinSet},
};

use crate::{
    devices::keep_asking_for_secrets,
    error::{BridgeError, Result, sdk},
    groups::keep_forgetting,
    history::Inbox,
    identities::changed_identities,
    keys::open_stores,
    sending::{SendingGate, keep_sending},
    verification::{Incoming, IncomingVerification, listen},
};

/// In the store: whether this device finished the identity it last made, replaced or recovered.
const IDENTITY_FINISHED: &[u8] = b"matrix_bridge.identity_finished";
/// How long `notification` waits for the key of a message.
const NOTIFICATION_WAIT: Duration = Duration::from_secs(10);

/// Where the homeserver is, and where this device keeps its data.
pub struct ClientConfig {
    pub homeserver_url: String,
    pub store_path: PathBuf,
    /// Encrypts everything in `store_path`. The app keeps it in the Keychain or Keystore.
    pub store_key: String,
}

/// A logged-in Matrix device. The app stores it in secure storage.
#[derive(Clone)]
pub struct Session {
    pub user_id: String,
    pub device_id: String,
    pub access_token: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceTrust {
    /// The account has no chat identity: this device may create it.
    NoIdentity,
    /// The account has an identity that has not signed this device.
    Unverified,
    Verified,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    /// The event in clear.
    Content(serde_json::Value),
    /// This device has no key for it, for now.
    Undecryptable,
    /// A device its owner did not sign sent it.
    UntrustedDevice,
}

/// Whether the device keeps up with the homeserver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncState {
    /// Not syncing, or no answer yet.
    Waiting,
    /// The last sync was answered.
    Online,
    /// The last sync failed; it is tried again.
    Offline,
    /// The homeserver does not know this device any more: it was signed out. Nothing syncs again.
    SignedOut,
}

/// The syncs of a client, counted from 1.
#[derive(Default)]
pub(crate) struct Syncs {
    pub(crate) begun: u64,
    /// The last one that was answered, and is in the store.
    pub(crate) done: u64,
}

pub struct BridgeClient {
    pub(crate) client: Client,
    incoming: Arc<Incoming>,
    /// The verification this device last asked for.
    pub(crate) asked: tokio::sync::Mutex<Option<VerificationRequest>>,
    pub(crate) inbox: Inbox,
    /// Holds the stores, and the brief files `import_room_keys` needs.
    pub(crate) store_path: PathBuf,
    store_key: String,
    sync: std::sync::Mutex<Option<JoinHandle<()>>>,
    sync_state: watch::Sender<SyncState>,
    pub(crate) syncs: watch::Sender<Syncs>,
    /// Held while the homeserver is asked to let someone in or out, and while keys go to someone because they are in.
    pub(crate) changing_members: Arc<tokio::sync::Mutex<()>>,
    /// Held while a room is forgotten.
    pub(crate) forgetting: Arc<tokio::sync::Mutex<()>>,
    pub(crate) rooms: std::sync::Mutex<Option<JoinHandle<()>>>,
    pub(crate) timelines: std::sync::Mutex<HashMap<OwnedRoomId, JoinHandle<()>>>,
    /// Held while a message is queued, and while the queues are opened or closed.
    pub(crate) sending_gate: Arc<tokio::sync::Mutex<SendingGate>>,
    /// Held by what is sent past the queue of a room.
    pub(crate) sending_alone: std::sync::Mutex<HashMap<OwnedRoomId, Arc<tokio::sync::Mutex<()>>>>,
    /// Held while the identity or its recovery key is replaced.
    changing_identity: tokio::sync::Mutex<()>,
    sending: std::sync::Mutex<Option<JoinHandle<()>>>,
    secrets: std::sync::Mutex<Option<JoinHandle<()>>>,
    /// What follows the SDK for a listener. Dropping it ends them: each holds the client of the SDK.
    pub(crate) watching: std::sync::Mutex<JoinSet<()>>,
}

impl BridgeClient {
    /// Opens the store. Room keys go only to devices their owner signed, so a device nobody verified cannot read.
    ///
    /// The SDK decrypts whatever it has keys for, and `message` refuses what an unsigned device sent. Asking the
    /// SDK for signed senders would also drop, for good, the history a person not met before shares with an
    /// invitation: it arrives before their devices are known.
    pub async fn open(config: ClientConfig) -> Result<Self> {
        let stores = open_stores(&config.store_path, &config.store_key).await?;
        let client = Client::builder()
            .homeserver_url(config.homeserver_url)
            .store_config(stores)
            .with_room_key_recipient_strategy(CollectStrategy::IdentityBasedStrategy)
            .with_decryption_settings(DecryptionSettings {
                sender_device_trust_requirement: TrustRequirement::Untrusted,
            })
            .with_enable_share_history_on_invite(true)
            // Counting what is unread needs the last message that was read, which may be older than what a sync brings.
            .with_enable_automatic_back_pagination(true)
            .with_encryption_settings(EncryptionSettings {
                // An identity is created only by `create_identity`, never as a side effect of logging in.
                auto_enable_cross_signing: false,
                auto_enable_backups: false,
                backup_download_strategy: BackupDownloadStrategy::AfterDecryptionFailure,
            })
            .build()
            .await
            .map_err(sdk)?;
        // The SDK keeps every file for ever by default. What still has to be sent is kept whatever its size and age.
        client
            .media()
            .set_media_retention_policy(MediaRetentionPolicy::default())
            .await
            .map_err(sdk)?;
        // The queue of a room sends only once `keep_sending` or `send` found nothing against it.
        client.send_queue().set_enabled(false).await;
        let incoming = Arc::new(Incoming::new());
        listen(&client, Arc::downgrade(&incoming));
        let inbox = Inbox::listen(&client);

        Ok(Self {
            client,
            incoming,
            asked: tokio::sync::Mutex::default(),
            inbox,
            store_path: config.store_path,
            store_key: config.store_key,
            sync: std::sync::Mutex::new(None),
            sync_state: watch::Sender::new(SyncState::Waiting),
            syncs: watch::Sender::default(),
            changing_members: Arc::default(),
            forgetting: Arc::default(),
            rooms: std::sync::Mutex::new(None),
            timelines: std::sync::Mutex::default(),
            sending_gate: Arc::default(),
            sending_alone: std::sync::Mutex::default(),
            changing_identity: tokio::sync::Mutex::default(),
            sending: std::sync::Mutex::new(None),
            secrets: std::sync::Mutex::new(None),
            watching: std::sync::Mutex::default(),
        })
    }

    /// Continues the session of a device that is already logged in, new to this store or not.
    ///
    /// Restoring the device this client already runs, as a second isolate of the app does, changes nothing.
    pub async fn restore(&self, session: Session) -> Result<()> {
        if let Some(meta) = self.client.session_meta() {
            if meta.user_id == session.user_id.as_str()
                && meta.device_id == session.device_id.as_str()
            {
                return Ok(());
            }
            return Err(BridgeError::OtherSession);
        }
        let session = MatrixSession {
            meta: SessionMeta {
                user_id: UserId::parse(session.user_id).map_err(sdk)?,
                device_id: session.device_id.into(),
            },
            tokens: SessionTokens {
                access_token: session.access_token,
                refresh_token: None,
            },
        };
        self.client
            .restore_session(AuthSession::Matrix(session))
            .await
            .map_err(sdk)?;
        *self.sending.lock().expect("sending lock") = Some(tokio::spawn(keep_sending(
            self.client.clone(),
            self.sending_gate.clone(),
            self.sync_state(),
        )));
        *self.secrets.lock().expect("secrets lock") = Some(tokio::spawn(keep_asking_for_secrets(
            self.client.clone(),
            self.store_path.clone(),
            self.store_key.clone(),
            self.sync_state(),
        )));
        self.run(keep_forgetting(
            self.client.clone(),
            self.forgetting.clone(),
            self.sync_state(),
        ));
        Ok(())
    }

    /// Runs something until it ends or this client is dropped.
    pub(crate) fn run(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut watching = self.watching.lock().expect("watching lock");
        while watching.try_join_next().is_some() {}
        watching.spawn(task);
    }

    /// Syncs until `stop_sync`. Errors, such as no network, are retried with a growing delay.
    pub fn start_sync(&self) {
        if self.is_syncing() {
            return;
        }
        let mut running = self.sync.lock().expect("sync lock");
        let client = self.client.clone();
        let state = self.sync_state.clone();
        let syncs = self.syncs.clone();
        *running = Some(tokio::spawn(async move {
            let mut delay = Duration::from_millis(500);
            let settings = SyncSettings::default().filter(sync_filter().into());
            loop {
                // The homeserver answers the first sync, and the first after an error, at once: that tells that the
                // device is online, and that it has caught up.
                let wait = match *state.borrow() {
                    SyncState::Online => Duration::from_secs(25),
                    _ => Duration::ZERO,
                };
                syncs.send_modify(|syncs| syncs.begun += 1);
                match client.sync_once(settings.clone().timeout(wait)).await {
                    Ok(_) => {
                        syncs.send_modify(|syncs| syncs.done = syncs.begun);
                        become_state(&state, SyncState::Online);
                        delay = Duration::from_millis(500);
                    }
                    Err(error)
                        if matches!(
                            error.client_api_error_kind(),
                            Some(ErrorKind::UnknownToken { .. })
                        ) =>
                    {
                        state.send_replace(SyncState::SignedOut);
                        return;
                    }
                    Err(_) => {
                        become_state(&state, SyncState::Offline);
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(30));
                    }
                }
            }
        }));
    }

    /// Returns whether it was syncing, once nothing of the last sync is running any more.
    pub async fn stop_sync(&self) -> bool {
        let task = self.sync.lock().expect("sync lock").take();
        let Some(task) = task else { return false };
        let was_syncing = !task.is_finished();
        task.abort();
        let _ = task.await;
        // A device that was signed out stays so, and its sync has just ended if it was still there.
        let is_signed_out = !self.sync_state.send_if_modified(|state| {
            let changes = *state != SyncState::SignedOut;
            if changes {
                *state = SyncState::Waiting;
            }
            changes
        });
        was_syncing && !is_signed_out
    }

    pub fn sync_state(&self) -> watch::Receiver<SyncState> {
        self.sync_state.subscribe()
    }

    /// Runs `change`, which replaces the identity, with no sync beside it. A sync that asked for the keys of the
    /// account before the change and hears back after it would make the SDK drop the new private keys.
    ///
    /// One after the other: each goes by what it finds first.
    async fn without_sync<T>(&self, change: impl Future<Output = Result<T>>) -> Result<T> {
        let _changing = self.changing_identity.lock().await;
        let syncing = self.stop_sync().await;
        // Boxed, as the futures of the SDK in it are large for the stack of a thread.
        let result = Box::pin(change).await;
        if syncing {
            self.start_sync();
        }
        result
    }

    /// Asks the homeserver, so a device never creates a second identity because its own data is old.
    ///
    /// An identity this device began and did not finish, because the network failed or the app was closed, counts as
    /// none: `create_identity` finishes it.
    pub async fn trust(&self) -> Result<DeviceTrust> {
        let encryption = self.client.encryption();
        encryption.wait_for_e2ee_initialization_tasks().await;
        let user_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        if encryption
            .request_user_identity(user_id)
            .await
            .map_err(sdk)?
            .is_none()
        {
            return Ok(DeviceTrust::NoIdentity);
        }
        if self.is_identity_unfinished().await? {
            return Ok(DeviceTrust::NoIdentity);
        }
        let device = encryption.get_own_device().await.map_err(sdk)?;
        Ok(match device {
            Some(device) if device.is_cross_signed_by_owner() => DeviceTrust::Verified,
            _ => DeviceTrust::Unverified,
        })
    }

    /// Whether this device holds the private keys of the identity while it noted that it did not finish it, or while the
    /// account has no secret storage. The default key of secret storage is the last thing `create_identity` writes, and
    /// only the device that creates an identity has its keys before that.
    async fn is_identity_unfinished(&self) -> Result<bool> {
        if !self.holds_identity().await {
            // Whatever this device began, another identity took its place.
            self.forget_identity_finished().await?;
            return Ok(false);
        }
        // After a reset, the secret storage of the identity before is still there for a moment.
        let note = self
            .client
            .state_store()
            .get_custom_value(IDENTITY_FINISHED)
            .await
            .map_err(sdk)?;
        let is_replacing = note.as_deref().is_some_and(|note| note != [1]);
        if is_replacing && !self.is_identity_of(note.as_deref()).await? {
            return Ok(true);
        }
        let secret_storage = self.client.encryption().secret_storage();
        if !secret_storage.is_enabled().await.map_err(sdk)? {
            return Ok(true);
        }
        // The note of a reset is only for that to remove: it may be waiting for the homeserver.
        if !is_replacing {
            self.note_identity_finished(true).await?;
        }
        Ok(false)
    }

    /// Whether the note of `replace_identity` is of the identity the account still has.
    async fn is_identity_of(&self, note: Option<&[u8]>) -> Result<bool> {
        let known = self.known_identity().await?;
        Ok(known.is_some_and(|known| {
            note.and_then(|note| note.strip_prefix(&[0])) == Some(known.as_bytes())
        }))
    }

    /// To be called with `false` before the identity is made.
    async fn note_identity_finished(&self, is_finished: bool) -> Result<()> {
        let store = self.client.state_store();
        store
            .set_custom_value_no_read(IDENTITY_FINISHED, vec![is_finished.into()])
            .await
            .map_err(sdk)
    }

    /// The public key of the identity of the account, as the store knows it.
    async fn known_identity(&self) -> Result<Option<String>> {
        let user_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        let identity = self.client.encryption().get_user_identity(user_id).await;
        Ok(identity.map_err(sdk)?.and_then(|identity| {
            let key = identity.master_key().get_first_key()?;
            Some(key.to_base64())
        }))
    }

    async fn forget_identity_finished(&self) -> Result<()> {
        let store = self.client.state_store();
        store
            .remove_custom_value(IDENTITY_FINISHED)
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// As `require_verified`, by what the store knows, so it never waits for the network.
    ///
    /// Without a note of its own, as after another device verified this one, the default key of secret storage tells
    /// that the identity is finished: it is written last, and every sync brings it.
    pub(crate) async fn require_known_verified(&self) -> Result<()> {
        let device = self.client.encryption().get_own_device().await;
        if !device
            .map_err(sdk)?
            .is_some_and(|device| device.is_cross_signed_by_owner())
        {
            return Err(BridgeError::NotVerified);
        }
        let store = self.client.state_store();
        let finished = store
            .get_custom_value(IDENTITY_FINISHED)
            .await
            .map_err(sdk)?;
        let is_finished = match finished {
            Some(finished) => {
                finished == [1] || self.is_identity_of(Some(finished.as_slice())).await?
            }
            None => self
                .client
                .account()
                .account_data::<SecretStorageDefaultKeyEventContent>()
                .await
                .map_err(sdk)?
                .is_some_and(|key| key.deserialize().is_ok()),
        };
        if !is_finished && self.holds_identity().await {
            return Err(BridgeError::NotVerified);
        }
        Ok(())
    }

    /// Whether this device has all private keys of the identity.
    async fn holds_identity(&self) -> bool {
        holds_identity(&self.client).await
    }

    /// Creates the chat identity, secret storage and key backup of an account that has none, and returns the
    /// recovery key. After an error it can be called again, and goes on where it stopped.
    ///
    /// When several devices try at once, one creates the identity and the others get `IdentityExists`.
    pub async fn create_identity(&self) -> Result<String> {
        self.without_sync(async {
            if self.trust().await? != DeviceTrust::NoIdentity {
                return Err(BridgeError::IdentityExists);
            }
            self.publish_identity().await?;
            // Nobody has the key of a backup this device does not use: the secret storage to keep it never came. With
            // a secret storage, an identity was replaced, and its backup goes with it.
            let encryption = self.client.encryption();
            if !encryption.backups().are_enabled().await
                || encryption
                    .secret_storage()
                    .is_enabled()
                    .await
                    .map_err(sdk)?
            {
                self.drop_recovery().await?;
            }
            self.enable_recovery().await
        })
        .await
    }

    /// Uploads the public keys of the identity, new or left by an earlier attempt, and signs this device with it.
    async fn publish_identity(&self) -> Result<()> {
        let encryption = self.client.encryption();
        let user_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        let mut query = get_keys::v3::Request::new();
        query.device_keys.insert(user_id.to_owned(), Vec::new());
        let answer = self.client.send(query).await.map_err(sdk)?;
        if !answer.master_keys.contains_key(user_id) {
            self.note_identity_finished(false).await?;
            let result = encryption.bootstrap_cross_signing(None).await;
            // Another device may have been first, and the homeserver can still have taken both identities; asking again
            // makes the SDK drop the keys of the one that lost. Without an answer nobody knows which one that is.
            let trust = self.trust().await;
            if matches!(trust, Ok(DeviceTrust::Unverified)) {
                return Err(BridgeError::IdentityExists);
            }
            result.map_err(sdk)?;
            trust?;
            if !self.holds_identity().await {
                return Err(BridgeError::IdentityExists);
            }
            return Ok(());
        }
        // It may be the identity of a device that came first since `trust` was asked. The homeserver can show its keys
        // one by one, so `trust` may not see it yet: only the device that made an identity holds its private keys.
        if !self.holds_identity().await || self.trust().await? != DeviceTrust::NoIdentity {
            return Err(BridgeError::IdentityExists);
        }
        match encryption.get_own_device().await.map_err(sdk)? {
            Some(device) if !device.is_cross_signed_by_owner() => {
                device.verify().await.map_err(sdk)
            }
            _ => Ok(()),
        }
    }

    /// Deletes the key backup and gives up the secret storage. The room keys this device has go into the next backup.
    async fn drop_recovery(&self) -> Result<()> {
        let backups = self.client.encryption().backups();
        if backups.fetch_exists_on_server().await.map_err(sdk)? {
            backups.disable_and_delete().await.map_err(sdk)?;
        }
        // Account data cannot be deleted; without a key it stands for none.
        let none = Raw::new(&serde_json::json!({}))
            .map_err(sdk)?
            .cast_unchecked();
        self.client
            .account()
            .set_account_data_raw(GlobalAccountDataEventType::SecretStorageDefaultKey, none)
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// Makes a recovery key and checks that it opens the identity: a key that does not would lose the history
    /// of whoever keeps it.
    async fn enable_recovery(&self) -> Result<String> {
        if !self.holds_identity().await {
            return Err(BridgeError::IdentityIncomplete);
        }
        let encryption = self.client.encryption();
        let key = encryption
            .recovery()
            .enable()
            .wait_for_backups_to_upload()
            .await
            .map_err(sdk)?;
        let store = encryption
            .secret_storage()
            .open_secret_store(&key)
            .await
            .map_err(sdk)?;
        for name in [
            SecretName::CrossSigningMasterKey,
            SecretName::CrossSigningSelfSigningKey,
            SecretName::CrossSigningUserSigningKey,
            SecretName::RecoveryKey,
        ] {
            if store.get_secret(name).await.map_err(sdk)?.is_none() {
                return Err(BridgeError::IdentityIncomplete);
            }
        }
        self.note_identity_finished(true).await?;
        Ok(key)
    }

    /// Verifies this device with the recovery key and gives it the keys of the history. White space in the key does not
    /// matter. `MalformedRecoveryKey` and `WrongRecoveryKey` change nothing.
    pub async fn recover(&self, recovery_key: &str) -> Result<()> {
        // The identity must be known before its private keys can be imported.
        if self.trust().await? == DeviceTrust::NoIdentity {
            return Err(BridgeError::NoIdentity);
        }
        self.client
            .encryption()
            .recovery()
            .recover(recovery_key)
            .await
            .map_err(recovery_error)?;
        // The key may be right while the homeserver has nothing, or nothing of this identity, for it to open.
        if self.trust().await? != DeviceTrust::Verified {
            return Err(BridgeError::IdentityIncomplete);
        }
        self.note_identity_finished(true).await
    }

    /// Replaces the recovery key; the old one stops working. It is `IdentityIncomplete` while this device waits for the
    /// private keys of the identity or of the key backup, or has that of a backup another device replaced: a recovery key
    /// made without them would not bring the history back. An account without a backup gets one, with the keys this
    /// device has.
    pub async fn new_recovery_key(&self) -> Result<String> {
        let _changing = self.changing_identity.lock().await;
        self.require_verified().await?;
        if !self.holds_identity().await {
            return Err(BridgeError::IdentityIncomplete);
        }
        let recovery = self.client.encryption().recovery();
        if let Some(backup) = self.current_backup().await? {
            // The SDK learns only at its next upload that another device replaced the backup.
            let store = self.crypto_store().await?;
            let held = store.load_backup_keys().await.map_err(sdk)?;
            if !held
                .decryption_key
                .is_some_and(|key| key.backup_key_matches(&backup))
            {
                return Err(BridgeError::IdentityIncomplete);
            }
        } else {
            let backups = self.client.encryption().backups();
            // Forgets which room keys the backup that is gone had.
            match backups.disable().await {
                Ok(()) | Err(matrix_sdk::Error::BackupNotEnabled) => {}
                Err(error) => return Err(sdk(error)),
            }
            recovery.enable_backup().await.map_err(sdk)?;
            backups.wait_for_steady_state().await.map_err(sdk)?;
        }
        recovery.reset_key().await.map_err(sdk)
    }

    /// The key backup the homeserver has for the account.
    pub(crate) async fn current_backup(&self) -> Result<Option<RoomKeyBackupInfo>> {
        let request = get_latest_backup_info::v3::Request::new();
        match self.client.send(request).await {
            Ok(backup) => {
                let info = backup.algorithm.deserialize_as_unchecked();
                info.map(Some).map_err(sdk)
            }
            Err(error) if error.client_api_error_kind() == Some(&ErrorKind::NotFound) => Ok(None),
            Err(error) => Err(sdk(error)),
        }
    }

    /// Starts replacing the identity of the account, for a user who lost every way to open it: whatever of the history
    /// this device cannot read is lost. The homeserver wants the user to authenticate: answer
    /// `IdentityReset::auth_session` with `finish_reset`. Until then nothing has changed, unless it asks for nothing: then
    /// the identity is replaced already, and `finish_reset` or, after the app was closed, `create_identity` goes on.
    pub async fn reset_identity(&self) -> Result<IdentityReset> {
        self.without_sync(async {
            let trust = self.trust().await?;
            let mut handle = None;
            self.replace_identity(async {
                let encryption = self.client.encryption();
                handle = encryption.reset_cross_signing().await.map_err(sdk)?;
                // Without a challenge the homeserver took the new identity already.
                Ok(handle.is_none())
            })
            .await?;
            // A replaced one is not finished.
            let trust = handle.as_ref().map_or(DeviceTrust::NoIdentity, |_| trust);
            Ok(IdentityReset {
                handle,
                of: self.incoming.clone(),
                since: (trust, self.known_identity().await?),
            })
        })
        .await
    }

    /// Answers the challenge with `auth` (its `type`, `session` and the fields of that type), then replaces the backup
    /// and makes a new recovery key.
    ///
    /// It is `IdentityExists`, and changes nothing, when the identity was replaced or finished, or this device verified,
    /// since the reset began.
    ///
    /// When the homeserver refuses, everything is as before. After an error later on, `trust` is `NoIdentity` and
    /// `create_identity` goes on. When only the answer of the homeserver is lost, nobody has the new identity: `trust` is
    /// `Unverified`, and it takes another reset.
    pub async fn finish_reset(
        &self,
        reset: IdentityReset,
        auth: serde_json::Value,
    ) -> Result<String> {
        if !Arc::ptr_eq(&self.incoming, &reset.of) {
            return Err(BridgeError::OtherSession);
        }
        self.without_sync(async {
            let trust = self.trust().await?;
            if reset.since != (trust, self.known_identity().await?) {
                return Err(BridgeError::IdentityExists);
            }
            if let Some(handle) = &reset.handle {
                let auth: AuthData = serde_json::from_value(auth).map_err(sdk)?;
                self.replace_identity(async {
                    handle.auth(auth).await.map_err(sdk)?;
                    Ok(true)
                })
                .await?;
                // Another device may have replaced the new one at once: its recovery key has to go on working.
                if self.trust().await? != DeviceTrust::NoIdentity {
                    return Err(BridgeError::IdentityExists);
                }
            }
            self.drop_recovery().await?;
            self.enable_recovery().await
        })
        .await
    }

    /// Runs `replace`, which tells whether it replaced the identity, with a note that it is not finished. The note comes
    /// first and has the identity of before: the app may be closed at any moment, and only another identity afterwards
    /// tells that the homeserver took it.
    async fn replace_identity(&self, replace: impl Future<Output = Result<bool>>) -> Result<()> {
        let store = self.client.state_store();
        let note = store.get_custom_value(IDENTITY_FINISHED).await;
        let note = note.map_err(sdk)?;
        let before = self.known_identity().await?;
        // One that was not finished before stays so, whatever comes of this.
        if note.as_deref() != Some(&[0]) {
            let mut unfinished = vec![0];
            unfinished.extend(before.iter().flat_map(|key| key.bytes()));
            store
                .set_custom_value_no_read(IDENTITY_FINISHED, unfinished)
                .await
                .map_err(sdk)?;
        }
        let replaced = replace.await;
        // An error may come after the homeserver took the identity, which this device has then.
        if !matches!(replaced, Ok(true)) && self.known_identity().await? == before {
            match note {
                Some(note) => store
                    .set_custom_value_no_read(IDENTITY_FINISHED, note)
                    .await
                    .map_err(sdk)?,
                None => self.forget_identity_finished().await?,
            }
        }
        replaced.map(|_| ())
    }

    pub async fn require_verified(&self) -> Result<()> {
        match self.trust().await? {
            DeviceTrust::Verified => Ok(()),
            _ => Err(BridgeError::NotVerified),
        }
    }

    /// Sends a text message; never in clear, never from a device that is not verified, and never to someone who replaced
    /// their identity. Fails when the device is not online: only a sync tells who did.
    pub async fn send_text(&self, room_id: &RoomId, body: &str) -> Result<String> {
        self.knows_identities().await?;
        self.require_verified().await?;
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        if !room
            .latest_encryption_state()
            .await
            .map_err(sdk)?
            .is_encrypted()
        {
            return Err(BridgeError::RoomNotEncrypted);
        }
        let sent = self
            .send_alone(room_id, async {
                if !changed_identities(&room).await?.is_empty() {
                    return Err(BridgeError::IdentityChanged);
                }
                room.send(RoomMessageEventContent::text_plain(body))
                    .await
                    .map_err(sdk)
            })
            .await?;
        Ok(sent.response.event_id.to_string())
    }

    /// One message of a room as this device may show it.
    pub async fn message(&self, room_id: &RoomId, event_id: &EventId) -> Result<Message> {
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        let event = room.event(event_id, None).await.map_err(sdk)?;
        shown(&event)
    }

    /// A message a push announced. When this device has no key for it yet, it waits for the key: from the
    /// running sync, or else from syncs of its own, as when the app was not running.
    pub async fn notification(&self, room_id: &RoomId, event_id: &EventId) -> Result<Message> {
        let deadline = tokio::time::Instant::now() + NOTIFICATION_WAIT;
        loop {
            match self.message(room_id, event_id).await {
                Ok(Message::Undecryptable) | Err(BridgeError::UnknownRoom) => {}
                answer => return answer,
            }
            if tokio::time::Instant::now() >= deadline {
                return self.message(room_id, event_id).await;
            }
            if self.is_syncing() {
                tokio::time::sleep(Duration::from_millis(250)).await;
            } else {
                let settings = SyncSettings::default()
                    .filter(sync_filter().into())
                    .timeout(Duration::from_secs(2));
                self.client.sync_once(settings).await.map_err(sdk)?;
            }
        }
    }

    /// The store of the keys, beside the SDK, which does not give them out. For reading, except for `expect_history`.
    pub(crate) async fn crypto_store(&self) -> Result<SqliteCryptoStore> {
        let store = SqliteCryptoStore::open(&self.store_path, Some(&self.store_key));
        let store = store.await.map_err(sdk)?;
        // It opens no Olm session before it has this.
        store.load_account().await.map_err(sdk)?;
        Ok(store)
    }

    fn is_syncing(&self) -> bool {
        self.sync
            .lock()
            .expect("sync lock")
            .as_ref()
            .is_some_and(|task| !task.is_finished())
    }

    /// Invitations this device has received and not answered.
    pub fn invitations(&self) -> Vec<OwnedRoomId> {
        self.client
            .invited_rooms()
            .iter()
            .map(|room| room.room_id().to_owned())
            .collect()
    }

    /// Verification requests from other devices of the account: the last one when nobody answered it yet, and those to
    /// come.
    pub fn incoming_verifications(
        &self,
    ) -> (
        Option<IncomingVerification>,
        broadcast::Receiver<IncomingVerification>,
    ) {
        self.incoming.listen()
    }

    /// Passes `changes` on until this client or the receiver is dropped. A stream of the SDK holds its client, so with
    /// the stream itself a listener would keep the store open.
    pub(crate) fn watch<T: Send + 'static>(
        &self,
        changes: impl Stream<Item = T> + Send + 'static,
    ) -> mpsc::UnboundedReceiver<T> {
        let mut changes = changes.boxed();
        let (sender, receiver) = mpsc::unbounded_channel();
        self.run(async move {
            loop {
                let change = tokio::select! {
                    change = changes.next() => change,
                    () = sender.closed() => None,
                };
                let Some(change) = change else { return };
                if sender.send(change).is_err() {
                    return;
                }
            }
        });
        receiver
    }

    /// The client of the SDK, for what this library does not cover.
    pub fn sdk(&self) -> &Client {
        &self.client
    }
}

impl Drop for BridgeClient {
    fn drop(&mut self) {
        if let Some(task) = self.rooms.lock().expect("rooms lock").take() {
            task.abort();
        }
        for task in self.timelines.lock().expect("timelines lock").values() {
            task.abort();
        }
        for task in [&self.sync, &self.sending, &self.secrets] {
            if let Some(task) = task.lock().expect("task lock").take() {
                task.abort();
            }
        }
    }
}

/// Tells of a state only when it is another one, so who follows it knows that something was missed in between.
fn become_state(state: &watch::Sender<SyncState>, new: SyncState) {
    state.send_if_modified(|state| std::mem::replace(state, new) != new);
}

/// Whether this device has all private keys of the identity of its account.
pub(crate) async fn holds_identity(client: &Client) -> bool {
    client
        .encryption()
        .cross_signing_status()
        .await
        .is_some_and(|status| status.is_complete())
}

pub struct IdentityReset {
    handle: Option<CrossSigningResetHandle>,
    /// Of the client that began it: the only one that has the new private keys.
    of: Arc<Incoming>,
    /// What this device was and which identity the account had when it began.
    since: (DeviceTrust, Option<String>),
}

impl IdentityReset {
    /// The session of the homeserver's challenge; none when it asks for nothing.
    pub fn auth_session(&self) -> Result<Option<String>> {
        match self.handle.as_ref().map(CrossSigningResetHandle::auth_type) {
            None => Ok(None),
            Some(CrossSigningResetAuthType::Uiaa(info)) => Ok(Some(info.session().to_owned())),
            Some(_) => Err(BridgeError::UnsupportedAuth),
        }
    }
}

/// Every member of a room, as a list of rooms names them, and enough events to find its last message in most rooms.
fn sync_filter() -> FilterDefinition {
    let mut timeline = RoomEventFilter::default();
    timeline.limit = Some(uint!(20));
    let mut room = RoomFilter::default();
    room.timeline = timeline;
    let mut filter = FilterDefinition::default();
    filter.room = room;
    filter
}

/// An event as this device may show it.
pub(crate) fn shown(event: &TimelineEvent) -> Result<Message> {
    let TimelineEventKind::Decrypted(decrypted) = &event.kind else {
        return Ok(Message::Undecryptable);
    };
    let refused = matches!(
        decrypted.encryption_info.verification_state,
        VerificationState::Unverified(
            VerificationLevel::UnsignedDevice
                | VerificationLevel::MismatchedSender
                | VerificationLevel::VerificationViolation
                | VerificationLevel::None(DeviceLinkProblem::MissingDevice)
        )
    );
    if refused {
        return Ok(Message::UntrustedDevice);
    }
    Ok(Message::Content(
        event.raw().deserialize_as_unchecked().map_err(sdk)?,
    ))
}

fn recovery_error(error: RecoveryError) -> BridgeError {
    match error {
        RecoveryError::SecretStorage(SecretStorageError::SecretStorageKey(error)) => {
            decode_error(error)
        }
        error => sdk(error),
    }
}

/// Why a text is not the recovery key of the account.
pub(crate) fn decode_error(error: DecodeError) -> BridgeError {
    match error {
        DecodeError::Mac(_) => BridgeError::WrongRecoveryKey,
        DecodeError::Base58(_)
        | DecodeError::KeyLength(..)
        | DecodeError::Prefix(..)
        | DecodeError::Parity(..) => BridgeError::MalformedRecoveryKey,
        error => sdk(error),
    }
}
