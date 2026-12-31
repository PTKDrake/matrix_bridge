//! The store of the keys, which never lets a room key be replaced by one that opens less.

use std::{collections::HashMap, path::Path};

use matrix_sdk::{
    SqliteEventCacheStore, SqliteMediaStore, SqliteStateStore, SqliteStoreConfig, async_trait,
    config::StoreConfig,
    cross_process_lock::{CrossProcessLockConfig, CrossProcessLockGeneration},
    ruma::{
        DeviceId, OwnedDeviceId, RoomId, TransactionId, UserId, events::secret::request::SecretName,
    },
};
use matrix_sdk_base::crypto::{
    Account, DeviceData, GossipRequest, SecretInfo, Session, UserIdentityData,
    olm::{
        InboundGroupSession, OlmMessageHash, OutboundGroupSession, PrivateCrossSigningIdentity,
        SenderData, SenderDataType,
    },
    store::{
        CryptoStore, CryptoStoreError,
        types::{
            BackupKeys, Changes, DehydratedDeviceKey, PendingChanges, RoomKeyCounts,
            RoomKeyWithheldEntry, RoomPendingKeyBundleDetails, RoomSettings,
            StoredRoomKeyBundleData, TrackedUser,
        },
    },
    vodozemac::{Curve25519PublicKey, megolm::SessionOrdering},
};
use matrix_sdk_sqlite::SqliteCryptoStore;
use tokio::sync::Mutex;
use zeroize::Zeroizing;

use crate::error::{Result, sdk};

/// The stores of the SDK as its own builder opens them, but for the one of the keys.
pub async fn open_stores(path: &Path, key: &str) -> Result<StoreConfig> {
    let config = SqliteStoreConfig::new(path).passphrase(Some(key));
    let (state, events, media, keys) = tokio::try_join!(
        SqliteStateStore::open_with_config(&config),
        SqliteEventCacheStore::open_with_config(&config),
        SqliteMediaStore::open_with_config(&config),
        SqliteCryptoStore::open_with_config(&config),
    )
    .map_err(sdk)?;
    let lock = CrossProcessLockConfig::multi_process("main");
    Ok(StoreConfig::new(lock)
        .state_store(state)
        .event_cache_store(events)
        .media_store(media)
        .crypto_store(KeyStore::new(keys)))
}

/// The SDK looks at the key it has, decides which of the two is better, and then writes, with nothing to keep another from
/// writing in between. A sync that brings the key of the newest message and an import of the history do this at once when
/// someone is added to a room: the sync wrote last, and the history was lost to them for good.
#[derive(Debug)]
struct KeyStore {
    store: SqliteCryptoStore,
    /// Held from reading the keys there are until the new ones are written.
    writing: Mutex<()>,
    /// The first index of each key as it was last read for the backup, by session ID. One reading is enough: the SDK has
    /// one upload at a time (`BackupMachine::pending_backup` in matrix-sdk-crypto 0.21.0), and reads the next keys after it.
    in_backup: Mutex<HashMap<String, u32>>,
}

impl KeyStore {
    fn new(store: SqliteCryptoStore) -> Self {
        Self {
            store,
            writing: Mutex::new(()),
            in_backup: Mutex::default(),
        }
    }

    /// What to write for `sessions`, each key once: one call can bring several copies of a key, and the last would stay. To
    /// be called, and its result written, while `writing` is held.
    async fn keep_better(
        &self,
        sessions: Vec<InboundGroupSession>,
    ) -> std::result::Result<Vec<InboundGroupSession>, CryptoStoreError> {
        let mut kept = HashMap::<_, InboundGroupSession>::with_capacity(sessions.len());
        for session in sessions {
            let key = (
                session.room_id().to_owned(),
                session.session_id().to_owned(),
            );
            let known = match kept.remove(&key) {
                Some(known) => Some(known),
                None => self.store.get_inbound_group_session(&key.0, &key.1).await?,
            };
            let session = match known {
                Some(known) => better(session, known).await?,
                None => session,
            };
            kept.insert(key, session);
        }
        Ok(kept.into_values().collect())
    }
}

/// One key of two copies, by the table of `Store::merge_received_group_session` in matrix-sdk-crypto 0.21.0. The ratchet is
/// the one that opens more. All else, as who made the key and whether it may be shared, is of the copy that tells more about
/// the sender; when both tell as much, of the one that opens more, or else of the one known first. To be compared with that
/// table at each update of the SDK, and with what else writes a key it has: in 0.21.0 only to tell more about its sender.
async fn better(
    new: InboundGroupSession,
    known: InboundGroupSession,
) -> std::result::Result<InboundGroupSession, CryptoStoreError> {
    let is_more_trusted = trust(&new.sender_data) > trust(&known.sender_data);
    let is_as_trusted = trust(&new.sender_data) == trust(&known.sender_data);
    let (ratchet, rest) = match new.compare_ratchet(&known).await {
        SessionOrdering::Better if is_more_trusted || is_as_trusted => return Ok(new),
        SessionOrdering::Better => (new, known),
        SessionOrdering::Equal | SessionOrdering::Worse if is_more_trusted => (known, new),
        // Unconnected are two keys that pass for one.
        SessionOrdering::Equal | SessionOrdering::Worse | SessionOrdering::Unconnected => {
            return Ok(known);
        }
    };
    let ratchet = ratchet.pickle().await;
    let mut both = rest.pickle().await;
    both.pickle = ratchet.pickle;
    both.backed_up = ratchet.backed_up;
    InboundGroupSession::from_pickle(both).map_err(CryptoStoreError::backend)
}

/// How much is known about who made a key, in the order of the SDK.
fn trust(sender: &SenderData) -> u8 {
    match sender.to_type() {
        SenderDataType::UnknownDevice => 0,
        SenderDataType::DeviceInfo => 1,
        SenderDataType::VerificationViolation => 2,
        SenderDataType::SenderUnverified => 3,
        SenderDataType::SenderVerified => 4,
    }
}

/// `CryptoStore` for `KeyStore`: the methods that write room keys, and the others as they are.
macro_rules! key_store {
    ($(fn $name:ident($($argument:ident: $type:ty),*) -> $answer:ty;)*) => {
        #[async_trait]
        impl CryptoStore for KeyStore {
            type Error = CryptoStoreError;

            async fn save_changes(
                &self,
                mut changes: Changes,
            ) -> std::result::Result<(), CryptoStoreError> {
                if changes.inbound_group_sessions.is_empty() && changes.backup_version.is_none() {
                    return Ok(self.store.save_changes(changes).await?);
                }
                let _writing = self.writing.lock().await;
                // The SDK resets this before it writes the new version. Keys from the old backup may have come in between.
                if changes.backup_version.is_some()
                    && changes.backup_version != self.store.load_backup_keys().await?.backup_version
                {
                    self.store.reset_backup_state().await?;
                }
                changes.inbound_group_sessions =
                    self.keep_better(changes.inbound_group_sessions).await?;
                Ok(self.store.save_changes(changes).await?)
            }

            async fn save_inbound_group_sessions(
                &self,
                sessions: Vec<InboundGroupSession>,
                mut backed_up_to_version: Option<&str>,
            ) -> std::result::Result<(), CryptoStoreError> {
                let _writing = self.writing.lock().await;
                // The backup may have been replaced while its keys were on their way, and the new one does not have them.
                if backed_up_to_version.is_some()
                    && backed_up_to_version
                        != self.store.load_backup_keys().await?.backup_version.as_deref()
                {
                    backed_up_to_version = None;
                    sessions.iter().for_each(InboundGroupSession::reset_backup_state);
                }
                let sessions = self.keep_better(sessions).await?;
                Ok(self.store.save_inbound_group_sessions(sessions, backed_up_to_version).await?)
            }

            async fn inbound_group_sessions_for_backup(
                &self,
                backup_version: &str,
                limit: usize,
            ) -> std::result::Result<Vec<InboundGroupSession>, CryptoStoreError> {
                let read = self.store.inbound_group_sessions_for_backup(backup_version, limit);
                let sessions = read.await?;
                *self.in_backup.lock().await = sessions
                    .iter()
                    .map(|key| (key.session_id().to_owned(), key.first_known_index()))
                    .collect();
                Ok(sessions)
            }

            /// The SDK marks a key by its ID once an upload is through. One that was replaced meanwhile by a copy that opens
            /// more is not in the backup yet, so it stays to be uploaded.
            async fn mark_inbound_group_sessions_as_backed_up(
                &self,
                backup_version: &str,
                room_and_session_ids: &[(&RoomId, &str)],
            ) -> std::result::Result<(), CryptoStoreError> {
                let _writing = self.writing.lock().await;
                let in_backup = self.in_backup.lock().await;
                let mut uploaded = Vec::with_capacity(room_and_session_ids.len());
                for &(room_id, session_id) in room_and_session_ids {
                    let stored = self.store.get_inbound_group_session(room_id, session_id).await?;
                    let index = stored.map(|key| key.first_known_index());
                    if index.is_some() && index.as_ref() == in_backup.get(session_id) {
                        uploaded.push((room_id, session_id));
                    }
                }
                if uploaded.is_empty() {
                    return Ok(());
                }
                let room_and_session_ids = &uploaded;
                let marked = self
                    .store
                    .mark_inbound_group_sessions_as_backed_up(backup_version, room_and_session_ids);
                Ok(marked.await?)
            }

            async fn reset_backup_state(&self) -> std::result::Result<(), CryptoStoreError> {
                let _writing = self.writing.lock().await;
                Ok(self.store.reset_backup_state().await?)
            }

            $(async fn $name(
                &self,
                $($argument: $type),*
            ) -> std::result::Result<$answer, CryptoStoreError> {
                Ok(self.store.$name($($argument),*).await?)
            })*
        }
    };
}

key_store! {
    fn load_account() -> Option<Account>;
    fn load_identity() -> Option<PrivateCrossSigningIdentity>;
    fn save_pending_changes(changes: PendingChanges) -> ();
    fn get_sessions(sender_key: &str) -> Option<Vec<Session>>;
    fn get_inbound_group_session(room_id: &RoomId, session_id: &str) -> Option<InboundGroupSession>;
    fn get_withheld_info(room_id: &RoomId, session_id: &str) -> Option<RoomKeyWithheldEntry>;
    fn get_withheld_sessions_by_room_id(room_id: &RoomId) -> Vec<RoomKeyWithheldEntry>;
    fn get_inbound_group_sessions() -> Vec<InboundGroupSession>;
    fn inbound_group_session_counts(backup_version: Option<&str>) -> RoomKeyCounts;
    fn get_inbound_group_sessions_by_room_id(room_id: &RoomId) -> Vec<InboundGroupSession>;
    fn get_inbound_group_sessions_for_device_batch(
        curve_key: Curve25519PublicKey,
        sender_data_type: SenderDataType,
        after_session_id: Option<String>,
        limit: usize
    ) -> Vec<InboundGroupSession>;
    fn load_backup_keys() -> BackupKeys;
    fn load_dehydrated_device_pickle_key() -> Option<DehydratedDeviceKey>;
    fn delete_dehydrated_device_pickle_key() -> ();
    fn get_outbound_group_session(room_id: &RoomId) -> Option<OutboundGroupSession>;
    fn load_tracked_users() -> Vec<TrackedUser>;
    fn save_tracked_users(users: &[(&UserId, bool)]) -> ();
    fn get_device(user_id: &UserId, device_id: &DeviceId) -> Option<DeviceData>;
    fn get_user_devices(user_id: &UserId) -> HashMap<OwnedDeviceId, DeviceData>;
    fn get_own_device() -> DeviceData;
    fn get_user_identity(user_id: &UserId) -> Option<UserIdentityData>;
    fn is_message_known(message_hash: &OlmMessageHash) -> bool;
    fn get_outgoing_secret_requests(request_id: &TransactionId) -> Option<GossipRequest>;
    fn get_secret_request_by_info(secret_info: &SecretInfo) -> Option<GossipRequest>;
    fn get_unsent_secret_requests() -> Vec<GossipRequest>;
    fn delete_outgoing_secret_requests(request_id: &TransactionId) -> ();
    fn get_secrets_from_inbox(secret_name: &SecretName) -> Vec<Zeroizing<String>>;
    fn delete_secrets_from_inbox(secret_name: &SecretName) -> ();
    fn get_room_settings(room_id: &RoomId) -> Option<RoomSettings>;
    fn get_received_room_key_bundle_data(
        room_id: &RoomId,
        user_id: &UserId
    ) -> Option<StoredRoomKeyBundleData>;
    fn get_pending_key_bundle_details_for_room(room_id: &RoomId) -> Option<RoomPendingKeyBundleDetails>;
    fn get_all_rooms_pending_key_bundles() -> Vec<RoomPendingKeyBundleDetails>;
    fn has_downloaded_all_room_keys(room_id: &RoomId) -> bool;
    fn get_custom_value(key: &str) -> Option<Vec<u8>>;
    fn set_custom_value(key: &str, value: Vec<u8>) -> ();
    fn remove_custom_value(key: &str) -> ();
    fn try_take_leased_lock(
        lease_duration_ms: u32,
        key: &str,
        holder: &str
    ) -> Option<CrossProcessLockGeneration>;
    fn next_batch_token() -> Option<String>;
    fn delete_next_batch_token() -> ();
    fn close() -> ();
    fn reopen() -> ();
    fn get_size() -> Option<usize>;
}

#[cfg(test)]
mod tests {
    use matrix_sdk::ruma::{room_id, user_id};
    use matrix_sdk_base::crypto::{
        olm::{ExportedRoomKey, KnownSenderData, PickledInboundGroupSession},
        types::{EventEncryptionAlgorithm, SigningKeys},
        vodozemac::{
            Curve25519SecretKey, Ed25519Keypair,
            megolm::{GroupSession, InboundGroupSession as Megolm, SessionConfig},
        },
    };

    use super::*;

    /// One key as it was made, and as someone has it who got it at the message `index`.
    fn key(index: u32) -> (InboundGroupSession, InboundGroupSession) {
        let config = SessionConfig::version_1();
        let made = GroupSession::new(config);
        let sender_key = Curve25519PublicKey::from(&Curve25519SecretKey::new());
        let at = |index| {
            let key = Megolm::new(&made.session_key(), config)
                .export_at(index)
                .expect("a key at a later message");
            InboundGroupSession::from_export(&ExportedRoomKey {
                algorithm: EventEncryptionAlgorithm::MegolmV1AesSha2,
                room_id: room_id!("!room:example.org").to_owned(),
                sender_key,
                session_id: made.session_id(),
                session_key: key,
                sender_claimed_keys: SigningKeys::new(),
                forwarding_curve25519_key_chain: Vec::new(),
                shared_history: true,
            })
            .expect("a room key")
        };
        (at(0), at(index))
    }

    fn known() -> SenderData {
        SenderData::SenderVerified(KnownSenderData {
            user_id: user_id!("@sender:example.org").to_owned(),
            device_id: None,
            master_key: Box::new(Ed25519Keypair::new().public_key()),
        })
    }

    async fn store() -> (tempfile::TempDir, KeyStore) {
        let directory = tempfile::tempdir().expect("a directory");
        let store = SqliteCryptoStore::open(directory.path(), None).await;
        (directory, KeyStore::new(store.expect("a store")))
    }

    async fn stored(store: &KeyStore, session: &InboundGroupSession) -> InboundGroupSession {
        store
            .get_inbound_group_session(session.room_id(), session.session_id())
            .await
            .expect("the store answers")
            .expect("the key is there")
    }

    #[tokio::test]
    async fn a_sync_does_not_replace_the_key_an_import_just_wrote() {
        let (_directory, store) = store().await;
        let (whole, mut later) = key(60);
        later.sender_data = known();
        store
            .save_inbound_group_sessions(vec![whole.clone()], None)
            .await
            .expect("the import is written");
        // The sync found no key when it looked.
        let changes = Changes {
            inbound_group_sessions: vec![later],
            ..Changes::default()
        };
        store
            .save_changes(changes)
            .await
            .expect("the sync is written");

        let kept = stored(&store, &whole).await;
        assert_eq!(kept.first_known_index(), 0);
        assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
    }

    #[tokio::test]
    async fn an_import_opens_more_and_leaves_the_sender_known() {
        let (_directory, store) = store().await;
        let (whole, mut later) = key(60);
        later.sender_data = known();
        store
            .save_inbound_group_sessions(vec![later], None)
            .await
            .expect("the sync is written");
        store
            .save_inbound_group_sessions(vec![whole.clone()], None)
            .await
            .expect("the import is written");

        let kept = stored(&store, &whole).await;
        assert_eq!(kept.first_known_index(), 0);
        assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
    }

    #[tokio::test]
    async fn another_key_of_the_same_name_replaces_none() {
        let (_directory, store) = store().await;
        let (whole, _) = key(1);
        let mut renamed = whole.pickle().await;
        renamed.sender_key = Curve25519PublicKey::from(&Curve25519SecretKey::new());
        let renamed = InboundGroupSession::from_pickle(renamed).expect("a room key");
        store
            .save_inbound_group_sessions(vec![whole.clone()], None)
            .await
            .expect("the first is written");
        store
            .save_inbound_group_sessions(vec![renamed], None)
            .await
            .expect("the second is written");

        assert_eq!(
            stored(&store, &whole).await.sender_key(),
            whole.sender_key()
        );
    }

    #[tokio::test]
    async fn what_changes_nothing_about_the_key_is_written() {
        let (_directory, store) = store().await;
        let (whole, _) = key(1);
        store
            .save_inbound_group_sessions(vec![whole.clone()], None)
            .await
            .expect("it is written");
        let mut known_now = whole.pickle().await;
        known_now.sender_data = known();
        let known_now = InboundGroupSession::from_pickle(known_now).expect("a room key");
        store
            .save_inbound_group_sessions(vec![known_now], None)
            .await
            .expect("it is written again");

        let kept = stored(&store, &whole).await;
        assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
    }

    async fn changed(
        session: &InboundGroupSession,
        change: impl FnOnce(&mut PickledInboundGroupSession),
    ) -> InboundGroupSession {
        let mut pickle = session.pickle().await;
        change(&mut pickle);
        InboundGroupSession::from_pickle(pickle).expect("a room key")
    }

    async fn write(store: &KeyStore, sessions: Vec<InboundGroupSession>, by_sync: bool) {
        let written = if by_sync {
            let changes = Changes {
                inbound_group_sessions: sessions,
                ..Changes::default()
            };
            store.save_changes(changes).await
        } else {
            store.save_inbound_group_sessions(sessions, None).await
        };
        written.expect("the keys are written");
    }

    #[tokio::test]
    async fn of_copies_that_come_at_once_the_one_that_opens_more_stays() {
        for by_sync in [true, false] {
            for whole_is_first in [true, false] {
                let (_directory, store) = store().await;
                let (whole, later) = key(60);
                let mut copies = vec![whole.clone(), later];
                if !whole_is_first {
                    copies.reverse();
                }
                write(&store, copies, by_sync).await;
                assert_eq!(stored(&store, &whole).await.first_known_index(), 0);
            }
        }
    }

    #[tokio::test]
    async fn a_copy_that_tells_nothing_new_does_not_let_a_key_be_shared() {
        for index in [0, 60] {
            let (_directory, store) = store().await;
            let (whole, _) = key(0);
            let unshared = changed(&whole, |key| key.shared_history = false).await;
            let export = whole.export_at_index(index).await;
            let copy = InboundGroupSession::from_export(&export).expect("a room key");
            assert!(copy.shared_history());
            write(&store, vec![unshared], false).await;
            write(&store, vec![copy], true).await;

            let kept = stored(&store, &whole).await;
            assert_eq!(kept.first_known_index(), 0);
            assert!(!kept.shared_history(), "as with a copy from {index}");
        }
    }

    #[tokio::test]
    async fn an_import_of_the_same_key_leaves_the_sender_known() {
        let (_directory, store) = store().await;
        let (whole, _) = key(0);
        let known_now = changed(&whole, |key| key.sender_data = known()).await;
        write(&store, vec![known_now], true).await;
        write(&store, vec![whole.clone()], false).await;

        let kept = stored(&store, &whole).await;
        assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
    }

    #[tokio::test]
    async fn an_import_and_a_sync_at_the_same_moment_lose_nothing() {
        let (_directory, store) = store().await;
        for _ in 0..50 {
            let (whole, mut later) = key(60);
            later.sender_data = known();
            tokio::join!(
                write(&store, vec![whole.clone()], false),
                write(&store, vec![later], true),
            );
            let kept = stored(&store, &whole).await;
            assert_eq!(kept.first_known_index(), 0);
            assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
        }
    }

    #[tokio::test]
    async fn only_what_was_uploaded_counts_as_backed_up() {
        let (_directory, store) = store().await;
        let (whole, later) = key(60);
        let (other, _) = key(0);
        write(&store, vec![later, other.clone()], true).await;
        let uploading = store.inbound_group_sessions_for_backup("1", 100).await;
        assert_eq!(uploading.expect("the store answers").len(), 2);
        write(&store, vec![whole.clone()], false).await;
        let uploaded = [&whole, &other].map(|key| (key.room_id(), key.session_id()));
        let mark = || store.mark_inbound_group_sessions_as_backed_up("1", &uploaded);
        mark().await.expect("the store answers");

        let left = store.inbound_group_sessions_for_backup("1", 100).await;
        let left = left.expect("the store answers");
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].session_id(), whole.session_id());
        assert_eq!(left[0].first_known_index(), 0);
        mark().await.expect("the store answers");
        let left = store.inbound_group_sessions_for_backup("1", 100).await;
        assert!(left.expect("the store answers").is_empty());
    }

    #[tokio::test]
    async fn telling_more_of_the_sender_does_not_mark_a_key_as_backed_up() {
        let (_directory, store) = store().await;
        let (whole, _) = key(0);
        write(&store, vec![whole.clone()], false).await;
        // Read while it was in a backup that has been replaced since.
        let read_before = changed(&whole, |key| {
            key.backed_up = true;
            key.sender_data = known();
        });
        write(&store, vec![read_before.await], false).await;

        let kept = stored(&store, &whole).await;
        assert_eq!(kept.sender_data.to_type(), SenderDataType::SenderVerified);
        assert!(!kept.backed_up());
    }

    async fn use_backup(store: &KeyStore, version: &str) {
        let changes = Changes {
            backup_version: Some(version.to_owned()),
            ..Changes::default()
        };
        store.save_changes(changes).await.expect("it is written");
    }

    async fn download(store: &KeyStore, version: &str) -> InboundGroupSession {
        let (whole, _) = key(0);
        whole.mark_as_backed_up();
        store
            .save_inbound_group_sessions(vec![whole.clone()], Some(version))
            .await
            .expect("the keys are written");
        stored(store, &whole).await
    }

    #[tokio::test]
    async fn a_key_of_the_backup_in_use_is_not_uploaded_again() {
        let (_directory, store) = store().await;
        use_backup(&store, "1").await;
        assert!(download(&store, "1").await.backed_up());
        use_backup(&store, "1").await;
        let left = store.inbound_group_sessions_for_backup("1", 100).await;
        assert!(left.expect("the store answers").is_empty());
    }

    #[tokio::test]
    async fn a_key_of_a_replaced_backup_is_uploaded_to_the_new_one() {
        let (_directory, store) = store().await;
        use_backup(&store, "1").await;
        // One comes after the SDK reset the marks, and before it writes the new version. The other comes later.
        store
            .reset_backup_state()
            .await
            .expect("the marks are gone");
        download(&store, "1").await;
        use_backup(&store, "2").await;
        assert!(!download(&store, "1").await.backed_up());

        let left = store.inbound_group_sessions_for_backup("2", 100).await;
        assert_eq!(left.expect("the store answers").len(), 2);
    }
}
