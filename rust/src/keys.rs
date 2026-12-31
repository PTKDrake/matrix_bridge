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
}

impl KeyStore {
    fn new(store: SqliteCryptoStore) -> Self {
        Self {
            store,
            writing: Mutex::new(()),
        }
    }

    /// To be called, and its result written, while `writing` is held.
    async fn keep_better(
        &self,
        sessions: Vec<InboundGroupSession>,
    ) -> std::result::Result<Vec<InboundGroupSession>, CryptoStoreError> {
        let mut kept = Vec::with_capacity(sessions.len());
        for session in sessions {
            let stored = self
                .store
                .get_inbound_group_session(session.room_id(), session.session_id())
                .await?;
            kept.push(match stored {
                Some(stored) => better(session, stored).await?,
                None => session,
            });
        }
        Ok(kept)
    }
}

/// What the SDK makes of two copies of one key when it sees both: the one that opens more, with the sender it knows more
/// about. Without a race `new` is that already.
async fn better(
    new: InboundGroupSession,
    stored: InboundGroupSession,
) -> std::result::Result<InboundGroupSession, CryptoStoreError> {
    let is_new_better = match new.compare_ratchet(&stored).await {
        SessionOrdering::Equal => return Ok(new),
        // Two keys that pass for one: the first stays, as with the SDK.
        SessionOrdering::Unconnected => return Ok(stored),
        SessionOrdering::Better => true,
        SessionOrdering::Worse => false,
    };
    let is_new_trusted = trust(&new.sender_data) >= trust(&stored.sender_data);
    if is_new_better == is_new_trusted {
        return Ok(if is_new_better { new } else { stored });
    }
    let (opens_more, known_better) = if is_new_better {
        (new, stored)
    } else {
        (stored, new)
    };
    let opens_more = opens_more.pickle().await;
    let mut both = known_better.pickle().await;
    both.pickle = opens_more.pickle;
    both.backed_up = opens_more.backed_up;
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

/// `CryptoStore` for `KeyStore`: the two methods that write room keys, and the others as they are.
macro_rules! key_store {
    ($(fn $name:ident($($argument:ident: $type:ty),*) -> $answer:ty;)*) => {
        #[async_trait]
        impl CryptoStore for KeyStore {
            type Error = CryptoStoreError;

            async fn save_changes(
                &self,
                mut changes: Changes,
            ) -> std::result::Result<(), CryptoStoreError> {
                if changes.inbound_group_sessions.is_empty() {
                    return Ok(self.store.save_changes(changes).await?);
                }
                let _writing = self.writing.lock().await;
                changes.inbound_group_sessions =
                    self.keep_better(changes.inbound_group_sessions).await?;
                Ok(self.store.save_changes(changes).await?)
            }

            async fn save_inbound_group_sessions(
                &self,
                sessions: Vec<InboundGroupSession>,
                backed_up_to_version: Option<&str>,
            ) -> std::result::Result<(), CryptoStoreError> {
                let _writing = self.writing.lock().await;
                let sessions = self.keep_better(sessions).await?;
                Ok(self.store.save_inbound_group_sessions(sessions, backed_up_to_version).await?)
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
    fn inbound_group_sessions_for_backup(backup_version: &str, limit: usize) -> Vec<InboundGroupSession>;
    fn mark_inbound_group_sessions_as_backed_up(
        backup_version: &str,
        room_and_session_ids: &[(&RoomId, &str)]
    ) -> ();
    fn reset_backup_state() -> ();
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
        olm::{ExportedRoomKey, KnownSenderData},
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
}
