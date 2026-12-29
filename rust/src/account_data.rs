use futures_util::stream;
use matrix_sdk::ruma::{
    api::client::keys::get_keys::v3 as get_keys,
    events::{
        AnyGlobalAccountDataEvent, EventContentFromType, GlobalAccountDataEventType,
        secret::request::SecretName, secret_storage::key::SecretStorageKeyEventContent,
    },
    serde::Raw,
};
use matrix_sdk_base::crypto::{
    secret_storage::{AesHmacSha2EncryptedData, SecretStorageKey},
    store::types::BackupDecryptionKey,
    vodozemac::Ed25519SecretKey,
};
use serde_json::{Map, Value, value::to_raw_value};
use tokio::sync::mpsc;

use crate::{
    client::{BridgeClient, decode_error},
    error::{BridgeError, Result, sdk},
};

impl BridgeClient {
    /// The content of one piece of account data, as the last sync brought it. It needs no network.
    ///
    /// The SDK keeps what was before when the content is not what a type of the Matrix specification should have, as after
    /// another client emptied it: `fetch_account_data` has that.
    pub async fn account_data(&self, event_type: &str) -> Result<Option<Value>> {
        let content = self
            .sdk()
            .account()
            .account_data_raw(GlobalAccountDataEventType::from(event_type))
            .await
            .map_err(sdk)?;
        content
            .map(|content| content.deserialize_as_unchecked().map_err(sdk))
            .transpose()
    }

    /// As `account_data`, as the homeserver has it now.
    pub async fn fetch_account_data(&self, event_type: &str) -> Result<Option<Value>> {
        let content = self
            .sdk()
            .account()
            .fetch_account_data(GlobalAccountDataEventType::from(event_type))
            .await
            .map_err(sdk)?;
        content
            .map(|content| content.deserialize_as_unchecked().map_err(sdk))
            .transpose()
    }

    /// Replaces one piece of account data with a JSON object. `account_data` has it after the next sync.
    pub async fn set_account_data(&self, event_type: &str, content: &Value) -> Result<()> {
        let content = object(content)?;
        self.sdk()
            .account()
            .set_account_data_raw(GlobalAccountDataEventType::from(event_type), content)
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// The types of the account data every sync brings from now on. `account_data` has the new content by then, unless
    /// it is not what a type of the Matrix specification should have: ask `fetch_account_data` when an emptied one matters.
    pub fn account_data_changes(&self) -> mpsc::UnboundedReceiver<String> {
        let client = self.sdk();
        let (sender, receiver) = mpsc::unbounded_channel();
        // Raw, as the content may not be what its type should have.
        let handler = client.add_event_handler(move |event: Raw<AnyGlobalAccountDataEvent>| {
            if let Ok(Some(event_type)) = event.get_field("type") {
                // The one who listened may be gone.
                let _ = sender.send(event_type);
            }
            std::future::ready(())
        });
        let guard = client.event_handler_drop_guard(handler);
        // The handler goes with the stream.
        self.watch(stream::unfold(
            (receiver, guard),
            |(mut receiver, guard)| async move {
                let event_type = receiver.recv().await?;
                Some((event_type, (receiver, guard)))
            },
        ))
    }

    /// The ID of the key of secret storage that this recovery key is, while it brings the identity and the key backup of the account back;
    /// none once another device replaced it, or when the homeserver does not have all their private keys for it. Asks the
    /// homeserver. A passphrase is a `MalformedRecoveryKey`.
    pub async fn recovery_key_id(&self, recovery_key: &str) -> Result<Option<String>> {
        // A key that is right for nothing: what is not refused for its form is refused as another key.
        let example = SecretStorageKey::new().event_content().clone();
        match SecretStorageKey::from_account_data(recovery_key, example).map_err(decode_error) {
            Ok(_) | Err(BridgeError::WrongRecoveryKey) => {}
            Err(error) => return Err(error),
        }
        // Account data cannot be deleted: what was taken back is an empty object.
        let default = self.fetch_account_data("m.secret_storage.default_key");
        let default = default.await?.unwrap_or_default();
        let Some(key_id) = default["key"].as_str().map(str::to_owned) else {
            return Ok(None);
        };
        let event_type = GlobalAccountDataEventType::SecretStorageKey(key_id.clone());
        let event_type = event_type.to_string();
        let key = self.fetch_account_data(&event_type).await?;
        // Without both of these the SDK takes every key for the right one.
        let Some(mut key) = key.filter(|key| key["iv"].is_string() && key["mac"].is_string())
        else {
            return Ok(None);
        };
        // With it the SDK would first try the recovery key as a passphrase.
        if let Some(key) = key.as_object_mut() {
            key.remove("passphrase");
        }
        let key = to_raw_value(&key).map_err(sdk)?;
        let key = SecretStorageKeyEventContent::from_parts(&event_type, &key).map_err(sdk)?;
        let key = match SecretStorageKey::from_account_data(recovery_key, key) {
            Ok(key) => key,
            Err(error) => {
                return match decode_error(error) {
                    BridgeError::WrongRecoveryKey => Ok(None),
                    error => Err(error),
                };
            }
        };
        let is_current = self.opens_identity(&key).await? && self.opens_backup(&key).await?;
        Ok(is_current.then_some(key_id))
    }

    /// Whether the homeserver has, for this key, the private key of the key backup; also when there is no backup.
    async fn opens_backup(&self, key: &SecretStorageKey) -> Result<bool> {
        let Some(backup) = self.current_backup().await? else {
            return Ok(true);
        };
        let secret = self.fetch_account_data(SecretName::RecoveryKey.as_str());
        let private = secret
            .await?
            .and_then(|secret| decrypted(key, &SecretName::RecoveryKey, &secret))
            .and_then(|private| BackupDecryptionKey::from_base64(&private).ok());
        Ok(private.is_some_and(|private| private.backup_key_matches(&backup)))
    }

    /// Whether the homeserver has, for this key, the private keys of the identity it tells others of.
    async fn opens_identity(&self, key: &SecretStorageKey) -> Result<bool> {
        let user_id = self.sdk().user_id().ok_or(BridgeError::NotVerified)?;
        let mut request = get_keys::Request::new();
        request.device_keys.insert(user_id.to_owned(), Vec::new());
        let public = self.sdk().send(request).await.map_err(sdk)?;
        for (name, public) in [
            (SecretName::CrossSigningMasterKey, &public.master_keys),
            (
                SecretName::CrossSigningSelfSigningKey,
                &public.self_signing_keys,
            ),
            (
                SecretName::CrossSigningUserSigningKey,
                &public.user_signing_keys,
            ),
        ] {
            let Some(public) = public.get(user_id) else {
                return Ok(false);
            };
            let public: Value = public.deserialize_as_unchecked().map_err(sdk)?;
            let secret = self.fetch_account_data(name.as_str()).await?;
            let private = secret
                .and_then(|secret| decrypted(key, &name, &secret))
                .and_then(|private| Ed25519SecretKey::from_base64(&private).ok());
            let is_same = private.is_some_and(|private| {
                let of_private = private.public_key().to_base64();
                let keys = public["keys"].as_object();
                keys.is_some_and(|keys| keys.values().any(|key| *key == of_private))
            });
            if !is_same {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The content of an event. Matrix knows only objects, but not every homeserver refuses others.
pub(crate) fn object<T>(content: &Value) -> Result<Raw<T>> {
    let content: Map<String, Value> = serde_json::from_value(content.clone()).map_err(sdk)?;
    Ok(Raw::from_json(to_raw_value(&content).map_err(sdk)?))
}

/// What a secret is, when this key of secret storage opens it.
fn decrypted(key: &SecretStorageKey, name: &SecretName, secret: &Value) -> Option<String> {
    let encrypted = secret["encrypted"][key.key_id()].clone();
    let encrypted: AesHmacSha2EncryptedData = serde_json::from_value(encrypted).ok()?;
    let secret = key.decrypt(&encrypted, name).ok()?;
    std::str::from_utf8(&secret).ok().map(str::to_owned)
}
