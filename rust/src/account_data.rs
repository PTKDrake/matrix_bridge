use futures_util::stream;
use matrix_sdk::ruma::{
    events::{
        AnyGlobalAccountDataEvent, EventContentFromType, GlobalAccountDataEventType,
        secret_storage::key::SecretStorageKeyEventContent,
    },
    serde::Raw,
};
use matrix_sdk_base::crypto::secret_storage::SecretStorageKey;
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

    /// The types of the account data every sync brings from now on; `account_data` has the new content by then.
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

    /// The ID of the key of secret storage that this recovery key is, when it is the one the account uses now; none
    /// after another device replaced it. Asks the homeserver.
    pub async fn recovery_key_id(&self, recovery_key: &str) -> Result<Option<String>> {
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
        let Some(key) = key.filter(|key| key["iv"].is_string() && key["mac"].is_string()) else {
            return Ok(None);
        };
        let key = to_raw_value(&key).map_err(sdk)?;
        let key = SecretStorageKeyEventContent::from_parts(&event_type, &key).map_err(sdk)?;
        match SecretStorageKey::from_account_data(recovery_key, key).map_err(decode_error) {
            Ok(_) => Ok(Some(key_id)),
            Err(BridgeError::WrongRecoveryKey) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// The content of an event. Matrix knows only objects, but not every homeserver refuses others.
pub(crate) fn object<T>(content: &Value) -> Result<Raw<T>> {
    let content: Map<String, Value> = serde_json::from_value(content.clone()).map_err(sdk)?;
    Ok(Raw::from_json(to_raw_value(&content).map_err(sdk)?))
}
