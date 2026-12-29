use futures_util::stream;
use matrix_sdk::ruma::{
    events::{
        AnyGlobalAccountDataEvent, EventContentFromType, GlobalAccountDataEventType,
        secret_storage::{
            default_key::SecretStorageDefaultKeyEventContent, key::SecretStorageKeyEventContent,
        },
    },
    serde::Raw,
};
use matrix_sdk_base::crypto::secret_storage::SecretStorageKey;
use serde_json::{Value, value::to_raw_value};
use tokio::sync::mpsc;

use crate::{
    client::{BridgeClient, decode_error},
    error::{BridgeError, Result, sdk},
};

impl BridgeClient {
    /// The content of one piece of account data, as the last sync brought it. It needs no network.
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

    /// Replaces one piece of account data. `account_data` has it after the next sync.
    pub async fn set_account_data(&self, event_type: &str, content: &Value) -> Result<()> {
        let content = Raw::from_json(to_raw_value(content).map_err(sdk)?);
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
        let handler = client.add_event_handler(move |event: AnyGlobalAccountDataEvent| {
            // The one who listened may be gone.
            let _ = sender.send(event.event_type().to_string());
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
        let account = self.sdk().account();
        let default = account
            .fetch_account_data_static::<SecretStorageDefaultKeyEventContent>()
            .await
            .map_err(sdk)?;
        let Some(default) = default else {
            return Ok(None);
        };
        let key_id = default.deserialize().map_err(sdk)?.key_id;
        let event_type = GlobalAccountDataEventType::SecretStorageKey(key_id.clone());
        let Some(key) = account
            .fetch_account_data(event_type.clone())
            .await
            .map_err(sdk)?
        else {
            return Ok(None);
        };
        let key = SecretStorageKeyEventContent::from_parts(&event_type.to_string(), key.json())
            .map_err(sdk)?;
        match SecretStorageKey::from_account_data(recovery_key, key).map_err(decode_error) {
            Ok(_) => Ok(Some(key_id)),
            Err(BridgeError::WrongRecoveryKey) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
