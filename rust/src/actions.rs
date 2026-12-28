//! What a user does to a message that is there, and waits for: editing it, reacting to it, taking it back, hiding it
//! for themselves, pinning it.

use std::time::Duration;

use matrix_sdk::{
    config::RequestConfig,
    ruma::{
        EventId, OwnedUserId, RoomId, TransactionId,
        api::client::{
            config::{get_room_account_data, set_room_account_data},
            message::send_message_event,
            redact::redact_event,
            state::send_state_event,
        },
        events::{
            MessageLikeEventType, RoomAccountDataEventType, StateEventType,
            reaction::ReactionEventContent, relation::Annotation,
        },
        serde::Raw,
    },
};
use serde_json::{Value, value::to_raw_value};

use crate::{
    BridgeClient,
    error::{BridgeError, Result, sdk},
};

/// The user waits for the answer, so it comes soon, also when the network is gone.
fn soon() -> RequestConfig {
    RequestConfig::new()
        .retry_limit(2)
        .timeout(Duration::from_secs(15))
}

impl BridgeClient {
    /// Sends a message at once, past the queue of `send`, and returns its event ID; no pending message tells of it.
    /// Refuses what `send` does. After a failure the room may have it all the same: trying again with the same
    /// `transaction_id`, on this device, never sends it twice.
    pub async fn send_now(
        &self,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
        transaction_id: &str,
    ) -> Result<String> {
        if MessageLikeEventType::from(event_type) == MessageLikeEventType::Reaction {
            return Err(BridgeError::NeverEncrypted);
        }
        let room = {
            let _gate = self.sending_gate.lock().await;
            self.writable_room(room_id).await?
        };
        // The keys of the room may have to go to every device in it first.
        let sent = tokio::time::timeout(
            Duration::from_secs(60),
            room.send_raw(event_type, content.clone())
                .with_transaction_id(<&TransactionId>::from(transaction_id))
                .with_request_config(soon()),
        )
        .await
        .map_err(sdk)?
        .map_err(sdk)?;
        Ok(sent.response.event_id.to_string())
    }

    /// Replaces the state event with an empty state key; `room_state` has it after the next sync. State is never
    /// encrypted.
    pub async fn set_room_state(
        &self,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
    ) -> Result<()> {
        let request = send_state_event::v3::Request::new_raw(
            room_id.to_owned(),
            StateEventType::from(event_type),
            String::new(),
            Raw::from_json(to_raw_value(content).map_err(sdk)?),
        );
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// Reacts to a message with `key`, in clear as every Matrix client does: the homeserver sees the reaction. Returns
    /// its event ID, with which `redact` removes it.
    pub async fn react(&self, room_id: &RoomId, event_id: &EventId, key: &str) -> Result<String> {
        let content =
            ReactionEventContent::new(Annotation::new(event_id.to_owned(), key.to_owned()));
        let request = send_message_event::v3::Request::new(
            room_id.to_owned(),
            TransactionId::new(),
            &content,
        )
        .map_err(sdk)?;
        let sent = self
            .client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(sent.event_id.to_string())
    }

    /// Takes an event of the user back, for everyone: a message, or a reaction. One already taken back stays so.
    pub async fn redact(&self, room_id: &RoomId, event_id: &EventId) -> Result<()> {
        let request = redact_event::v3::Request::new(
            room_id.to_owned(),
            event_id.to_owned(),
            TransactionId::new(),
        );
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// The content of one piece of account data of a room, as the homeserver has it now.
    pub async fn fetch_room_account_data(
        &self,
        room_id: &RoomId,
        event_type: &str,
    ) -> Result<Option<Value>> {
        let request = get_room_account_data::v3::Request::new(
            self.user_id()?,
            room_id.to_owned(),
            RoomAccountDataEventType::from(event_type),
        );
        let answer = self.client.send(request).with_request_config(soon()).await;
        match answer {
            Ok(answer) => answer
                .account_data
                .deserialize_as_unchecked()
                .map(Some)
                .map_err(sdk),
            Err(error)
                if error
                    .as_client_api_error()
                    .is_some_and(|error| error.status_code.as_u16() == 404) =>
            {
                Ok(None)
            }
            Err(error) => Err(sdk(error)),
        }
    }

    /// Replaces one piece of account data of a room. `rooms` has it after the next sync.
    pub async fn set_room_account_data(
        &self,
        room_id: &RoomId,
        event_type: &str,
        content: &Value,
    ) -> Result<()> {
        let request = set_room_account_data::v3::Request::new_raw(
            self.user_id()?,
            room_id.to_owned(),
            RoomAccountDataEventType::from(event_type),
            Raw::from_json(to_raw_value(content).map_err(sdk)?),
        );
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    fn user_id(&self) -> Result<OwnedUserId> {
        self.client
            .user_id()
            .map(ToOwned::to_owned)
            .ok_or(BridgeError::NotVerified)
    }
}
