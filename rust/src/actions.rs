//! What a user does to a message that is there, and waits for: editing it, reacting to it, taking it back, hiding it
//! for themselves, pinning it.

use std::time::Duration;

use matrix_sdk::{
    config::RequestConfig,
    ruma::{
        EventId, OwnedUserId, RoomId, TransactionId, UserId,
        api::client::{
            config::{get_room_account_data, set_room_account_data},
            message::send_message_event,
            redact::redact_event,
            relations::get_relating_events_with_rel_type_and_event_type::v1 as relations,
            state::send_state_event,
        },
        api::error::ErrorKind,
        events::{
            AnyMessageLikeEventContent, MessageLikeEventType, RoomAccountDataEventType,
            StateEventType, TimelineEventType,
            reaction::ReactionEventContent,
            relation::{Annotation, RelationType},
            room::member::MembershipState,
        },
        uint,
    },
};
use serde_json::Value;

use crate::{
    BridgeClient,
    account_data::object,
    error::{BridgeError, Result, sdk},
    groups::is_active,
};

/// The user waits for the answer, so it comes soon, also when the network is gone.
pub(crate) fn soon() -> RequestConfig {
    RequestConfig::new()
        .retry_limit(2)
        .timeout(Duration::from_secs(15))
}

impl BridgeClient {
    /// Sends a message at once, past the queue of `send`, and returns its event ID; no pending message tells of it.
    /// Refuses what `send` does, and fails when the device is not online: only a sync tells who replaced their identity.
    /// After a failure the room may have it all the same: trying again with the same `transaction_id`, on this device,
    /// never sends it twice.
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
        let content = object::<AnyMessageLikeEventContent>(content)?;
        self.knows_identities().await?;
        let sent = self
            .send_alone(room_id, async {
                let room = {
                    let gate = self.sending_gate.lock().await;
                    self.writable_room(room_id, gate.may_open(room_id)).await?
                };
                // The keys of the room may have to go to every device in it first.
                room.send_raw(event_type, content)
                    .with_transaction_id(<&TransactionId>::from(transaction_id))
                    .with_request_config(soon())
                    .await
                    .map_err(sdk)
            })
            .await?;
        Ok(sent.response.event_id.to_string())
    }

    /// Replaces the state event with this state key, for most types an empty one; `rooms` tells it after the next sync.
    /// State is never encrypted. One that lets someone in or out holds what is sent, as `invite` and `remove` do.
    pub async fn set_room_state(
        &self,
        room_id: &RoomId,
        event_type: &str,
        state_key: &str,
        content: &Value,
    ) -> Result<()> {
        let request = send_state_event::v3::Request::new_raw(
            room_id.to_owned(),
            StateEventType::from(event_type),
            state_key.to_owned(),
            object(content)?,
        );
        if request.event_type == StateEventType::RoomMember {
            let user_id = UserId::parse(state_key).map_err(sdk)?;
            let membership = content["membership"].as_str().map(MembershipState::from);
            let is_in = is_active(membership.as_ref());
            return self.set_member(room_id, &user_id, request, is_in).await;
        }
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// Reacts to a message with `key`, in clear as every Matrix client does: the homeserver sees the reaction. Returns
    /// its event ID, with which `redact` removes it; also that of one the message has already.
    pub async fn react(&self, room_id: &RoomId, event_id: &EventId, key: &str) -> Result<String> {
        let content =
            ReactionEventContent::new(Annotation::new(event_id.to_owned(), key.to_owned()));
        let request = send_message_event::v3::Request::new(
            room_id.to_owned(),
            TransactionId::new(),
            &content,
        )
        .map_err(sdk)?;
        let sent = self.client.send(request).with_request_config(soon()).await;
        match sent {
            Ok(sent) => Ok(sent.event_id.to_string()),
            // The answer to an attempt before may have been lost.
            Err(error)
                if error.client_api_error_kind() == Some(&ErrorKind::DuplicateAnnotation) =>
            {
                let known = self.own_reaction(room_id, event_id, key).await?;
                known.ok_or_else(|| sdk(error))
            }
            Err(error) => Err(sdk(error)),
        }
    }

    /// The reaction of the user with `key`, as the homeserver has it: the device may not have heard of it yet.
    async fn own_reaction(
        &self,
        room_id: &RoomId,
        event_id: &EventId,
        key: &str,
    ) -> Result<Option<String>> {
        let user_id = self.user_id()?;
        let mut request = relations::Request::new(
            room_id.to_owned(),
            event_id.to_owned(),
            RelationType::Annotation,
            TimelineEventType::Reaction,
        );
        request.limit = Some(uint!(100));
        loop {
            let page = self.client.send(request.clone());
            let page = page.with_request_config(soon()).await.map_err(sdk)?;
            for event in page.chunk {
                let event: Value = event.deserialize_as_unchecked().map_err(sdk)?;
                if event["sender"] == user_id.as_str()
                    && event["content"]["m.relates_to"]["key"] == key
                {
                    return Ok(event["event_id"].as_str().map(str::to_owned));
                }
            }
            if page.next_batch.is_none() {
                return Ok(None);
            }
            request.from = page.next_batch;
        }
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
                // What stands before a homeserver that is gone may say 404 as well.
                if error.client_api_error_kind() == Some(&ErrorKind::NotFound) =>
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
            object(content)?,
        );
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    pub(crate) fn user_id(&self) -> Result<OwnedUserId> {
        self.client
            .user_id()
            .map(ToOwned::to_owned)
            .ok_or(BridgeError::NotVerified)
    }
}
