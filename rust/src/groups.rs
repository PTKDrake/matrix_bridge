//! Conversations of several people: starting one, who is in it, and what they may do.
//!
//! What changes who is in a room answers once a sync told this device of it, as only then do the keys of the next message
//! go to the right people. When none does in time it answers all the same: the homeserver has done it.

use std::time::Duration;

use matrix_sdk::{
    RoomState,
    config::RequestConfig,
    ruma::{
        OwnedRoomId, OwnedUserId, RoomId, UserId,
        api::{
            client::{
                membership::invite_user::v3 as invite_user,
                room::create_room::v3 as create_room,
                state::{get_state_event_for_key, send_state_event},
            },
            error::ErrorKind,
        },
        events::{
            EmptyStateKey, InitialStateEvent, StateEventType,
            room::{
                encryption::RoomEncryptionEventContent,
                history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
                member::MembershipState,
            },
        },
        serde::Raw,
    },
};
use serde_json::Value;
use tokio::sync::broadcast::error::RecvError;

use crate::{
    BridgeClient,
    actions::soon,
    error::{BridgeError, Result, sdk},
};

/// How long a change waits for the sync that tells of it.
const ECHO_TIMEOUT: Duration = Duration::from_secs(15);
/// The homeserver writes an event for everyone invited before it answers.
const CREATE_TIMEOUT: Duration = Duration::from_secs(60);

impl BridgeClient {
    /// Creates an encrypted room and invites `user_ids` into it, with `power_levels` over the default ones. Nobody
    /// enters it without an invitation. It is asked for once: after an error of the network there may be a room all the
    /// same, which `rooms` then tells.
    pub async fn create_group(
        &self,
        name: Option<&str>,
        user_ids: Vec<OwnedUserId>,
        power_levels: &Value,
    ) -> Result<OwnedRoomId> {
        self.require_verified().await?;
        let mut request = create_room::Request::new();
        request.name = name.map(str::to_owned);
        request.invite.clone_from(&user_ids);
        request.preset = Some(create_room::RoomPreset::PrivateChat);
        request.power_level_content_override =
            Some(Raw::new(power_levels).map_err(sdk)?.cast_unchecked());
        request.initial_state = vec![
            Raw::new(&InitialStateEvent::new(
                EmptyStateKey,
                RoomEncryptionEventContent::with_recommended_defaults(),
            ))
            .map_err(sdk)?
            .cast_unchecked(),
            Raw::new(&InitialStateEvent::new(
                EmptyStateKey,
                RoomHistoryVisibilityEventContent::new(HistoryVisibility::Shared),
            ))
            .map_err(sdk)?
            .cast_unchecked(),
        ];
        let room_id = self.create_once(request).await?;
        // One who declined already has a membership too.
        self.echo(&room_id, &user_ids, |membership| membership.is_some())
            .await?;
        Ok(room_id)
    }

    /// Creates a room of the user alone that is not encrypted, for state an app keeps in a room, as a pack of stickers.
    /// `state` has objects with the `type`, the `state_key` and the `content` of an event. It is asked for once, as a
    /// group is. `rooms` tells it after the next sync.
    pub async fn create_state_room(
        &self,
        name: &str,
        room_type: &str,
        state: Vec<Value>,
    ) -> Result<OwnedRoomId> {
        let mut creation = create_room::CreationContent::new();
        creation.room_type = Some(room_type.into());
        let mut request = create_room::Request::new();
        request.name = Some(name.to_owned());
        request.preset = Some(create_room::RoomPreset::PrivateChat);
        request.creation_content = Some(Raw::new(&creation).map_err(sdk)?.cast_unchecked());
        request.initial_state = state
            .iter()
            .map(|event| Ok(Raw::new(event).map_err(sdk)?.cast_unchecked()))
            .collect::<Result<_>>()?;
        self.create_once(request).await
    }

    async fn create_once(&self, request: create_room::Request) -> Result<OwnedRoomId> {
        let once = RequestConfig::new().disable_retry().timeout(CREATE_TIMEOUT);
        let created = self.client.send(request).with_request_config(once).await;
        Ok(created.map_err(sdk)?.room_id)
    }

    /// Invites someone, without the history: they read what is sent from now on. Someone in the room or invited already
    /// stays so.
    pub async fn invite(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        // The SDK's own way shares the history first.
        let request = invite_user::Request::new(
            room_id.to_owned(),
            invite_user::InvitationRecipient::UserId(invite_user::InviteUserId::new(
                user_id.to_owned(),
            )),
        );
        let sent = self.client.send(request).with_request_config(soon()).await;
        if let Err(error) = sent {
            self.unless(room_id, user_id, true, error.into()).await?;
        }
        self.echo(room_id, &[user_id.to_owned()], is_active).await
    }

    /// Removes someone from the room, or takes their invitation back. Someone who is not in it stays so.
    pub async fn remove(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        let removed = self.room(room_id)?.kick_user(user_id, None).await;
        if let Err(error) = removed {
            self.unless(room_id, user_id, false, error).await?;
        }
        self.echo(room_id, &[user_id.to_owned()], |membership| {
            !is_active(membership)
        })
        .await
    }

    /// Leaves a room, or declines an invitation, and drops what the store has of it. Calling it again after an error is
    /// fine.
    pub async fn leave(&self, room_id: &RoomId) -> Result<()> {
        let room = self.room(room_id)?;
        room.leave().await.map_err(sdk)?;
        // The user is out either way; what stays in the store is a room that is not told of.
        let _ = room.forget().await;
        Ok(())
    }

    /// Changes the power levels of a room, as the homeserver has them now: an object in `changes` goes into the one that
    /// is there, null removes, and anything else replaces.
    pub async fn change_power_levels(&self, room_id: &RoomId, changes: &Value) -> Result<()> {
        let before = self
            .state_now(room_id, StateEventType::RoomPowerLevels, "")
            .await?
            .unwrap_or_else(|| Value::Object(Default::default()));
        let mut levels = before.clone();
        merge(&mut levels, changes);
        if levels == before {
            return Ok(());
        }
        let request = send_state_event::v3::Request::new_raw(
            room_id.to_owned(),
            StateEventType::RoomPowerLevels,
            String::new(),
            Raw::new(&levels).map_err(sdk)?.cast_unchecked(),
        );
        self.client
            .send(request)
            .with_request_config(soon())
            .await
            .map_err(sdk)?;
        Ok(())
    }

    /// Whether what the homeserver refused was done already, as by an attempt whose answer was lost.
    async fn unless(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        is_in: bool,
        error: matrix_sdk::Error,
    ) -> Result<()> {
        if error.client_api_error_kind().is_none() {
            return Err(sdk(error));
        }
        let member = self
            .state_now(room_id, StateEventType::RoomMember, user_id.as_str())
            .await;
        let Ok(member) = member else {
            return Err(sdk(error));
        };
        let membership = member.and_then(|content| {
            let membership = content["membership"].as_str()?;
            Some(MembershipState::from(membership))
        });
        if is_active(membership.as_ref()) == is_in {
            Ok(())
        } else {
            Err(sdk(error))
        }
    }

    /// The content of a state event as the homeserver has it now: the store can be behind.
    async fn state_now(
        &self,
        room_id: &RoomId,
        event_type: StateEventType,
        state_key: &str,
    ) -> Result<Option<Value>> {
        let request = get_state_event_for_key::v3::Request::new(
            room_id.to_owned(),
            event_type,
            state_key.to_owned(),
        );
        match self.client.send(request).with_request_config(soon()).await {
            Ok(answer) => serde_json::from_str(answer.event_or_content.get())
                .map(Some)
                .map_err(sdk),
            Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound)) => {
                Ok(None)
            }
            Err(error) => Err(sdk(error)),
        }
    }

    /// Waits until the store has the memberships of a change, in a room it knows, or for `ECHO_TIMEOUT`.
    async fn echo(
        &self,
        room_id: &RoomId,
        user_ids: &[OwnedUserId],
        is_done: fn(Option<&MembershipState>) -> bool,
    ) -> Result<()> {
        let mut updates = self.client.subscribe_to_all_room_updates();
        let told = async {
            while !self.has(room_id, user_ids, is_done).await? {
                if let Err(RecvError::Closed) = updates.recv().await {
                    return Err(BridgeError::UnknownRoom);
                }
            }
            Ok(())
        };
        tokio::time::timeout(ECHO_TIMEOUT, told)
            .await
            .unwrap_or(Ok(()))
    }

    async fn has(
        &self,
        room_id: &RoomId,
        user_ids: &[OwnedUserId],
        is_done: fn(Option<&MembershipState>) -> bool,
    ) -> Result<bool> {
        let Some(room) = self.client.get_room(room_id) else {
            return Ok(false);
        };
        if room.state() != RoomState::Joined || room.encryption_state().is_unknown() {
            return Ok(false);
        }
        for user_id in user_ids {
            let member = room.get_member_no_sync(user_id).await.map_err(sdk)?;
            if !is_done(member.as_ref().map(|member| member.membership())) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn is_active(membership: Option<&MembershipState>) -> bool {
    matches!(
        membership,
        Some(MembershipState::Join | MembershipState::Invite)
    )
}

fn merge(value: &mut Value, changes: &Value) {
    let (Value::Object(value), Value::Object(changes)) = (&mut *value, changes) else {
        *value = changes.clone();
        return;
    };
    for (key, change) in changes {
        if change.is_null() {
            value.remove(key);
        } else {
            merge(value.entry(key).or_insert(Value::Null), change);
        }
    }
}
