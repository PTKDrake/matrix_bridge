//! Conversations of two people, of which there is one however often and from wherever it is started.

use std::time::Duration;

use matrix_sdk::{
    Room, RoomState,
    ruma::{
        OwnedRoomId, RoomAliasId, UserId,
        api::{client::room::create_room::v3 as create_room, error::ErrorKind},
        events::{
            EmptyStateKey, InitialStateEvent,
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
    error::{BridgeError, Result, sdk},
};

/// How long a sync may take to bring a room.
const ARRIVAL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long after a room was created its alias may still go to another one: the homeserver checks that an alias is free
/// well before it writes it, so two people who start at the same moment each get a room, and the last keeps the alias.
const ALIAS_SETTLES: Duration = Duration::from_secs(1);

impl BridgeClient {
    /// Opens the encrypted room of the user and `user_id` that has the alias `alias_name` on this homeserver: joins
    /// it, or creates it with `power_levels` over the default ones. Two devices that do this at once get the
    /// room that keeps the alias, and after an error it can be called again. Answers once a sync brought the room with
    /// the other person in it or invited: before that, a message would share its key with nobody.
    pub async fn open_direct_room(
        &self,
        user_id: &UserId,
        alias_name: &str,
        power_levels: &Value,
    ) -> Result<OwnedRoomId> {
        self.require_verified().await?;
        let own_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        let alias =
            RoomAliasId::parse(format!("#{alias_name}:{}", own_id.server_name())).map_err(sdk)?;
        let known = self.room_of(&alias).await?;
        let created = match known {
            Some(_) => None,
            None => self.create(user_id, alias_name, power_levels).await?,
        };
        let Some(created) = created else {
            // Another device was first, just now or long ago.
            let room_id = match known {
                Some(room_id) => room_id,
                None => self
                    .room_of(&alias)
                    .await?
                    .ok_or(BridgeError::UnknownRoom)?,
            };
            return self.enter(room_id, user_id).await;
        };
        let (arrived, ()) = tokio::join!(
            self.arrival(&created, user_id),
            tokio::time::sleep(ALIAS_SETTLES)
        );
        arrived?;
        match self.room_of(&alias).await? {
            Some(room_id) if room_id != created => {
                // The invitation to it stays: both have the same power, so neither can take back the other's.
                let room = self.client.get_room(&created);
                room.ok_or(BridgeError::UnknownRoom)?
                    .leave()
                    .await
                    .map_err(sdk)?;
                self.enter(room_id, user_id).await
            }
            _ => Ok(created),
        }
    }

    async fn room_of(&self, alias: &RoomAliasId) -> Result<Option<OwnedRoomId>> {
        match self.client.resolve_room_alias(alias).await {
            Ok(answer) => Ok(Some(answer.room_id)),
            Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound)) => {
                Ok(None)
            }
            Err(error) => Err(sdk(error)),
        }
    }

    async fn enter(&self, room_id: OwnedRoomId, user_id: &UserId) -> Result<OwnedRoomId> {
        let room = self.client.get_room(&room_id);
        if room.is_none_or(|room| room.state() != RoomState::Joined) {
            self.join(&room_id).await?;
        }
        self.arrival(&room_id, user_id).await?;
        Ok(room_id)
    }

    /// None when the alias is taken. The room is not there before a sync brings it, unlike with the SDK's own way,
    /// which shows it before it is known to be encrypted.
    async fn create(
        &self,
        user_id: &UserId,
        alias_name: &str,
        power_levels: &Value,
    ) -> Result<Option<OwnedRoomId>> {
        let mut request = create_room::Request::new();
        request.invite = vec![user_id.to_owned()];
        request.is_direct = true;
        request.preset = Some(create_room::RoomPreset::TrustedPrivateChat);
        request.room_alias_name = Some(alias_name.to_owned());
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
        match self.client.send(request).await {
            Ok(answer) => Ok(Some(answer.room_id)),
            Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::RoomInUse)) => {
                Ok(None)
            }
            Err(error) => Err(sdk(error)),
        }
    }

    async fn arrival(&self, room_id: &OwnedRoomId, user_id: &UserId) -> Result<()> {
        let mut updates = self.client.subscribe_to_all_room_updates();
        let arrived = async {
            loop {
                if let Some(room) = self.client.get_room(room_id)
                    && room.state() == RoomState::Joined
                    && room.encryption_state().is_encrypted()
                    && has_member(&room, user_id).await?
                {
                    return Ok(());
                }
                if let Err(RecvError::Closed) = updates.recv().await {
                    return Err(BridgeError::UnknownRoom);
                }
            }
        };
        tokio::time::timeout(ARRIVAL_TIMEOUT, arrived)
            .await
            .unwrap_or(Err(BridgeError::UnknownRoom))
    }
}

/// Whether someone is in a room or invited to it, by what the store knows.
async fn has_member(room: &Room, user_id: &UserId) -> Result<bool> {
    let member = room.get_member_no_sync(user_id).await.map_err(sdk)?;
    Ok(member.is_some_and(|member| {
        matches!(
            member.membership(),
            MembershipState::Join | MembershipState::Invite
        )
    }))
}
