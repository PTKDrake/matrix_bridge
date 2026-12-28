//! Conversations of two people, of which there is one however often and from wherever it is started.

use std::time::Duration;

use matrix_sdk::{
    Room, RoomState,
    ruma::{
        OwnedRoomId, RoomAliasId, RoomId, UserId,
        api::{
            client::{membership::get_member_events, room::create_room::v3 as create_room},
            error::ErrorKind,
        },
        events::{
            EmptyStateKey, InitialStateEvent,
            room::{
                encryption::RoomEncryptionEventContent,
                history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
                join_rules::JoinRule,
                member::MembershipState,
            },
        },
        int,
        serde::Raw,
    },
};
use serde_json::Value;
use tokio::sync::broadcast::error::RecvError;

use crate::{
    BridgeClient, SyncState,
    error::{BridgeError, Result, sdk},
};

/// How long a sync may take to bring a room.
const ARRIVAL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a sync may take to bring an invitation. Shorter, as there is none for someone who declined it, of which the
/// SDK keeps nothing.
const INVITATION_TIMEOUT: Duration = Duration::from_secs(10);
/// How long after a room was created its alias may still go to another one: the homeserver checks that an alias is free
/// well before it writes it, so two people who start at the same moment each get a room, and the last keeps the alias.
/// A homeserver that takes longer than this can still leave them with two.
const ALIAS_SETTLES: Duration = Duration::from_secs(1);

impl BridgeClient {
    /// Opens the encrypted room of the user and `user_id` that has the alias `alias_name` on this homeserver: joins
    /// it, or creates it with `power_levels` over the default ones. Two devices that do this at once get the
    /// room that keeps the alias, and after an error it can be called again. Answers once a sync brought the room with
    /// the other person in it or invited: before that, a message would share its key with nobody.
    ///
    /// Anyone can give a room this alias. One that others are in, or that people can enter without an invitation, is an
    /// `InvalidDirectRoom`, and the user does not stay in it because of this call. When the other person left, they
    /// are invited again with `invite_again`; without it that is `PeerNotInRoom`.
    pub async fn open_direct_room(
        &self,
        user_id: &UserId,
        alias_name: &str,
        power_levels: &Value,
        invite_again: bool,
    ) -> Result<OwnedRoomId> {
        self.require_verified().await?;
        let own_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        if user_id == own_id {
            return Err(BridgeError::InvalidDirectRoom);
        }
        let alias =
            RoomAliasId::parse(format!("#{alias_name}:{}", own_id.server_name())).map_err(sdk)?;
        if self.room_of(&alias).await?.is_none()
            && let Some(created) = self.create(user_id, alias_name, power_levels).await?
            && self.settle(&created, &alias, user_id).await?
        {
            return Ok(created);
        }
        // Another device was first, just now or long ago.
        let room_id = self
            .room_of(&alias)
            .await?
            .ok_or(BridgeError::UnknownRoom)?;
        self.enter(&room_id, user_id, invite_again).await?;
        Ok(room_id)
    }

    /// Whether the room this device just created keeps the alias. One that does not is given up, with its invitation.
    async fn settle(
        &self,
        room_id: &RoomId,
        alias: &RoomAliasId,
        user_id: &UserId,
    ) -> Result<bool> {
        let (arrived, ()) = tokio::join!(
            self.arrival(room_id, user_id, false),
            tokio::time::sleep(ALIAS_SETTLES)
        );
        arrived?;
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        if self.room_of(alias).await?.as_deref() == Some(room_id) {
            // Only now, as nobody can take back the invitation of someone with the same power.
            room.update_power_levels(vec![(user_id, int!(100))])
                .await
                .map_err(sdk)?;
            return Ok(true);
        }
        room.kick_user(user_id, None).await.map_err(sdk)?;
        room.leave().await.map_err(sdk)?;
        Ok(false)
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

    async fn enter(&self, room_id: &RoomId, user_id: &UserId, invite_again: bool) -> Result<()> {
        let joins = self.is_invited(room_id, user_id).await?;
        if joins {
            self.join(room_id).await?;
        }
        let arrived = self.arrival(room_id, user_id, invite_again).await;
        if joins
            && matches!(
                arrived,
                Err(BridgeError::InvalidDirectRoom | BridgeError::RoomNotEncrypted)
            )
            && let Some(room) = self.client.get_room(room_id)
        {
            room.leave().await.map_err(sdk)?;
        }
        arrived
    }

    /// Waits until this device is in the room, as when the app accepts invitations by itself, or has the invitation of
    /// `user_id`. Nobody else's is good: they are in the room themselves.
    async fn is_invited(&self, room_id: &RoomId, user_id: &UserId) -> Result<bool> {
        let mut updates = self.client.subscribe_to_all_room_updates();
        let invited = async {
            loop {
                if let Some(room) = self.client.get_room(room_id) {
                    match room.state() {
                        RoomState::Joined => return Ok(false),
                        RoomState::Invited => {
                            let own = room.get_member_no_sync(room.own_user_id()).await;
                            // The SDK can tell that the user is invited before it has the invitation.
                            if let Some(invitation) = own.map_err(sdk)? {
                                return if invitation.event().sender() == user_id
                                    && is_private(&room)
                                {
                                    Ok(true)
                                } else {
                                    Err(BridgeError::InvalidDirectRoom)
                                };
                            }
                        }
                        _ => return Err(BridgeError::NotJoined),
                    }
                }
                if let Err(RecvError::Closed) = updates.recv().await {
                    return Err(BridgeError::UnknownRoom);
                }
            }
        };
        tokio::time::timeout(INVITATION_TIMEOUT, invited)
            .await
            .unwrap_or_else(|_| Err(self.missing(BridgeError::NotJoined)))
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
        request.preset = Some(create_room::RoomPreset::PrivateChat);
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

    /// Checks who is in a room, and waits until this device knows enough of it to send.
    async fn arrival(&self, room_id: &RoomId, user_id: &UserId, invite_again: bool) -> Result<()> {
        self.check_people(room_id, user_id, invite_again).await?;
        let mut updates = self.client.subscribe_to_all_room_updates();
        let mut lacks = BridgeError::SyncTimeout;
        let arrived = async {
            loop {
                if let Some(room) = self.client.get_room(room_id)
                    && room.state() == RoomState::Joined
                {
                    if !is_private(&room) {
                        return Err(BridgeError::InvalidDirectRoom);
                    }
                    if has_member(&room, user_id).await? {
                        if room.encryption_state().is_encrypted() {
                            return Ok(());
                        }
                        lacks = BridgeError::RoomNotEncrypted;
                    }
                }
                if let Err(RecvError::Closed) = updates.recv().await {
                    return Err(BridgeError::UnknownRoom);
                }
            }
        };
        let arrived = tokio::time::timeout(ARRIVAL_TIMEOUT, arrived).await;
        arrived.unwrap_or_else(|_| Err(self.missing(lacks)))
    }

    /// Asks the homeserver, as a device that just joined knows only the people the invitation named.
    async fn check_people(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        invite_again: bool,
    ) -> Result<()> {
        let request = get_member_events::v3::Request::new(room_id.to_owned());
        let answer = self.client.send(request).await.map_err(sdk)?;
        let mut peer = None;
        for event in answer.chunk {
            let event = event.deserialize().map_err(sdk)?;
            if event.state_key() == user_id {
                peer = Some(event.membership().clone());
            } else if Some(event.state_key().as_ref()) != self.client.user_id()
                && is_active(event.membership())
            {
                return Err(BridgeError::InvalidDirectRoom);
            }
        }
        match peer {
            Some(membership) if is_active(&membership) => Ok(()),
            Some(MembershipState::Leave) if invite_again => {
                let room = self.client.get_room(room_id);
                room.ok_or(BridgeError::UnknownRoom)?
                    .invite_user_by_id(user_id)
                    .await
                    .map_err(sdk)
            }
            _ => Err(BridgeError::PeerNotInRoom),
        }
    }

    /// Why something did not come: without a sync nobody knows more.
    fn missing(&self, error: BridgeError) -> BridgeError {
        match *self.sync_state().borrow() {
            SyncState::Online => error,
            _ => BridgeError::SyncTimeout,
        }
    }
}

/// Whether nobody can enter without an invitation, which is also how it is when the room does not say.
fn is_private(room: &Room) -> bool {
    matches!(room.join_rule(), None | Some(JoinRule::Invite))
}

fn is_active(membership: &MembershipState) -> bool {
    matches!(membership, MembershipState::Join | MembershipState::Invite)
}

/// Whether someone is in a room or invited to it, by what the store knows.
async fn has_member(room: &Room, user_id: &UserId) -> Result<bool> {
    let member = room.get_member_no_sync(user_id).await.map_err(sdk)?;
    Ok(member.is_some_and(|member| is_active(member.membership())))
}
