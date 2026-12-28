//! Conversations of two people, of which there is one however often and from wherever it is started.

use std::time::Duration;

use matrix_sdk::{
    Room, RoomState,
    ruma::{
        OwnedRoomId, RoomAliasId, RoomId, UserId,
        api::{
            client::{
                room::create_room::v3 as create_room,
                state::{get_state_event_for_key, get_state_events, send_state_event},
            },
            error::ErrorKind,
        },
        events::{
            EmptyStateKey, InitialStateEvent, StateEventType,
            room::{
                encryption::RoomEncryptionEventContent,
                history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
                join_rules::JoinRule,
                member::MembershipState,
            },
        },
        serde::Raw,
    },
};
use serde_json::{Value, json};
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
/// Stands in the power levels of a room this library created, until the other person has got theirs. The event that
/// gives them drops it, so a room is finished once, also after the app was closed in between.
const UNFINISHED: &str = "io.github.ptkdrake.matrix_bridge.unfinished";

impl BridgeClient {
    /// Opens the encrypted room of the user and `user_id` that has the alias `alias_name` on this homeserver: joins
    /// it, or creates it with `power_levels` over the default ones. Two devices that do this at once get the
    /// room that keeps the alias, and after an error it can be called again. Answers once a sync brought the room with
    /// the other person in it or invited, and able to read what is sent now.
    ///
    /// Anyone can give a room this alias. One that others are in, that people can enter or read without an invitation,
    /// or whose messages an invited person could not read, is an `InvalidDirectRoom`. The user does not stay in a wrong
    /// room because of this call; after an error of the network they do, as calling again goes on from there. When the other person left, they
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
        self.enter(&room_id, &alias, user_id, invite_again).await?;
        Ok(room_id)
    }

    /// Whether the room this device just created keeps the alias. One that does not is given up, with its invitation.
    async fn settle(
        &self,
        room_id: &RoomId,
        alias: &RoomAliasId,
        user_id: &UserId,
    ) -> Result<bool> {
        let mut invites = false;
        let (ready, ()) = tokio::join!(
            self.ready(room_id, user_id, false, &mut invites),
            tokio::time::sleep(ALIAS_SETTLES)
        );
        if self.room_of(alias).await?.as_deref() == Some(room_id) {
            ready?;
            // Only now, as nobody can take back the invitation of someone with the same power.
            self.finish(room_id, user_id).await?;
            return Ok(true);
        }
        let room = self
            .client
            .get_room(room_id)
            .ok_or(BridgeError::UnknownRoom)?;
        room.kick_user(user_id, None).await.map_err(sdk)?;
        room.leave().await.map_err(sdk)?;
        Ok(false)
    }

    /// Checks a room a last time, as it can change while a call waits, and gives the other person the same power in one
    /// this device made, if that is still to be done.
    async fn finish(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        let found = self.inspect(room_id, user_id).await?;
        if !found.peer.as_ref().is_some_and(is_active) {
            return Err(BridgeError::PeerNotInRoom);
        }
        let Some(mut levels) = found.unfinished else {
            return Ok(());
        };
        levels["users"][user_id.as_str()] = json!(100);
        let request = send_state_event::v3::Request::new_raw(
            room_id.to_owned(),
            StateEventType::RoomPowerLevels,
            String::new(),
            Raw::new(&levels).map_err(sdk)?.cast_unchecked(),
        );
        self.client.send(request).await.map_err(sdk)?;
        Ok(())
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

    async fn enter(
        &self,
        room_id: &RoomId,
        alias: &RoomAliasId,
        user_id: &UserId,
        invite_again: bool,
    ) -> Result<()> {
        let joins = self.is_invited(room_id, user_id).await?;
        if joins {
            self.join(room_id).await?;
        }
        let mut invites = false;
        let opened = async {
            let ready = self
                .ready(room_id, user_id, invite_again, &mut invites)
                .await;
            // It may have gone to another room meanwhile, where the next call leads, also when this one waited in vain.
            if self.room_of(alias).await?.as_deref() != Some(room_id) {
                return Err(BridgeError::UnknownRoom);
            }
            ready?;
            self.finish(room_id, user_id).await
        };
        let Err(error) = opened.await else {
            return Ok(());
        };
        let wrong = matches!(
            error,
            BridgeError::InvalidDirectRoom
                | BridgeError::RoomNotEncrypted
                | BridgeError::PeerNotInRoom
                | BridgeError::UnknownRoom
        );
        if invites && wrong {
            self.take_back_invitation(room_id, user_id).await;
        }
        if joins
            && wrong
            && let Some(room) = self.client.get_room(room_id)
        {
            if matches!(error, BridgeError::PeerNotInRoom) {
                // Nobody is left who could invite anyone, so the alias would lead both to a dead end. Not everyone
                // may remove it, and the room is left all the same.
                let _ = self.client.remove_room_alias(alias).await;
            }
            room.leave().await.map_err(sdk)?;
        }
        Err(error)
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
        let mut power_levels = power_levels.clone();
        if let Some(levels) = power_levels.as_object_mut() {
            levels.insert(UNFINISHED.to_owned(), json!(true));
        }
        let mut request = create_room::Request::new();
        request.invite = vec![user_id.to_owned()];
        request.is_direct = true;
        request.preset = Some(create_room::RoomPreset::PrivateChat);
        request.room_alias_name = Some(alias_name.to_owned());
        request.power_level_content_override =
            Some(Raw::new(&power_levels).map_err(sdk)?.cast_unchecked());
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

    /// Takes back an invitation of this call, or else the two could still meet in the wrong room. Whoever accepted it
    /// already stays. Not everyone may do this, and the call has failed anyway.
    async fn take_back_invitation(&self, room_id: &RoomId, user_id: &UserId) {
        let request = get_state_event_for_key::v3::Request::new(
            room_id.to_owned(),
            StateEventType::RoomMember,
            user_id.to_string(),
        );
        let is_invited = self.client.send(request).await.is_ok_and(|answer| {
            serde_json::from_str::<Value>(answer.event_or_content.get())
                .is_ok_and(|content| content["membership"] == "invite")
        });
        if is_invited && let Some(room) = self.client.get_room(room_id) {
            let _ = room.kick_user(user_id, None).await;
        }
    }

    /// Checks a room, and waits until this device knows enough of it to send. Only a room that is right gets a new
    /// invitation, which `invites` tells, also when this fails afterwards.
    async fn ready(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        invite_again: bool,
        invites: &mut bool,
    ) -> Result<()> {
        match self.inspect(room_id, user_id).await?.peer {
            Some(membership) if is_active(&membership) => {}
            Some(MembershipState::Leave) if invite_again => {
                let room = self.client.get_room(room_id);
                *invites = true;
                room.ok_or(BridgeError::UnknownRoom)?
                    .invite_user_by_id(user_id)
                    .await
                    .map_err(|error| match error.client_api_error_kind() {
                        Some(ErrorKind::Forbidden) => BridgeError::PeerNotInRoom,
                        _ => sdk(error),
                    })?;
            }
            _ => return Err(BridgeError::PeerNotInRoom),
        }
        self.arrival(room_id, user_id).await
    }

    /// Waits until the store has what the SDK goes by when it encrypts for the other person.
    async fn arrival(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        let mut updates = self.client.subscribe_to_all_room_updates();
        let arrived = async {
            loop {
                if let Some(room) = self.client.get_room(room_id)
                    && room.state() == RoomState::Joined
                    && room.encryption_state().is_encrypted()
                    && gets_keys(&room, user_id).await?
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
            .unwrap_or(Err(BridgeError::SyncTimeout))
    }

    /// What the homeserver says of a room now, or why it is not one of only these two people. The store can be behind,
    /// and a device that just joined knows only what the invitation told.
    async fn inspect(&self, room_id: &RoomId, user_id: &UserId) -> Result<Found> {
        let request = get_state_events::v3::Request::new(room_id.to_owned());
        let answer = self.client.send(request).await.map_err(sdk)?;
        let own_id = self.client.user_id().ok_or(BridgeError::NotVerified)?;
        let (mut own, mut peer, mut others) = (None, None, false);
        let (mut creator, mut encrypted, mut levels) = (None, false, Value::Null);
        // What holds in a room that does not say.
        let (mut join_rule, mut visibility) = (JoinRule::Invite, HistoryVisibility::Shared);
        for event in answer.room_state {
            let mut event: Value = serde_json::from_str(event.json().get()).map_err(sdk)?;
            let content = event["content"].take();
            match (text(&event, "type"), text(&event, "state_key")) {
                ("m.room.member", id) => {
                    let membership = MembershipState::from(text(&content, "membership"));
                    if id == own_id.as_str() {
                        own = Some(membership);
                    } else if id == user_id.as_str() {
                        peer = Some(membership);
                    } else {
                        others |= is_active(&membership);
                    }
                }
                ("m.room.create", "") => creator = Some(text(&event, "sender").to_owned()),
                ("m.room.encryption", "") => encrypted = content["algorithm"].is_string(),
                ("m.room.history_visibility", "") => {
                    visibility = text(&content, "history_visibility").into();
                }
                ("m.room.join_rules", "") => {
                    join_rule = serde_json::from_value(content).map_err(sdk)?;
                }
                ("m.room.power_levels", "") => levels = content,
                _ => {}
            }
        }
        if own != Some(MembershipState::Join) {
            return Err(BridgeError::NotJoined);
        }
        let readable = match visibility {
            HistoryVisibility::Shared | HistoryVisibility::Invited => true,
            // The SDK gives the keys only to those who joined, and an invited person never gets them later.
            HistoryVisibility::Joined => peer == Some(MembershipState::Join),
            // Anyone can look into the room.
            _ => false,
        };
        if others || join_rule != JoinRule::Invite || !readable {
            return Err(BridgeError::InvalidDirectRoom);
        }
        if !encrypted {
            return Err(BridgeError::RoomNotEncrypted);
        }
        // Someone else's room can say anything, so only the user's own counts.
        let unfinished = creator.as_deref() == Some(own_id.as_str()) && levels[UNFINISHED] == true;
        if let Some(levels) = levels.as_object_mut() {
            levels.remove(UNFINISHED);
        }
        Ok(Found {
            peer,
            unfinished: unfinished.then_some(levels),
        })
    }

    /// Why something did not come: without a sync nobody knows more.
    fn missing(&self, error: BridgeError) -> BridgeError {
        match *self.sync_state().borrow() {
            SyncState::Online => error,
            _ => BridgeError::SyncTimeout,
        }
    }
}

/// A room that can be one of only two people.
struct Found {
    peer: Option<MembershipState>,
    /// The power levels to complete, when this device made the room and the other person has not got theirs yet.
    unfinished: Option<Value>,
}

fn text<'a>(content: &'a Value, field: &str) -> &'a str {
    content[field].as_str().unwrap_or_default()
}

/// Whether nobody can enter without an invitation, by what the invitation tells. It need not tell, so the homeserver is
/// asked after joining.
fn is_private(room: &Room) -> bool {
    matches!(room.join_rule(), None | Some(JoinRule::Invite))
}

fn is_active(membership: &MembershipState) -> bool {
    matches!(membership, MembershipState::Join | MembershipState::Invite)
}

/// Whether the SDK gives someone the keys of what is sent now, by what the store knows.
async fn gets_keys(room: &Room, user_id: &UserId) -> Result<bool> {
    let member = room.get_member_no_sync(user_id).await.map_err(sdk)?;
    Ok(member.is_some_and(|member| match member.membership() {
        MembershipState::Join => true,
        MembershipState::Invite => {
            room.history_visibility_or_default() != HistoryVisibility::Joined
        }
        _ => false,
    }))
}
