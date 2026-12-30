//! Conversations of several people: starting one, who is in it, and what they may do.
//!
//! What changes who is in a room answers once a sync told this device of it, as only then do the keys of the next message
//! go to the right people. When none does in time it answers all the same, as the homeserver has done it, and what is sent
//! in the room waits until a sync did.

use std::{sync::Arc, time::Duration};

use matrix_sdk::{
    Client, RoomState,
    config::RequestConfig,
    ruma::{
        OwnedRoomId, OwnedUserId, RoomId, UserId,
        api::{
            client::{
                membership::{
                    invite_user::v3 as invite_user, kick_user::v3 as kick_user,
                    leave_room::v3 as leave_room,
                },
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
use tokio::{
    sync::{Mutex, broadcast::error::RecvError, oneshot, watch},
    time::{sleep, timeout},
};

use crate::{
    BridgeClient, SyncState,
    actions::soon,
    client::Syncs,
    error::{BridgeError, Result, sdk},
    sending::ClosedQueue,
};

/// How long a change waits for the sync that tells of it.
const ECHO_TIMEOUT: Duration = Duration::from_secs(15);
/// The homeserver writes an event for everyone invited before it answers.
const CREATE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a room the user left stays after the homeserver could not be asked to forget it.
const FORGET_AGAIN: Duration = Duration::from_secs(60);
/// In the store, with the ID of a room: the user left it, and it is still to be forgotten.
const FORGETTING: &str = "matrix_bridge.forgetting.";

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
        let told = async {
            let mut updates = self.client.subscribe_to_all_room_updates();
            while !knows(&self.client, &room_id, &user_ids, |membership| {
                membership.is_some()
            })
            .await?
            {
                if let Err(RecvError::Closed) = updates.recv().await {
                    return Err(BridgeError::UnknownRoom);
                }
            }
            Ok(())
        };
        // Before a sync brings the room, nothing can be sent in it.
        timeout(ECHO_TIMEOUT, told).await.unwrap_or(Ok(()))?;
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
        let asked = ask_in(self.client.clone(), room_id.to_owned(), user_id.to_owned());
        self.change_membership(room_id, user_id, true, asked).await
    }

    /// Removes someone from the room, or takes their invitation back. Someone who is not in it stays so.
    pub async fn remove(&self, room_id: &RoomId, user_id: &UserId) -> Result<()> {
        let request = kick_user::Request::new(room_id.to_owned(), user_id.to_owned());
        let client = self.client.clone();
        let asked = async move {
            let sent = client.send(request).with_request_config(soon()).await;
            sent.map(|_| ())
        };
        self.change_membership(room_id, user_id, false, asked).await
    }

    /// Asks the homeserver to let someone in or out. From before that until a sync told this device, nothing is encrypted
    /// for the room, also when this future is dropped or the answer is lost: the keys would go by who was in it before.
    pub(crate) async fn change_membership(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        is_in: bool,
        asked: impl Future<Output = matrix_sdk::HttpResult<()>> + Send + 'static,
    ) -> Result<()> {
        let room = self.room(room_id)?;
        let closed = ClosedQueue::new(self, room).await;
        // The store can say so because it has not heard yet, and then only a whole sync tells that it has.
        let says_so = has(&self.client, room_id, &[user_id.to_owned()], is_in).await?;
        if says_so && is_member(&self.client, room_id, user_id).await? == is_in {
            return Ok(());
        }
        self.hold_until_told(closed, room_id, user_id, is_in, says_so, asked)
            .await
    }

    /// Replaces the membership event of someone, as `set_room_state` is asked to: also one that lets nobody in or out, as
    /// a ban of someone who left, or another name.
    pub(crate) async fn set_member(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
        request: send_state_event::v3::Request,
        is_in: bool,
    ) -> Result<()> {
        let room = self.room(room_id)?;
        let closed = ClosedQueue::new(self, room).await;
        let client = self.client.clone();
        let asked = async move {
            let sent = client.send(request).with_request_config(soon()).await;
            sent.map(|_| ())
        };
        let says_so = has(&self.client, room_id, &[user_id.to_owned()], is_in).await?;
        if says_so && is_member(&self.client, room_id, user_id).await? == is_in {
            return asked.await.map_err(sdk);
        }
        self.hold_until_told(closed, room_id, user_id, is_in, says_so, asked)
            .await
    }

    async fn hold_until_told(
        &self,
        closed: ClosedQueue,
        room_id: &RoomId,
        user_id: &UserId,
        is_in: bool,
        says_so: bool,
        asked: impl Future<Output = matrix_sdk::HttpResult<()>> + Send + 'static,
    ) -> Result<()> {
        let (client, syncs) = (self.client.clone(), self.syncs.subscribe());
        let (room_id, user_ids) = (room_id.to_owned(), [user_id.to_owned()]);
        let (answer, answered) = oneshot::channel();
        let (tell, told) = oneshot::channel();
        let changing = self.changing_members.clone();
        self.run(async move {
            let asked = async {
                // Keys of the history go out by who is in the room.
                let _changing = changing.lock().await;
                asked.await
            };
            let result = match asked.await {
                Err(error) if error.client_api_error_kind().is_some() => {
                    // Perhaps an attempt before did it, and its answer was lost.
                    let is_done = is_member(&client, &room_id, &user_ids[0]).await;
                    if !is_done.is_ok_and(|is_member| is_member == is_in) {
                        let _ = answer.send(Err(sdk(error)));
                        return;
                    }
                    Ok(())
                }
                asked => asked.map_err(sdk),
            };
            let _ = answer.send(result);
            tokio::select! {
                () = next_sync(syncs) => {}
                Ok(()) = echo(&client, &room_id, &user_ids, is_in), if !says_so => {}
            }
            closed.open().await;
            let _ = tell.send(());
        });
        answered.await.map_err(sdk)??;
        let _ = timeout(ECHO_TIMEOUT, told).await;
        Ok(())
    }

    /// Leaves a room, or declines an invitation, and drops what the store has of it: at once, or when the homeserver could
    /// not be asked to forget it as soon as it can, also after the app was closed. Only this room, not those it replaced.
    /// Calling it again after an error is fine.
    pub async fn leave(&self, room_id: &RoomId) -> Result<()> {
        let room = self.room(room_id)?;
        let store = self.client.state_store();
        store
            .set_custom_value_no_read(&forgetting(room_id), vec![1])
            .await
            .map_err(sdk)?;
        // Someone may have invited the user again, and no sync told yet: then the store says that they left.
        let was_out = room.state() == RoomState::Left;
        // The SDK's own way leaves every room before this one too.
        let request = leave_room::Request::new(room_id.to_owned());
        let left = self.client.send(request).with_request_config(soon()).await;
        let mut refused = None;
        match left {
            Ok(_) if was_out => {
                // A sync under way can still bring that invitation, and once the room is forgotten none takes it back.
                let _ = timeout(ECHO_TIMEOUT, next_sync(self.syncs.subscribe())).await;
            }
            Ok(_) => {}
            // Whoever is not in the room any more may not leave it, but someone in it can be refused too.
            Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::Forbidden)) => {
                match is_member(&self.client, room_id, &self.user_id()?).await {
                    Ok(true) => {
                        let _ = store.remove_custom_value(&forgetting(room_id)).await;
                        return Err(sdk(error));
                    }
                    Ok(false) if room.state() == RoomState::Joined => {}
                    // Someone who is only invited may not be told, but a sync tells when they are out.
                    _ => refused = Some(error),
                }
            }
            Err(error) => return Err(sdk(error)),
        }
        // `keep_forgetting` goes on with what does not succeed here.
        let forgotten = async {
            let mut updates = self.client.subscribe_to_all_room_updates();
            while room.state() != RoomState::Left {
                if let Err(RecvError::Closed) = updates.recv().await {
                    return;
                }
            }
            forget(&self.client, &self.forgetting, room_id).await;
        };
        let _ = timeout(ECHO_TIMEOUT, forgotten).await;
        match refused {
            Some(error) if room.state() != RoomState::Left => Err(sdk(error)),
            _ => Ok(()),
        }
    }

    /// Changes the power levels of a room, as the homeserver has them now: an object in `changes` goes into the one that
    /// is there, null removes, and anything else replaces.
    pub async fn change_power_levels(&self, room_id: &RoomId, changes: &Value) -> Result<()> {
        let before = state_now(&self.client, room_id, StateEventType::RoomPowerLevels, "")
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
}

/// Asks for an invitation alone; the SDK's own way shares the history first.
pub(crate) async fn ask_in(
    client: Client,
    room_id: OwnedRoomId,
    user_id: OwnedUserId,
) -> matrix_sdk::HttpResult<()> {
    let user = invite_user::InviteUserId::new(user_id);
    let recipient = invite_user::InvitationRecipient::UserId(user);
    let request = invite_user::Request::new(room_id, recipient);
    let sent = client.send(request).with_request_config(soon()).await;
    sent.map(|_| ())
}

/// Forgets the rooms the user left while the homeserver could not be asked, once it can.
pub(crate) async fn keep_forgetting(
    client: Client,
    lock: Arc<Mutex<()>>,
    mut sync_state: watch::Receiver<SyncState>,
) {
    let mut updates = client.subscribe_to_all_room_updates();
    loop {
        let is_online = *sync_state.borrow_and_update() == SyncState::Online;
        let mut is_done = true;
        if is_online {
            for room in client.left_rooms() {
                is_done &= forget(&client, &lock, room.room_id()).await;
            }
        }
        // One for all of the loop: with one for each turn, a busy room would put it off for ever.
        let again = sleep(FORGET_AGAIN);
        tokio::pin!(again);
        loop {
            tokio::select! {
                changed = sync_state.changed() => match changed {
                    Ok(()) => break,
                    Err(_) => return,
                },
                update = updates.recv() => match update {
                    Ok(update) if update.left.is_empty() => {}
                    Err(RecvError::Closed) => return,
                    _ => break,
                },
                () = &mut again, if !is_done => break,
            }
        }
    }
}

/// Drops what the homeserver and the store have of a room the user left with `leave`. False when that is still to be done.
async fn forget(client: &Client, lock: &Mutex<()>, room_id: &RoomId) -> bool {
    // One at a time: the homeserver refuses to forget a room twice.
    let _one = lock.lock().await;
    let (store, key) = (client.state_store(), forgetting(room_id));
    match store.get_custom_value(&key).await {
        Ok(Some(_)) => {}
        Ok(None) => return true,
        Err(_) => return false,
    }
    if let Some(room) = client.get_room(room_id)
        && room.forget().await.is_err()
    {
        return false;
    }
    store.remove_custom_value(&key).await.is_ok()
}

fn forgetting(room_id: &RoomId) -> Vec<u8> {
    format!("{FORGETTING}{room_id}").into_bytes()
}

/// Waits for a sync that began after this was called, and is through: it brings everything there was until now.
async fn next_sync(mut syncs: watch::Receiver<Syncs>) {
    let begun = syncs.borrow().begun;
    if syncs.wait_for(|syncs| syncs.done > begun).await.is_err() {
        // The client is closing.
        std::future::pending().await
    }
}

/// The content of a state event as the homeserver has it now: the store can be behind.
pub(crate) async fn state_now(
    client: &Client,
    room_id: &RoomId,
    event_type: StateEventType,
    state_key: &str,
) -> Result<Option<Value>> {
    let request = get_state_event_for_key::v3::Request::new(
        room_id.to_owned(),
        event_type,
        state_key.to_owned(),
    );
    match client.send(request).with_request_config(soon()).await {
        Ok(answer) => serde_json::from_str(answer.event_or_content.get())
            .map(Some)
            .map_err(sdk),
        Err(error) if matches!(error.client_api_error_kind(), Some(ErrorKind::NotFound)) => {
            Ok(None)
        }
        Err(error) => Err(sdk(error)),
    }
}

/// Whether someone is in the room or invited, as the homeserver has it now.
pub(crate) async fn is_member(client: &Client, room_id: &RoomId, user_id: &UserId) -> Result<bool> {
    let member = state_now(
        client,
        room_id,
        StateEventType::RoomMember,
        user_id.as_str(),
    )
    .await?;
    let membership = member
        .as_ref()
        .and_then(|content| content["membership"].as_str())
        .map(MembershipState::from);
    Ok(is_active(membership.as_ref()))
}

/// Waits until the store knows that they are in the room, or not.
async fn echo(
    client: &Client,
    room_id: &RoomId,
    user_ids: &[OwnedUserId],
    is_in: bool,
) -> Result<()> {
    let mut updates = client.subscribe_to_all_room_updates();
    while !has(client, room_id, user_ids, is_in).await? {
        if let Err(RecvError::Closed) = updates.recv().await {
            return Err(BridgeError::UnknownRoom);
        }
    }
    Ok(())
}

async fn has(
    client: &Client,
    room_id: &RoomId,
    user_ids: &[OwnedUserId],
    is_in: bool,
) -> Result<bool> {
    let is_done: fn(Option<&MembershipState>) -> bool = if is_in {
        is_active
    } else {
        |membership| !is_active(membership)
    };
    knows(client, room_id, user_ids, is_done).await
}

/// Whether the store has the room with these memberships.
async fn knows(
    client: &Client,
    room_id: &RoomId,
    user_ids: &[OwnedUserId],
    is_done: fn(Option<&MembershipState>) -> bool,
) -> Result<bool> {
    let Some(room) = client.get_room(room_id) else {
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

pub(crate) fn is_active(membership: Option<&MembershipState>) -> bool {
    matches!(
        membership,
        Some(MembershipState::Join | MembershipState::Invite)
    )
}

fn merge(value: &mut Value, changes: &Value) {
    let Value::Object(changes) = changes else {
        *value = changes.clone();
        return;
    };
    if !value.is_object() {
        *value = Value::Object(Default::default());
    }
    let Value::Object(value) = value else { return };
    for (key, change) in changes {
        if change.is_null() {
            value.remove(key);
        } else {
            merge(value.entry(key).or_insert(Value::Null), change);
        }
    }
}
