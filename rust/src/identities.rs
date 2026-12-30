//! The people of a room who replaced their chat identity: whoever took over their account could have done it, so nothing
//! is sent to them until the user agrees.

use futures_util::{
    StreamExt,
    stream::{self, select},
};
use matrix_sdk::{
    Room, RoomMemberships,
    ruma::{RoomId, UserId, events::room::member::SyncRoomMemberEvent},
};
use matrix_sdk_base::crypto::{IdentityState, RoomIdentityProvider};
use tokio::sync::mpsc;

use crate::{
    BridgeClient,
    error::{BridgeError, Result, sdk},
};

impl BridgeClient {
    /// The members of a room, invited ones too, whose identity is not the one this device knew. `approve_identity` takes
    /// one off, in every room. It needs no network.
    pub async fn changed_identities(&self, room_id: &RoomId) -> Result<Vec<String>> {
        changed_identities(&self.room(room_id)?).await
    }

    /// `changed_identities` of a room, now and after every change, until this client or the receiver is dropped.
    pub async fn identity_changes(
        &self,
        room_id: &RoomId,
    ) -> Result<mpsc::UnboundedReceiver<Vec<String>>> {
        let room = self.room(room_id)?;
        let encryption = self.client.encryption();
        let identities = encryption.user_identities_stream().await.map_err(sdk)?;
        let (joined, members) = mpsc::unbounded_channel();
        let handler =
            self.client
                .add_room_event_handler(room_id, move |_: SyncRoomMemberEvent| async move {
                    let _ = joined.send(());
                });
        let handler = self.client.event_handler_drop_guard(handler);
        let members = stream::unfold((members, handler), |(mut members, handler)| async {
            members.recv().await.map(|()| ((), (members, handler)))
        });
        let changes = select(identities.map(|_| ()).boxed(), members.boxed());
        let mut last = None;
        let told = stream::once(async {})
            .chain(changes)
            .then(move |()| {
                let room = room.clone();
                async move { changed_identities(&room).await }
            })
            .filter_map(move |changed| {
                // Without an answer from the store, the next change asks again.
                let news = changed
                    .ok()
                    .filter(|changed| last.as_ref() != Some(changed));
                if news.is_some() {
                    last.clone_from(&news);
                }
                std::future::ready(news)
            });
        Ok(self.watch(told))
    }

    /// Accepts the identity a person has now, so messages go to them again.
    pub async fn approve_identity(&self, user_id: &UserId) -> Result<()> {
        let encryption = self.client.encryption();
        let identity = encryption
            .get_user_identity(user_id)
            .await
            .map_err(sdk)?
            .ok_or(BridgeError::NoIdentity)?;
        if identity.has_verification_violation() {
            identity.withdraw_verification().await.map_err(sdk)?;
        }
        identity.pin().await.map_err(sdk)
    }
}

pub(crate) async fn changed_identities(room: &Room) -> Result<Vec<String>> {
    let members = room
        .members_no_sync(RoomMemberships::ACTIVE)
        .await
        .map_err(sdk)?;
    let mut changed = Vec::new();
    for member in members {
        if member.user_id() == room.own_user_id() {
            continue;
        }
        if has_changed_identity(room, member.user_id()).await {
            changed.push(member.user_id().to_string());
        }
    }
    changed.sort();
    Ok(changed)
}

pub(crate) async fn has_changed_identity(room: &Room, user_id: &UserId) -> bool {
    room.user_identity(user_id).await.is_some_and(|identity| {
        matches!(
            room.state_of(&identity),
            IdentityState::PinViolation | IdentityState::VerificationViolation
        )
    })
}
