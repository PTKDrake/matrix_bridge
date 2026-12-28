mod support;

use std::time::Duration;

use matrix_bridge::{
    BridgeClient, BridgeError,
    matrix_sdk::{
        RoomMemberships, RoomState,
        ruma::{
            OwnedRoomId, RoomAliasId, RoomId,
            api::client::room::create_room::v3::{Request as CreateRoom, RoomPreset},
            events::{
                InitialStateEvent,
                room::{
                    encryption::RoomEncryptionEventContent,
                    history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
                    join_rules::{JoinRule, RoomJoinRulesEventContent},
                },
            },
            int,
            serde::Raw,
        },
    },
};
use serde_json::json;
use support::{Homeserver, eventually, reads};

async fn open(
    client: &BridgeClient,
    other: &BridgeClient,
    alias: &str,
) -> matrix_bridge::Result<OwnedRoomId> {
    open_or(client, other, alias, false).await
}

async fn open_or(
    client: &BridgeClient,
    other: &BridgeClient,
    alias: &str,
    invite_again: bool,
) -> matrix_bridge::Result<OwnedRoomId> {
    let other = other.sdk().user_id().unwrap();
    client
        .open_direct_room(
            other,
            alias,
            &json!({ "events": { "m.room.pinned_events": 0 } }),
            invite_again,
        )
        .await
}

async fn accept(client: &BridgeClient, room_id: &OwnedRoomId) {
    eventually("the invitation arrives", || async {
        client.invitations().contains(room_id)
    })
    .await;
    client.join(room_id).await.unwrap();
}

async fn people<const N: usize>(server: &Homeserver, names: [&str; N]) -> [BridgeClient; N] {
    let mut devices = Vec::new();
    for name in names {
        let device = server.device(name, &name.to_uppercase()).await;
        device.create_identity().await.unwrap();
        devices.push(device);
    }
    devices.try_into().ok().unwrap()
}

/// An encrypted room as anyone can make it, with an alias that is meant for others.
async fn squat(owner: &BridgeClient, alias: &str, preset: RoomPreset) -> OwnedRoomId {
    let mut request = CreateRoom::new();
    request.preset = Some(preset);
    request.room_alias_name = Some(alias.to_owned());
    let encryption = InitialStateEvent::with_empty_state_key(
        RoomEncryptionEventContent::with_recommended_defaults(),
    );
    request.initial_state = vec![Raw::new(&encryption).unwrap().cast_unchecked()];
    let room = owner.sdk().create_room(request).await.unwrap();
    room.room_id().to_owned()
}

async fn ask(owner: &BridgeClient, other: &BridgeClient, room_id: &RoomId) {
    let room = owner.sdk().get_room(room_id).unwrap();
    let user_id = other.sdk().user_id().unwrap();
    room.invite_user_by_id(user_id).await.unwrap();
    eventually("the invitation arrives", || async {
        other.invitations().iter().any(|id| id == room_id)
    })
    .await;
}

fn state(client: &BridgeClient, room_id: &RoomId) -> Option<RoomState> {
    client.sdk().get_room(room_id).map(|room| room.state())
}

/// How many people a device sees in a room.
async fn sees(client: &BridgeClient, room_id: &RoomId, people: usize) {
    eventually("the people of the room are known", || async {
        let room = client.sdk().get_room(room_id).unwrap();
        let members = room.members_no_sync(RoomMemberships::ACTIVE).await;
        members.unwrap().len() == people
    })
    .await;
}

async fn has_power(client: &BridgeClient, other: &BridgeClient, room_id: &RoomId) {
    let other = other.sdk().user_id().unwrap().as_str();
    eventually("the other person has the power", || async {
        let levels = client.room_state(room_id, "m.room.power_levels").await;
        levels.unwrap().unwrap()["users"][other] == 100
    })
    .await;
}

fn is_invalid(answer: matrix_bridge::Result<OwnedRoomId>) -> bool {
    matches!(answer, Err(BridgeError::InvalidDirectRoom))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_with_someone_else_in_it_is_refused() {
    let server = Homeserver::start().await;
    let [an, binh, chi] = people(&server, ["an", "binh", "chi"]).await;
    let room_id = squat(&chi, "dm_an_binh", RoomPreset::PrivateChat).await;
    ask(&chi, &binh, &room_id).await;
    binh.join(&room_id).await.unwrap();
    // The invitation is from the right person, so only the room itself can tell.
    eventually("Binh is in the room", || async {
        state(&binh, &room_id) == Some(RoomState::Joined)
    })
    .await;
    sees(&binh, &room_id, 2).await;
    ask(&binh, &an, &room_id).await;
    assert!(is_invalid(open(&an, &binh, "dm_an_binh").await));
    assert_ne!(state(&an, &room_id), Some(RoomState::Joined));

    // Nobody leaves a room that they were in before.
    sees(&binh, &room_id, 2).await;
    assert!(is_invalid(open(&binh, &an, "dm_an_binh").await));
    assert_eq!(state(&binh, &room_id), Some(RoomState::Joined));

    // A room that was theirs alone, and got someone else later.
    let own = open(&an, &chi, "dm_an_chi").await.unwrap();
    accept(&chi, &own).await;
    sees(&an, &own, 2).await;
    ask(&an, &binh, &own).await;
    sees(&an, &own, 3).await;
    assert!(is_invalid(open(&an, &chi, "dm_an_chi").await));
    assert_eq!(state(&an, &own), Some(RoomState::Joined));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_of_the_wrong_people_is_not_entered() {
    let server = Homeserver::start().await;
    let [an, binh, chi] = people(&server, ["an", "binh", "chi"]).await;
    let room_id = squat(&chi, "dm_an_binh", RoomPreset::PrivateChat).await;
    ask(&chi, &an, &room_id).await;
    assert!(is_invalid(open(&an, &binh, "dm_an_binh").await));
    assert_eq!(state(&an, &room_id), Some(RoomState::Invited));

    let room_id = squat(&binh, "dm_an_binh2", RoomPreset::PublicChat).await;
    ask(&binh, &an, &room_id).await;
    assert!(is_invalid(open(&an, &binh, "dm_an_binh2").await));
    assert_eq!(state(&an, &room_id), Some(RoomState::Invited));

    assert!(is_invalid(open(&an, &an, "dm_an_an").await));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_goes_on_after_the_other_person_declined() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    eventually("the invitation arrives", || async {
        binh.invitations().contains(&room_id)
    })
    .await;
    let room = binh.sdk().get_room(&room_id).unwrap();
    room.leave().await.unwrap();
    sees(&an, &room_id, 1).await;

    // Both are told why it does not open, one of them at once.
    let answer = tokio::time::timeout(Duration::from_secs(5), open(&an, &binh, "dm_an_binh"));
    assert!(matches!(
        answer.await.unwrap(),
        Err(BridgeError::PeerNotInRoom)
    ));
    assert!(matches!(
        open(&binh, &an, "dm_an_binh").await,
        Err(BridgeError::NotJoined)
    ));

    let again = open_or(&an, &binh, "dm_an_binh", true).await.unwrap();
    assert_eq!(again, room_id);
    let message = an.send_text(&room_id, "chào lại").await.unwrap();
    assert_eq!(open(&binh, &an, "dm_an_binh").await.unwrap(), room_id);
    reads(&binh, &room_id, &message, "chào lại").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_that_lost_its_alias_is_given_up() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let alias = RoomAliasId::parse("#dm_an_binh:bridge.test").unwrap();
    let (opened, lost) = tokio::join!(open(&an, &binh, "dm_an_binh"), async {
        let mut room_id = None;
        while room_id.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
            room_id = an.sdk().resolve_room_alias(&alias).await.ok();
        }
        an.sdk().remove_room_alias(&alias).await.unwrap();
        room_id.unwrap().room_id
    });
    assert!(matches!(opened, Err(BridgeError::UnknownRoom)));
    assert_eq!(state(&an, &lost), Some(RoomState::Left));
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    assert_ne!(room_id, lost);
    eventually("only the invitation to the second is left", || async {
        binh.invitations() == [room_id.clone()]
    })
    .await;
    assert_eq!(open(&an, &binh, "dm_an_binh").await.unwrap(), room_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_message_is_read_every_time() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    for round in 0..5 {
        let other = server
            .device(&format!("binh{round}"), &format!("PHONE{round}"))
            .await;
        other.create_identity().await.unwrap();
        let alias = format!("dm_an_binh{round}");
        let room_id = open(&an, &other, &alias).await.unwrap();
        let first = an.send_text(&room_id, "chào").await.unwrap();
        accept(&other, &room_id).await;
        reads(&other, &room_id, &first, "chào").await;
        assert_eq!(open(&an, &other, &alias).await.unwrap(), room_id);
        assert_eq!(
            an.room_state(&room_id, "m.room.power_levels")
                .await
                .unwrap()
                .unwrap()["events"]["m.room.pinned_events"],
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_people_who_start_at_once_get_one_room() {
    let server = Homeserver::start().await;
    for round in 0..5 {
        let (an, binh) = (
            server
                .device(&format!("an{round}"), &format!("AN{round}"))
                .await,
            server
                .device(&format!("binh{round}"), &format!("BINH{round}"))
                .await,
        );
        let alias = format!("dm_an{round}_binh{round}");
        assert!(matches!(
            open(&an, &binh, &alias).await,
            Err(BridgeError::NotVerified)
        ));
        an.create_identity().await.unwrap();
        binh.create_identity().await.unwrap();
        let (one, two) = tokio::join!(open(&an, &binh, &alias), open(&binh, &an, &alias));
        let room_id = one.unwrap();
        assert_eq!(two.unwrap(), room_id);
        let (from_an, from_binh) = tokio::join!(
            an.send_text(&room_id, "từ an"),
            binh.send_text(&room_id, "từ bình")
        );
        reads(&binh, &room_id, &from_an.unwrap(), "từ an").await;
        reads(&an, &room_id, &from_binh.unwrap(), "từ bình").await;
        eventually("no invitation is left over", || async {
            an.invitations().is_empty() && binh.invitations().is_empty()
        })
        .await;
        // The one who made the room has all the power; the other gets as much as such a room can give.
        let creators = an.sdk().get_room(&room_id).unwrap().creators().unwrap();
        let is_an = creators[0] == an.sdk().user_id().unwrap();
        let (maker, other) = if is_an { (&an, &binh) } else { (&binh, &an) };
        has_power(maker, other, &room_id).await;
        eventually("they share no other room", || async {
            let mut rooms = an.sdk().joined_rooms().into_iter();
            rooms.all(|room| {
                room.room_id() == room_id
                    || binh
                        .sdk()
                        .get_room(room.room_id())
                        .is_none_or(|other| other.state() != RoomState::Joined)
            })
        })
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_opened_to_everyone_is_refused_before_a_sync_tells() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    accept(&binh, &room_id).await;
    assert_eq!(open(&binh, &an, "dm_an_binh").await.unwrap(), room_id);
    binh.stop_sync().await;
    let room = an.sdk().get_room(&room_id).unwrap();
    room.send_state_event(RoomJoinRulesEventContent::new(JoinRule::Public))
        .await
        .unwrap();
    assert!(is_invalid(open(&binh, &an, "dm_an_binh").await));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_an_invited_person_could_not_read_is_refused() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let room_id = squat(&an, "dm_an_binh", RoomPreset::PrivateChat).await;
    let room = an.sdk().get_room(&room_id).unwrap();
    room.send_state_event(RoomHistoryVisibilityEventContent::new(
        HistoryVisibility::Joined,
    ))
    .await
    .unwrap();
    ask(&an, &binh, &room_id).await;
    assert!(is_invalid(open(&an, &binh, "dm_an_binh").await));

    // Once they are in it, they get the keys.
    binh.join(&room_id).await.unwrap();
    assert_eq!(open(&an, &binh, "dm_an_binh").await.unwrap(), room_id);
    let message = an.send_text(&room_id, "chào").await.unwrap();
    reads(&binh, &room_id, &message, "chào").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_is_invited_again_to_a_wrong_room() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let room_id = squat(&an, "dm_an_binh", RoomPreset::PublicChat).await;
    ask(&an, &binh, &room_id).await;
    let invited = binh.sdk().get_room(&room_id).unwrap();
    invited.leave().await.unwrap();
    assert!(is_invalid(open_or(&an, &binh, "dm_an_binh", true).await));
    // An invitation to the wrong room would come before this one.
    let marker = squat(&an, "marker", RoomPreset::PrivateChat).await;
    ask(&an, &binh, &marker).await;
    assert_eq!(binh.invitations(), [marker]);
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_stays_in_a_room_the_other_person_left() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    eventually("the invitation arrives", || async {
        binh.invitations().contains(&room_id)
    })
    .await;
    let room = an.sdk().get_room(&room_id).unwrap();
    room.leave().await.unwrap();
    assert!(matches!(
        open(&binh, &an, "dm_an_binh").await,
        Err(BridgeError::PeerNotInRoom)
    ));
    assert_eq!(state(&binh, &room_id), Some(RoomState::Left));

    // The alias no longer leads to it, so they can start anew.
    let again = open(&binh, &an, "dm_an_binh").await.unwrap();
    assert_ne!(again, room_id);
    assert_eq!(open(&an, &binh, "dm_an_binh").await.unwrap(), again);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_whose_making_was_interrupted_is_finished_once() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    tokio::select! {
        _ = open(&an, &binh, "dm_an_binh") => panic!("it was not interrupted"),
        () = eventually("the invitation arrives", || async { !binh.invitations().is_empty() }) => {}
    }
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    assert_eq!(binh.invitations(), std::slice::from_ref(&room_id));
    has_power(&an, &binh, &room_id).await;

    // Power that was taken away later stays away.
    let peer = binh.sdk().user_id().unwrap();
    let room = an.sdk().get_room(&room_id).unwrap();
    room.update_power_levels(vec![(peer, int!(0))])
        .await
        .unwrap();
    assert_eq!(open(&an, &binh, "dm_an_binh").await.unwrap(), room_id);
    eventually("the power is gone", || async {
        room.power_levels().await.unwrap().for_user(peer) == int!(0)
    })
    .await;

    // Nor does anyone get power in a room that was made another way.
    let other = squat(&an, "dm_an_binh2", RoomPreset::PrivateChat).await;
    ask(&an, &binh, &other).await;
    assert_eq!(open(&an, &binh, "dm_an_binh2").await.unwrap(), other);
    let room = an.sdk().get_room(&other).unwrap();
    assert_eq!(room.power_levels().await.unwrap().for_user(peer), int!(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn someone_who_declines_while_the_alias_settles_is_noticed() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let (opened, room_id) = tokio::join!(open(&an, &binh, "dm_an_binh"), async {
        eventually("the invitation arrives", || async {
            !binh.invitations().is_empty()
        })
        .await;
        // The room is ready by now, and only the alias is waited for.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let room_id = binh.invitations().remove(0);
        let room = binh.sdk().get_room(&room_id).unwrap();
        room.leave().await.unwrap();
        room_id
    });
    assert!(matches!(opened, Err(BridgeError::PeerNotInRoom)));
    let levels = an.room_state(&room_id, "m.room.power_levels").await;
    let peer = binh.sdk().user_id().unwrap().as_str();
    assert!(levels.unwrap().unwrap()["users"].get(peer).is_none());

    let again = open_or(&an, &binh, "dm_an_binh", true).await.unwrap();
    assert_eq!(again, room_id);
    has_power(&an, &binh, &room_id).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_that_loses_its_alias_while_it_opens_is_not_the_one() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let alias = RoomAliasId::parse("#dm_an_binh:bridge.test").unwrap();
    let invited = || async {
        eventually("the invitation arrives", || async {
            !binh.invitations().is_empty()
        })
        .await;
    };
    let room_id = open(&an, &binh, "dm_an_binh").await.unwrap();
    invited().await;
    let room = binh.sdk().get_room(&room_id).unwrap();
    room.leave().await.unwrap();
    sees(&an, &room_id, 1).await;

    // Without a sync the call waits.
    an.stop_sync().await;
    let (opened, ()) = tokio::join!(open_or(&an, &binh, "dm_an_binh", true), async {
        invited().await;
        an.sdk().remove_room_alias(&alias).await.unwrap();
        an.start_sync();
    });
    assert!(matches!(opened, Err(BridgeError::UnknownRoom)));
    let next = open(&an, &binh, "dm_an_binh").await.unwrap();
    assert_ne!(next, room_id);
    eventually("only the invitation to the second is left", || async {
        binh.invitations() == [next.clone()]
    })
    .await;
    assert!(binh.join(&room_id).await.is_err());
    assert_eq!(open(&binh, &an, "dm_an_binh").await.unwrap(), next);

    // Someone who accepted in time is not put out.
    let room = binh.sdk().get_room(&next).unwrap();
    room.leave().await.unwrap();
    sees(&an, &next, 1).await;
    an.stop_sync().await;
    let (opened, ()) = tokio::join!(open_or(&an, &binh, "dm_an_binh", true), async {
        accept(&binh, &next).await;
        an.sdk().remove_room_alias(&alias).await.unwrap();
        an.start_sync();
    });
    assert!(matches!(opened, Err(BridgeError::UnknownRoom)));
    sees(&an, &next, 2).await;
    assert_eq!(state(&binh, &next), Some(RoomState::Joined));
}
