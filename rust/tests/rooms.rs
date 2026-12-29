mod support;

use std::{collections::HashMap, sync::Arc, time::Duration};

use matrix_bridge::{
    BridgeClient, LastMessage, Message, RoomSummary, RoomsRequest, SyncState,
    matrix_sdk::{
        AuthSession, Client, SessionMeta, SessionTokens,
        authentication::matrix::MatrixSession,
        config::SyncSettings,
        ruma::{
            EventId, OwnedRoomId, RoomId, UserId,
            api::client::room::create_room::v3::Request as CreateRoom,
            events::{
                GlobalAccountDataEventType, RoomAccountDataEventType,
                room::message::{ReplacementMetadata, RoomMessageEventContent},
            },
            serde::Raw,
        },
    },
};
use serde_json::{Value, json};
use support::{Homeserver, encrypted_room, eventually, invite, reads};
use tokio::sync::Mutex;

const NICKNAME: &str = "test.nickname";
const REMOVED: &str = "test.removed";
const SETTINGS: &str = "test.settings";

/// A PNG of one pixel.
const PICTURE: &[u8] = &[
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 6, 0,
    0, 0, 31, 21, 196, 137, 0, 0, 0, 13, 73, 68, 65, 84, 120, 156, 99, 248, 207, 192, 240, 31, 0,
    5, 0, 1, 255, 137, 153, 61, 29, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];

/// The list as an app has it after applying every update.
#[derive(Default)]
struct List {
    rooms: HashMap<OwnedRoomId, RoomSummary>,
    account_data: HashMap<String, Value>,
    updates: usize,
}

fn list(client: &BridgeClient) -> Arc<Mutex<List>> {
    let mut updates = client.rooms(RoomsRequest {
        state: vec![NICKNAME.to_owned()],
        room_account_data: vec![REMOVED.to_owned()],
        account_data: vec![SETTINGS.to_owned()],
        removed_messages: Some(REMOVED.to_owned()),
    });
    let list = Arc::new(Mutex::new(List::default()));
    let filled = list.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            let mut list = filled.lock().await;
            list.updates += 1;
            for room in update.rooms {
                list.rooms.insert(room.room_id.clone(), room);
            }
            for room_id in update.removed {
                list.rooms.remove(&room_id);
            }
            list.account_data.extend(update.account_data);
        }
    });
    list
}

async fn becomes(
    what: &str,
    list: &Mutex<List>,
    room_id: &RoomId,
    check: impl Fn(&RoomSummary) -> bool,
) {
    for _ in 0..120 {
        if list.lock().await.rooms.get(room_id).is_some_and(&check) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let room = list.lock().await.rooms.get(room_id).cloned();
    panic!("did not happen: {what}; the room is {room:#?}");
}

fn body(room: &RoomSummary) -> Option<&str> {
    match room.last_message.as_ref()?.message.as_ref()? {
        Message::Content(event) => event["content"]["body"].as_str(),
        _ => None,
    }
}

fn last(room: &RoomSummary) -> &LastMessage {
    room.last_message.as_ref().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_list_follows_what_is_said_and_read() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let (an_list, binh_list) = (list(&an), list(&binh));
    let room_id = encrypted_room(&an, &binh).await;
    let an_room = an.sdk().get_room(&room_id).unwrap();
    let binh_room = binh.sdk().get_room(&room_id).unwrap();

    becomes("the new room is listed", &binh_list, &room_id, |room| {
        let ids: Vec<_> = room
            .members
            .iter()
            .map(|member| member.user_id.as_str())
            .collect();
        !room.is_invitation
            && room.last_message.is_none()
            && room.created_at.is_some()
            && ids == ["@an:bridge.test", "@binh:bridge.test"]
            && room
                .members
                .iter()
                .all(|member| member.since.is_some() && !member.is_invited)
            && room.members[0].power_level >= 100
            && room.members[1].power_level == 0
    })
    .await;

    let first = an.send_text(&room_id, "Chào Bình").await.unwrap();
    let second = an.send_text(&room_id, "Họp lúc 3 giờ").await.unwrap();
    becomes("two unread messages", &binh_list, &room_id, |room| {
        body(room) == Some("Họp lúc 3 giờ") && room.unread_count == 2 && !last(room).is_read
    })
    .await;
    becomes(
        "the sender has nothing unread",
        &an_list,
        &room_id,
        |room| {
            body(room) == Some("Họp lúc 3 giờ")
                && room.unread_count == 0
                && last(room).is_read
                && last(room).readers.is_empty()
        },
    )
    .await;

    // An edit changes what is shown, not when it was said, and is nothing new to read.
    let sent_at = last(&binh_list.lock().await.rooms[&room_id]).sent_at;
    let edit = RoomMessageEventContent::text_plain("Họp lúc 4 giờ").make_replacement(
        ReplacementMetadata::new(EventId::parse(&second).unwrap(), None),
    );
    an_room.send(edit).await.unwrap();
    becomes("the edit is applied", &binh_list, &room_id, |room| {
        body(room) == Some("Họp lúc 4 giờ")
            && last(room).event_id == second
            && last(room).sent_at == sent_at
            && room.unread_count == 2
    })
    .await;

    binh.mark_read(&room_id, true).await.unwrap();
    becomes("reading clears the count", &binh_list, &room_id, |room| {
        room.unread_count == 0 && last(room).is_read
    })
    .await;
    assert!(
        last(&an_list.lock().await.rooms[&room_id])
            .readers
            .is_empty()
    );
    binh.mark_unread(&room_id).await.unwrap();
    becomes("the mark of the user", &binh_list, &room_id, |room| {
        room.is_marked_unread && room.unread_count == 0
    })
    .await;
    // Read publicly, it tells the sender.
    binh.mark_read(&room_id, false).await.unwrap();
    becomes("the mark is gone", &binh_list, &room_id, |room| {
        !room.is_marked_unread
    })
    .await;
    becomes("the sender sees who read it", &an_list, &room_id, |room| {
        last(room).readers == ["@binh:bridge.test"]
    })
    .await;

    // What the user removed for themselves is not the last message, for them only.
    set_room_account_data(&binh, &room_id, REMOVED, json!({ "event_ids": [second] })).await;
    becomes(
        "the message before is shown",
        &binh_list,
        &room_id,
        |room| body(room) == Some("Chào Bình") && last(room).event_id == first,
    )
    .await;
    set_room_account_data(&binh, &room_id, REMOVED, json!({ "event_ids": [] })).await;

    an_room
        .redact(&EventId::parse(&second).unwrap(), None, None)
        .await
        .unwrap();
    for list in [&an_list, &binh_list] {
        becomes(
            "a message taken back stays the last",
            list,
            &room_id,
            |room| last(room).event_id == second && last(room).message.is_none(),
        )
        .await;
    }

    an_room
        .send_state_event_raw(NICKNAME, "_@binh:bridge.test", json!({ "nickname": "Bin" }))
        .await
        .unwrap();
    becomes("the state asked for", &binh_list, &room_id, |room| {
        room.state.len() == 1
            && room.state[0].state_key == "_@binh:bridge.test"
            && room.state[0].content["nickname"] == "Bin"
    })
    .await;
    binh.sdk()
        .account()
        .set_account_data_raw(
            GlobalAccountDataEventType::from(SETTINGS),
            Raw::new(&json!({ "on": true })).unwrap().cast_unchecked(),
        )
        .await
        .unwrap();
    eventually("the account data asked for", || async {
        binh_list.lock().await.account_data.get(SETTINGS) == Some(&json!({ "on": true }))
    })
    .await;

    let uploaded = an
        .sdk()
        .media()
        .upload(&"image/png".parse().unwrap(), PICTURE.to_vec(), None)
        .await
        .unwrap();
    an_room
        .set_avatar_url(&uploaded.content_uri, None)
        .await
        .unwrap();
    becomes("the avatar", &binh_list, &room_id, |room| {
        room.avatar_url.as_deref() == Some(uploaded.content_uri.as_str())
    })
    .await;
    let picture = binh
        .thumbnail(uploaded.content_uri.as_str(), 96)
        .await
        .unwrap();
    assert!(!picture.is_empty());

    binh_room.leave().await.unwrap();
    eventually("a room left is gone", || async {
        !binh_list.lock().await.rooms.contains_key(&room_id)
    })
    .await;
}

async fn set_room_account_data(
    client: &BridgeClient,
    room_id: &RoomId,
    event_type: &str,
    content: Value,
) {
    use matrix_bridge::matrix_sdk::ruma::api::client::config::set_room_account_data::v3::Request;
    client
        .sdk()
        .send(Request::new_raw(
            client.sdk().user_id().unwrap().to_owned(),
            room_id.to_owned(),
            RoomAccountDataEventType::from(event_type),
            Raw::new(&content).unwrap().cast_unchecked(),
        ))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_was_away_has_its_list_at_once() {
    let mut server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let session = server.session("binh", "BINH1").await;
    let binh = server.open("BINH1", "store key").await.unwrap();
    binh.restore(session.clone()).await.unwrap();
    assert_eq!(*binh.sync_state().borrow(), SyncState::Waiting);
    binh.start_sync();
    binh.create_identity().await.unwrap();
    let mut state = binh.sync_state();
    state
        .wait_for(|state| *state == SyncState::Online)
        .await
        .unwrap();

    let room_id = encrypted_room(&an, &binh).await;
    let invited = an.sdk().create_room(CreateRoom::new()).await.unwrap();
    invited
        .invite_user_by_id(binh.sdk().user_id().unwrap())
        .await
        .unwrap();
    let binh_list = list(&binh);
    becomes("the invitation", &binh_list, invited.room_id(), |room| {
        room.is_invitation
    })
    .await;

    // More than one sync brings, and then nothing but changes that are no message.
    binh.stop_sync().await;
    assert_eq!(*binh.sync_state().borrow(), SyncState::Waiting);
    for number in 1..=30 {
        an.send_text(&room_id, &format!("Tin {number}"))
            .await
            .unwrap();
    }
    let room = an.sdk().get_room(&room_id).unwrap();
    for number in 1..=25 {
        room.set_room_topic(&format!("Chủ đề {number}"))
            .await
            .unwrap();
    }
    binh.start_sync();
    becomes(
        "the last message is looked for",
        &binh_list,
        &room_id,
        |room| body(room) == Some("Tin 30") && room.unread_count == 30,
    )
    .await;

    // Opened again with no network, the list is what the store has.
    binh.stop_sync().await;
    drop(binh);
    server.stop();
    let again = server.open("BINH1", "store key").await.unwrap();
    again.restore(session).await.unwrap();
    let again_list = list(&again);
    becomes("the stored list", &again_list, &room_id, |room| {
        body(room) == Some("Tin 30") && room.unread_count == 30 && room.members.len() == 2
    })
    .await;
    again.start_sync();
    again
        .sync_state()
        .wait_for(|state| *state == SyncState::Offline)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_this_device_may_not_show_says_so() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    let recovery_key = an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&binh, &an).await;
    let secret = binh.send_text(&room_id, "Bí mật").await.unwrap();
    reads(&an, &room_id, &secret, "Bí mật").await;

    // A new device has no keys until it is verified; then the list shows what was said before.
    let new = server.device("an", "AN2").await;
    let new_list = list(&new);
    becomes("no key yet", &new_list, &room_id, |room| {
        last(room).message == Some(Message::Undecryptable)
            && last(room).sender == "@binh:bridge.test"
    })
    .await;
    new.recover(&recovery_key).await.unwrap();
    becomes("decrypted later", &new_list, &room_id, |room| {
        body(room) == Some("Bí mật")
    })
    .await;

    // What a device nobody signed sends is not shown.
    let session = server.session("an", "AN3").await;
    let rogue = Client::builder()
        .homeserver_url(&server.url)
        .build()
        .await
        .unwrap();
    rogue
        .restore_session(AuthSession::Matrix(MatrixSession {
            meta: SessionMeta {
                user_id: UserId::parse(session.user_id).unwrap(),
                device_id: session.device_id.into(),
            },
            tokens: SessionTokens {
                access_token: session.access_token,
                refresh_token: None,
            },
        }))
        .await
        .unwrap();
    rogue.sync_once(SyncSettings::default()).await.unwrap();
    let room = rogue.get_room(&room_id).unwrap();
    room.send(RoomMessageEventContent::text_plain("Chuyển khoản cho tôi"))
        .await
        .unwrap();
    let binh_list = list(&binh);
    becomes("an unsigned device", &binh_list, &room_id, |room| {
        last(room).sender == "@an:bridge.test"
            && last(room).message == Some(Message::UntrustedDevice)
    })
    .await;

    let third = server.device("chi", "CHI1").await;
    third.create_identity().await.unwrap();
    invite(&binh, &third, &room_id).await;
    becomes("a new member", &binh_list, &room_id, |room| {
        room.members.len() == 3
    })
    .await;
}
