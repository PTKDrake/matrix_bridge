mod support;

use std::{sync::Arc, time::Duration};

use matrix_bridge::{
    BridgeClient, BridgeError, PushRuleKind, RoomSummary, RoomsRequest, SyncState,
    matrix_sdk::{
        RoomMemberships, RoomState,
        ruma::{
            EventId, OwnedUserId, RoomId,
            api::client::room::create_room::v3::Request as CreateRoom, serde::Raw,
        },
    },
};
use serde_json::{Value, json};
use support::{Failure, Homeserver, Proxy, eventually, read, reads};
use tokio::sync::Mutex;

const REQUEST: &str = "test.member_request";

/// A PNG of one pixel.
const PICTURE: &[u8] = &[
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 6, 0,
    0, 0, 31, 21, 196, 137, 0, 0, 0, 13, 73, 68, 65, 84, 120, 156, 99, 248, 207, 192, 240, 31, 0,
    5, 0, 1, 255, 137, 153, 61, 29, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];

async fn people<const N: usize>(server: &Homeserver, names: [&str; N]) -> [BridgeClient; N] {
    let mut devices = Vec::new();
    for name in names {
        let device = server
            .device(name, &format!("{}1", name.to_uppercase()))
            .await;
        device.create_identity().await.unwrap();
        devices.push(device);
    }
    devices.try_into().ok().unwrap()
}

fn id(client: &BridgeClient) -> OwnedUserId {
    client.sdk().user_id().unwrap().to_owned()
}

fn levels() -> Value {
    json!({
        "invite": 0,
        "events": { "m.room.name": 0, "m.room.avatar": 0, "m.room.power_levels": 50, REQUEST: 0 },
    })
}

async fn accept(client: &BridgeClient, room_id: &RoomId) {
    eventually("the invitation arrives", || async {
        client.invitations().iter().any(|id| id == room_id)
    })
    .await;
    client.join(room_id).await.unwrap();
}

/// Who is in the room or invited, by what the store of this device knows at this moment.
async fn active(client: &BridgeClient, room_id: &RoomId) -> Vec<OwnedUserId> {
    let room = client.sdk().get_room(room_id).unwrap();
    let members = room.members_no_sync(RoomMemberships::ACTIVE).await.unwrap();
    let mut ids: Vec<_> = members.iter().map(|m| m.user_id().to_owned()).collect();
    ids.sort();
    ids
}

/// The key a message was sent with.
async fn key_of(client: &BridgeClient, room_id: &RoomId, event_id: &str) -> String {
    let room = client.sdk().get_room(room_id).unwrap();
    let event = room
        .event(&EventId::parse(event_id).unwrap(), None)
        .await
        .unwrap();
    event.kind.session_id().unwrap().to_owned()
}

fn list(client: &BridgeClient) -> Arc<Mutex<Vec<RoomSummary>>> {
    let mut updates = client.rooms(RoomsRequest {
        state: vec!["m.room.power_levels".to_owned(), REQUEST.to_owned()],
        ..Default::default()
    });
    let list = Arc::new(Mutex::new(Vec::<RoomSummary>::new()));
    let filled = list.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            let mut list = filled.lock().await;
            list.retain(|room| {
                !update.removed.contains(&room.room_id)
                    && !update.rooms.iter().any(|new| new.room_id == room.room_id)
            });
            list.extend(update.rooms);
        }
    });
    list
}

async fn becomes(
    what: &str,
    list: &Mutex<Vec<RoomSummary>>,
    check: impl Fn(&[RoomSummary]) -> bool,
) {
    eventually(what, || async { check(&list.lock().await) }).await;
}

fn level(room: &RoomSummary, user_id: &OwnedUserId) -> Option<i64> {
    let member = room
        .members
        .iter()
        .find(|m| m.user_id == user_id.as_str())?;
    Some(member.power_level)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_reads_what_is_sent_while_someone_is_in_it() {
    let server = Homeserver::start().await;
    let [an, binh, chi, dung] = people(&server, ["an", "binh", "chi", "dung"]).await;
    let group = an
        .create_group(Some("Dự án"), vec![id(&binh), id(&chi)], &levels())
        .await
        .unwrap();
    assert_eq!(active(&an, &group).await, [id(&an), id(&binh), id(&chi)]);
    // Sent at once, before anybody accepted.
    let first = an.send_text(&group, "chào cả nhóm").await.unwrap();
    for member in [&binh, &chi] {
        accept(member, &group).await;
        reads(member, &group, &first, "chào cả nhóm").await;
    }

    // Any member adds someone, who reads what comes next and not what was before.
    eventually("the group arrives whole", || async {
        active(&binh, &group).await.len() == 3
    })
    .await;
    binh.invite(&group, &id(&dung)).await.unwrap();
    assert!(active(&binh, &group).await.contains(&id(&dung)));
    let second = binh.send_text(&group, "có Dung rồi").await.unwrap();
    accept(&dung, &group).await;
    reads(&dung, &group, &second, "có Dung rồi").await;
    assert_eq!(read(&dung, &group, &first).await, None);

    // Whoever is removed gets no key of what is sent right after.
    eventually("the owner sees everyone", || async {
        active(&an, &group).await.len() == 4
    })
    .await;
    let third = an.send_text(&group, "còn Chi").await.unwrap();
    let before = key_of(&an, &group, &third).await;
    an.remove(&group, &id(&chi)).await.unwrap();
    assert!(!active(&an, &group).await.contains(&id(&chi)));
    let fourth = an.send_text(&group, "không còn Chi").await.unwrap();
    assert_ne!(key_of(&an, &group, &fourth).await, before);
    reads(&binh, &group, &fourth, "không còn Chi").await;
    reads(&dung, &group, &fourth, "không còn Chi").await;
    assert_eq!(read(&chi, &group, &fourth).await, None);

    // And comes back when they are invited again.
    an.invite(&group, &id(&chi)).await.unwrap();
    accept(&chi, &group).await;
    let fifth = an.send_text(&group, "Chi về").await.unwrap();
    reads(&chi, &group, &fifth, "Chi về").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn power_goes_by_what_the_homeserver_has() {
    let server = Homeserver::start().await;
    let [an, binh, chi] = people(&server, ["an", "binh", "chi"]).await;
    let group = an
        .create_group(None, vec![id(&binh), id(&chi)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    accept(&chi, &group).await;
    let rooms = list(&binh);
    becomes("the group is told", &rooms, |rooms| {
        rooms.len() == 1 && rooms[0].name.is_none() && rooms[0].members.len() == 3
    })
    .await;

    assert!(binh.remove(&group, &id(&chi)).await.is_err());
    let binh_id = id(&binh);
    let admin = json!({ "users": { binh_id.as_str(): 50 } });
    assert!(binh.change_power_levels(&group, &admin).await.is_err());
    an.change_power_levels(&group, &admin).await.unwrap();
    // At once after the first, so the store does not have it yet.
    an.change_power_levels(
        &group,
        &json!({ "invite": 50, "events": { REQUEST: null } }),
    )
    .await
    .unwrap();
    becomes("both changes hold", &rooms, |rooms| {
        let levels = rooms[0]
            .state
            .iter()
            .find(|s| s.event_type == "m.room.power_levels");
        levels.is_some_and(|levels| {
            levels.content["invite"] == 50
                && levels.content["events"].get(REQUEST).is_none()
                && levels.content["events"]["m.room.avatar"] == 0
        }) && level(&rooms[0], &binh_id) == Some(50)
    })
    .await;

    binh.remove(&group, &id(&chi)).await.unwrap();
    assert!(binh.remove(&group, &id(&an)).await.is_err());
    // A member asks for someone with a state key of their own.
    let key = format!("_{}", id(&chi));
    an.change_power_levels(&group, &json!({ "events": { REQUEST: 0 } }))
        .await
        .unwrap();
    // Into an object that is not there, null goes nowhere.
    an.change_power_levels(&group, &json!({ "notifications": null }))
        .await
        .unwrap();
    an.change_power_levels(
        &group,
        &json!({ "notifications": { "room": 50, "test.missing": null } }),
    )
    .await
    .unwrap();
    binh.set_room_state(&group, REQUEST, &key, &json!({ "pending": true }))
        .await
        .unwrap();
    becomes("the request is told", &rooms, |rooms| {
        rooms[0].state.iter().any(|state| {
            state.state_key == key && state.sender == binh_id.as_str() && state.sent_at > 0
        })
    })
    .await;

    let pending = binh.room_state(&group, REQUEST, &key).await.unwrap();
    assert_eq!(pending, Some(json!({ "pending": true })));
    assert_eq!(binh.room_state(&group, REQUEST, "").await.unwrap(), None);

    let address = binh
        .upload_public(PICTURE.to_vec(), "image/png")
        .await
        .unwrap();
    binh.set_room_state(&group, "m.room.avatar", "", &json!({ "url": address }))
        .await
        .unwrap();
    becomes("the picture is told", &rooms, |rooms| {
        rooms[0].avatar_url.as_deref() == Some(address.as_str())
    })
    .await;
    assert!(!an.thumbnail(&address, 64).await.unwrap().is_empty());

    let size = PICTURE.len() as u64;
    // Asked for twice: of the homeserver, then of the store.
    for _ in 0..2 {
        let short = an.download_public(&address, size - 1).await;
        assert!(matches!(short, Err(BridgeError::FileTooLarge)));
        assert_eq!(an.download_public(&address, size).await.unwrap(), PICTURE);
    }
    // What someone decrypted is not handed to who only knows the address, nor the other way round.
    let file = an.upload_encrypted(PICTURE.to_vec()).await.unwrap();
    let encrypted = file["url"].as_str().unwrap();
    let uploaded = binh.download_public(encrypted, 1024).await.unwrap();
    assert_ne!(uploaded, PICTURE);
    for _ in 0..2 {
        assert_eq!(an.download_encrypted(file.clone()).await.unwrap(), PICTURE);
        let public = an.download_public(encrypted, 1024).await.unwrap();
        assert_eq!(public, uploaded);
    }
    let nothing = an.download_public("https://example.org/a.png", size).await;
    assert!(matches!(nothing, Err(BridgeError::BrokenFile)));
    let missing = format!("{address}x");
    assert!(matches!(
        an.download_public(&missing, size).await,
        Err(BridgeError::Sdk(_))
    ));
    assert!(binh.upload_public(PICTURE.to_vec(), "").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_that_is_left_is_gone() {
    let server = Homeserver::start().await;
    let [an, binh, chi] = people(&server, ["an", "binh", "chi"]).await;
    let left = an
        .create_group(Some("Rời"), vec![id(&binh), id(&chi)], &levels())
        .await
        .unwrap();
    let kept = an
        .create_group(Some("Ở lại"), vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &left).await;
    accept(&binh, &kept).await;
    let (own, others) = (list(&binh), list(&chi));
    becomes("both are told", &own, |rooms| rooms.len() == 2).await;
    becomes("the invitation is told", &others, |rooms| rooms.len() == 1).await;

    binh.leave(&left).await.unwrap();
    // One who declines leaves too.
    chi.leave(&left).await.unwrap();
    becomes("the group left is gone", &own, |rooms| {
        rooms.len() == 1 && rooms[0].room_id == kept
    })
    .await;
    becomes("the declined one too", &others, <[_]>::is_empty).await;
    eventually("the owner is alone", || async {
        active(&an, &left).await == [id(&an)]
    })
    .await;

    // Removed by someone else.
    an.remove(&kept, &id(&binh)).await.unwrap();
    becomes("the other one is gone", &own, <[_]>::is_empty).await;

    // Invited again, it is there again, with what is sent now.
    an.invite(&left, &id(&binh)).await.unwrap();
    accept(&binh, &left).await;
    let message = an.send_text(&left, "chào lại").await.unwrap();
    reads(&binh, &left, &message, "chào lại").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_was_done_already_is_no_error() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    an.invite(&group, &id(&binh)).await.unwrap();
    accept(&binh, &group).await;
    an.invite(&group, &id(&binh)).await.unwrap();
    an.remove(&group, &id(&binh)).await.unwrap();
    an.remove(&group, &id(&binh)).await.unwrap();
    let nobody = OwnedUserId::try_from("@nobody:bridge.test").unwrap();
    an.remove(&group, &nobody).await.unwrap();
    // Someone who is not in the room cannot do it, whatever they find there.
    assert!(binh.invite(&group, &id(&binh)).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_is_asked_for_once() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    proxy.fail("/createRoom", Failure::Status("502 Bad Gateway"));
    let levels = levels();
    let created = tokio::time::timeout(
        Duration::from_secs(20),
        an.create_group(Some("Một lần"), vec![], &levels),
    );
    assert!(created.await.unwrap().is_err());
    assert_eq!(proxy.failed.lock().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_verified_device_starts_a_group() {
    let server = Homeserver::start().await;
    let first = server.device("an", "AN1").await;
    first.create_identity().await.unwrap();
    let second = server.device("an", "AN2").await;
    let created = second.create_group(None, vec![], &levels()).await;
    assert!(matches!(created, Err(BridgeError::NotVerified)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_keeps_state_for_the_user_alone() {
    let server = Homeserver::start().await;
    let [an] = people(&server, ["an"]).await;
    let rooms = list(&an);
    let pack = json!({ "type": REQUEST, "state_key": "", "content": { "images": {} } });
    let room_id = an
        .create_state_room("Nhãn dán", "test.pack", vec![pack])
        .await
        .unwrap();
    becomes("the room is told with its state", &rooms, |rooms| {
        rooms.iter().any(|room| {
            room.room_id == room_id
                && room.room_type.as_deref() == Some("test.pack")
                && room.members.len() == 1
                && room
                    .state
                    .iter()
                    .any(|state| state.content == json!({ "images": {} }))
        })
    })
    .await;
    let room = an.sdk().get_room(&room_id).unwrap();
    assert!(!room.latest_encryption_state().await.unwrap().is_encrypted());
}

#[tokio::test(flavor = "multi_thread")]
async fn push_rules_keep_a_group_quiet() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    let rooms = list(&binh);
    let mute = format!("test.mute.{group}");
    let quiet = json!({
        "rule_id": mute,
        "actions": [],
        "conditions": [{ "kind": "event_match", "key": "room_id", "pattern": group }],
    });
    let loud = json!({
        "rule_id": "test.mention",
        "actions": ["notify", { "set_tweak": "highlight", "value": true }],
        "conditions": [{ "kind": "event_property_is", "key": "content.m\\.mentions.room", "value": true }],
    });
    let kind = PushRuleKind::Override;
    binh.set_push_rule(kind, &loud, None).await.unwrap();
    binh.set_push_rule(kind, &quiet, Some("test.mention"))
        .await
        .unwrap();
    binh.set_push_rule(kind, &quiet, Some("test.mention"))
        .await
        .unwrap();
    let only = json!({ "rule_id": group, "actions": [] });
    binh.set_push_rule(PushRuleKind::Room, &only, None)
        .await
        .unwrap();

    let rules = binh
        .fetch_account_data("m.push_rules")
        .await
        .unwrap()
        .unwrap();
    let ids: Vec<_> = rules["global"]["override"].as_array().unwrap()[..3]
        .iter()
        .map(|rule| rule["rule_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [".m.rule.master", "test.mention", mute.as_str()]);
    assert_eq!(
        rules["global"]["override"][1]["conditions"],
        loud["conditions"]
    );
    assert_eq!(rules["global"]["room"][0]["rule_id"], group.as_str());

    eventually("the device goes by them", || async {
        let known = binh.account_data("m.push_rules").await.unwrap();
        known.is_some_and(|known| known["global"]["room"][0]["rule_id"] == group.as_str())
    })
    .await;
    an.send_text(&group, "không báo").await.unwrap();
    becomes("a quiet message counts for nothing", &rooms, |rooms| {
        rooms[0].last_message.is_some() && rooms[0].unread_count == 0
    })
    .await;

    for _ in 0..2 {
        binh.remove_push_rule(kind, &mute).await.unwrap();
        binh.remove_push_rule(PushRuleKind::Room, group.as_str())
            .await
            .unwrap();
    }
    eventually("the device goes by none", || async {
        let known = binh.account_data("m.push_rules").await.unwrap().unwrap();
        known["global"]["room"].as_array().is_none_or(Vec::is_empty)
    })
    .await;
    an.send_text(&group, "có báo").await.unwrap();
    becomes("the next one counts", &rooms, |rooms| {
        rooms[0].unread_count == 1
    })
    .await;
}

/// The last text of the group and the key it came with, as someone in it has them.
async fn last(client: &BridgeClient, room_id: &RoomId) -> (String, String) {
    let room = client.sdk().get_room(room_id).unwrap();
    let mut options = matrix_bridge::matrix_sdk::room::MessagesOptions::backward();
    options.limit = 10u32.into();
    let page = room.messages(options).await.unwrap();
    let message = page
        .chunk
        .iter()
        .find(|event| event.kind.session_id().is_some())
        .unwrap();
    let event: Value = message.raw().deserialize_as_unchecked().unwrap();
    let body = event["content"]["body"].as_str().unwrap_or_default();
    let key = message.kind.session_id().unwrap();
    (body.to_owned(), key.to_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_goes_to_who_was_removed_while_no_sync_tells() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let mut beside = Vec::new();
    for name in ["binh", "chi"] {
        let device = server.device_beside(&proxy, name, name).await;
        device.create_identity().await.unwrap();
        beside.push(device);
    }
    let [binh, chi] = &beside[..] else {
        unreachable!()
    };
    let group = an
        .create_group(None, vec![id(binh), id(chi)], &levels())
        .await
        .unwrap();
    accept(binh, &group).await;
    accept(chi, &group).await;
    let first = an.send_text(&group, "đủ người").await.unwrap();
    reads(binh, &group, &first, "đủ người").await;
    reads(chi, &group, &first, "đủ người").await;
    let key = key_of(&an, &group, &first).await;

    // The homeserver answers everything but the syncs, and the device still counts as online.
    proxy.fail("/sync?", Failure::Silence);
    an.send_text(&group, "đánh thức").await.unwrap();
    eventually("the sync hears nothing", || async {
        !proxy.failed.lock().unwrap().is_empty()
    })
    .await;
    an.remove(&group, &id(binh)).await.unwrap();
    assert_eq!(*an.sync_state().borrow(), SyncState::Online);
    assert!(active(&an, &group).await.contains(&id(binh)));

    // Neither past the queue nor through it.
    let content = json!({ "msgtype": "m.text", "body": "không gửi" });
    let now = an.send_now(&group, "m.room.message", &content, "một").await;
    assert!(matches!(now, Err(BridgeError::SyncTimeout)));
    let content = json!({ "msgtype": "m.text", "body": "còn Chi" });
    an.send(&group, "m.room.message", &content).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(last(chi, &group).await.0, "đánh thức");

    proxy.heal();
    eventually("the message goes once a sync told", || async {
        last(chi, &group).await.0 == "còn Chi"
    })
    .await;
    assert_ne!(last(chi, &group).await.1, key);
    // And the next one goes at once.
    let next = an.send_text(&group, "tiếp").await.unwrap();
    reads(chi, &group, &next, "tiếp").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_whose_answer_is_lost_holds_the_messages() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;

    // It never reached the homeserver, so who is in the group stays, and the next sync tells so.
    proxy.fail("/kick", Failure::Break);
    assert!(an.remove(&group, &id(&binh)).await.is_err());
    proxy.heal();
    // Something for the sync that is waiting, and for the one after it.
    for _ in 0..2 {
        binh.set_room_state(&group, REQUEST, "", &json!({}))
            .await
            .unwrap();
    }
    let message = an.send_text(&group, "vẫn còn").await;
    let message = match message {
        Ok(message) => message,
        // The sync in between waits up to 25 seconds for something new.
        Err(BridgeError::SyncTimeout) => an.send_text(&group, "vẫn còn").await.unwrap(),
        Err(error) => panic!("{error}"),
    };
    reads(&binh, &group, &message, "vẫn còn").await;

    // What the homeserver refuses holds nothing.
    assert!(binh.remove(&group, &id(&an)).await.is_err());
    let answer = tokio::time::timeout(
        Duration::from_secs(10),
        binh.send_text(&group, "không xóa được"),
    );
    answer.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_room_named_is_left() {
    let server = Homeserver::start().await;
    let [an] = people(&server, ["an"]).await;
    let old = an.create_group(None, vec![], &levels()).await.unwrap();
    let mut request = CreateRoom::new();
    let creation = json!({ "predecessor": { "room_id": old, "event_id": "$old" } });
    request.creation_content = Some(Raw::new(&creation).unwrap().cast_unchecked());
    let new = an.sdk().create_room(request).await.unwrap();
    eventually("the room tells which it replaced", || async {
        new.predecessor_room().is_some()
    })
    .await;
    an.leave(new.room_id()).await.unwrap();
    assert!(an.sdk().get_room(new.room_id()).is_none());
    an.send_text(&old, "vẫn ở đây").await.unwrap();
    assert_eq!(an.sdk().get_room(&old).unwrap().state(), RoomState::Joined);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_is_forgotten_once_the_homeserver_can_be_asked() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let group = an.create_group(None, vec![], &levels()).await.unwrap();
    let other = an.create_group(None, vec![], &levels()).await.unwrap();
    let session = server.session("an", "AN1").await;
    proxy.fail("/forget", Failure::Status("400 Bad Request"));
    let is_there =
        |client: &BridgeClient, room_id: &RoomId| client.sdk().get_room(room_id).is_some();
    an.leave(&group).await.unwrap();
    assert!(is_there(&an, &group));

    // Again by the user, or by itself after the app was closed.
    proxy.heal();
    an.leave(&group).await.unwrap();
    assert!(!is_there(&an, &group));
    proxy.fail("/forget", Failure::Status("400 Bad Request"));
    an.leave(&other).await.unwrap();
    an.stop_sync().await;
    drop(an);
    proxy.heal();
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session).await.unwrap();
    assert!(is_there(&an, &other));
    an.start_sync();
    eventually("the room is forgotten", || async { !is_there(&an, &other) }).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_room_does_not_put_off_forgetting_another() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let left = an.create_group(None, vec![], &levels()).await.unwrap();
    let busy = an.create_group(None, vec![], &levels()).await.unwrap();
    proxy.fail("/forget", Failure::Status("400 Bad Request"));
    an.leave(&left).await.unwrap();
    // What the leaving itself brings is through.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(an.sdk().get_room(&left).is_some());
    proxy.heal();
    // It is tried again after a minute.
    for turn in 0..40 {
        let content = json!({ "turn": turn });
        an.set_room_state(&busy, REQUEST, "", &content)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        if an.sdk().get_room(&left).is_none() {
            return;
        }
    }
    panic!("the room is still there");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_waits_for_its_turn_goes_by_who_is_left_then() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let binh = server.device_beside(&proxy, "binh", "binh").await;
    binh.create_identity().await.unwrap();
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    let first = an.send_text(&group, "đủ người").await.unwrap();
    reads(&binh, &group, &first, "đủ người").await;
    let key = key_of(&an, &group, &first).await;

    // No sync tells anything, and the queue is in the middle of a message.
    proxy.fail("/sync?", Failure::Silence);
    an.send_text(&group, "đánh thức").await.unwrap();
    eventually("the sync hears nothing", || async {
        !proxy.failed.lock().unwrap().is_empty()
    })
    .await;
    proxy.fail("/send/m.room.encrypted", Failure::Silence);
    let content = json!({ "msgtype": "m.text", "body": "trong hàng" });
    an.send(&group, "m.room.message", &content).await.unwrap();
    eventually("the queue hears nothing", || async {
        proxy.failed.lock().unwrap().len() > 1
    })
    .await;

    // It waits for the queue when someone is removed.
    let content = json!({ "msgtype": "m.text", "body": "đi ngay" });
    let now = an.send_now(&group, "m.room.message", &content, "một");
    tokio::pin!(now);
    let soon = Duration::from_millis(500);
    assert!(tokio::time::timeout(soon, &mut now).await.is_err());
    let user_id = id(&binh);
    let removing = an.remove(&group, &user_id);
    tokio::pin!(removing);
    assert!(tokio::time::timeout(soon, &mut removing).await.is_err());
    eventually("binh is out", || async {
        binh.sdk().get_room(&group).unwrap().state() == RoomState::Left
    })
    .await;
    assert!(active(&an, &group).await.contains(&user_id));
    proxy.heal();
    match now.await {
        Ok(sent) => assert_ne!(key_of(&an, &group, &sent).await, key),
        Err(error) => assert!(matches!(error, BridgeError::SyncTimeout)),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_membership_set_as_state_holds_the_messages_too() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let binh = server.device_beside(&proxy, "binh", "binh").await;
    binh.create_identity().await.unwrap();
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    let first = an.send_text(&group, "đủ người").await.unwrap();
    reads(&binh, &group, &first, "đủ người").await;
    let key = key_of(&an, &group, &first).await;
    let member = |membership: &str| json!({ "membership": membership });

    // Another name lets nobody out, and holds nothing.
    let named = json!({ "membership": "join", "displayname": "An" });
    an.set_room_state(&group, "m.room.member", id(&an).as_str(), &named)
        .await
        .unwrap();
    let second = an.send_text(&group, "vẫn đủ").await.unwrap();
    assert_eq!(key_of(&an, &group, &second).await, key);

    proxy.fail("/sync?", Failure::Silence);
    an.send_text(&group, "đánh thức").await.unwrap();
    eventually("the sync hears nothing", || async {
        !proxy.failed.lock().unwrap().is_empty()
    })
    .await;
    an.set_room_state(&group, "m.room.member", id(&binh).as_str(), &member("ban"))
        .await
        .unwrap();
    assert!(active(&an, &group).await.contains(&id(&binh)));
    let content = json!({ "msgtype": "m.text", "body": "không gửi" });
    let now = an.send_now(&group, "m.room.message", &content, "một").await;
    assert!(matches!(now, Err(BridgeError::SyncTimeout)));
    proxy.heal();
    eventually("a sync tells", || async {
        !active(&an, &group).await.contains(&id(&binh))
    })
    .await;
    let next = an.send_text(&group, "không còn Bình").await.unwrap();
    assert_ne!(key_of(&an, &group, &next).await, key);

    // Whoever is banned can drop the room.
    eventually("binh is out", || async {
        binh.sdk().get_room(&group).unwrap().state() == RoomState::Left
    })
    .await;
    binh.leave(&group).await.unwrap();
    assert!(binh.sdk().get_room(&group).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_declines_an_invitation_no_sync_told_of() {
    let server = Homeserver::start().await;
    let [an, binh] = people(&server, ["an", "binh"]).await;
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    an.remove(&group, &id(&binh)).await.unwrap();
    eventually("binh is out", || async {
        binh.sdk().get_room(&group).unwrap().state() == RoomState::Left
    })
    .await;
    binh.stop_sync().await;
    an.invite(&group, &id(&binh)).await.unwrap();
    binh.leave(&group).await.unwrap();
    eventually("the invitation is declined", || async {
        !active(&an, &group).await.contains(&id(&binh))
    })
    .await;
    binh.start_sync();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!binh.invitations().contains(&group));

    // Also while the syncs go on.
    for _ in 0..5 {
        an.invite(&group, &id(&binh)).await.unwrap();
        eventually("the invitation arrives", || async {
            binh.invitations().contains(&group)
        })
        .await;
        an.remove(&group, &id(&binh)).await.unwrap();
        eventually("it is taken back", || async {
            !binh.invitations().contains(&group)
        })
        .await;
        an.invite(&group, &id(&binh)).await.unwrap();
        binh.leave(&group).await.unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!binh.invitations().contains(&group));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_leave_is_an_error() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let binh = server.device_beside(&proxy, "binh", "binh").await;
    binh.create_identity().await.unwrap();
    let group = binh
        .create_group(None, vec![id(&an)], &levels())
        .await
        .unwrap();
    eventually("the invitation arrives", || async {
        an.invitations().contains(&group)
    })
    .await;
    // Invited, and then in it.
    proxy.fail("/leave", Failure::Refuse);
    assert!(an.leave(&group).await.is_err());
    assert!(an.invitations().contains(&group));
    proxy.heal();
    an.join(&group).await.unwrap();
    proxy.fail("/leave", Failure::Refuse);
    assert!(an.leave(&group).await.is_err());
    assert_eq!(
        an.sdk().get_room(&group).unwrap().state(),
        RoomState::Joined
    );

    // Refused as they are out already, which no sync told.
    proxy.fail("/sync?", Failure::Silence);
    binh.send_text(&group, "đánh thức").await.unwrap();
    eventually("the sync hears nothing", || async {
        proxy
            .failed
            .lock()
            .unwrap()
            .iter()
            .any(|path| path.contains("/sync?"))
    })
    .await;
    binh.remove(&group, &id(&an)).await.unwrap();
    proxy.heal();
    proxy.fail("/leave", Failure::Refuse);
    an.leave(&group).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_latest_state_is_known_before_a_sync_tells_of_it() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let [an] = people(&server, ["an"]).await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let group = an
        .create_group(None, vec![id(&binh)], &levels())
        .await
        .unwrap();
    accept(&binh, &group).await;
    let latest = an.latest_room_state(&group, REQUEST, "").await;
    assert_eq!(latest.unwrap(), None);

    proxy.fail("/sync", Failure::Hold);
    for number in 1..=2 {
        let content = json!({ "number": number });
        binh.set_room_state(&group, REQUEST, "", &content)
            .await
            .unwrap();
    }
    let latest = an.latest_room_state(&group, REQUEST, "").await;
    assert_eq!(latest.unwrap(), Some(json!({ "number": 2 })));
    // No answer is no empty state.
    proxy.fail("/state/", Failure::Status("502 Bad Gateway"));
    assert!(an.latest_room_state(&group, REQUEST, "").await.is_err());
}
