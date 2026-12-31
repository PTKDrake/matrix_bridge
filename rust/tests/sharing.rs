//! What someone who is added to a group reads of what was said before.

mod support;

use std::time::Duration;

use matrix_bridge::{
    BridgeClient, BridgeError, HistoryDelivery, SignedToDevice,
    matrix_sdk::{
        RoomMemberships,
        ruma::{EventId, OwnedRoomId, OwnedUserId, RoomId, events::room::history_visibility},
    },
};
use serde_json::{Value, json};
use support::{Failure, Homeserver, JWT_LOGIN, Proxy, eventually, read, reads, token};
use tokio::sync::mpsc::UnboundedReceiver as Receiver;

const HISTORY: &str = "org.example.room_history";

async fn person(server: &Homeserver, name: &str) -> BridgeClient {
    let device = server
        .device(name, &format!("{}1", name.to_uppercase()))
        .await;
    device.create_identity().await.unwrap();
    device
}

fn id(client: &BridgeClient) -> OwnedUserId {
    client.sdk().user_id().unwrap().to_owned()
}

async fn group(owner: &BridgeClient, others: &[&BridgeClient], levels: Value) -> OwnedRoomId {
    let ids = others.iter().map(|other| id(other)).collect();
    let group = owner.create_group(None, ids, &levels).await.unwrap();
    for other in others {
        accept(other, &group).await;
    }
    group
}

async fn accept(client: &BridgeClient, room_id: &RoomId) {
    eventually("the invitation arrives", || async {
        client.invitations().iter().any(|id| id == room_id)
    })
    .await;
    client.join(room_id).await.unwrap();
}

async fn is_in(client: &BridgeClient, room_id: &RoomId, user_id: &OwnedUserId) -> bool {
    let room = client.sdk().get_room(room_id).unwrap();
    let members = room.members_no_sync(RoomMemberships::ACTIVE).await.unwrap();
    members.iter().any(|member| member.user_id() == user_id)
}

async fn next(messages: &mut Receiver<SignedToDevice>) -> SignedToDevice {
    tokio::time::timeout(Duration::from_secs(30), messages.recv())
        .await
        .expect("the message arrives")
        .unwrap()
}

/// Takes the next keys, as an app does once it found the sender may share them.
async fn take(client: &BridgeClient, messages: &mut Receiver<SignedToDevice>) -> usize {
    let message = next(messages).await;
    assert_eq!(message.event_type, HISTORY);
    let room_id = RoomId::parse(message.content["room_id"].as_str().unwrap()).unwrap();
    let keys = message.content["keys"].as_array().unwrap().clone();
    let count = keys.len();
    client.import_room_keys(&room_id, keys).await.unwrap();
    client.forget_to_device(&message.id).await.unwrap();
    count
}

/// No message is on its way any more once a later one arrived.
async fn nothing_came(
    from: &BridgeClient,
    room_id: &RoomId,
    to: &BridgeClient,
    messages: &mut Receiver<SignedToDevice>,
) {
    let last = from.send_text(room_id, "sau cùng").await.unwrap();
    reads(to, room_id, &last, "sau cùng").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(messages.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_latest_messages_are_read_and_nothing_before() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let older = an.send_text(&group, "cũ").await.unwrap();
    let first = an.send_text(&group, "một").await.unwrap();
    let second = an.send_text(&group, "hai").await.unwrap();
    // Neither an edit nor another event of the app is a message.
    let room = an.sdk().get_room(&group).unwrap();
    let edit = json!({
        "msgtype": "m.text", "body": "* hai!",
        "m.new_content": { "msgtype": "m.text", "body": "hai!" },
        "m.relates_to": { "rel_type": "m.replace", "event_id": second },
    });
    room.send_raw("m.room.message", edit).await.unwrap();
    room.send_raw("org.example.note", json!({ "body": "ghi chú" }))
        .await
        .unwrap();

    let mut messages = binh.signed_to_device();
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 2, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&binh, &group).await;
    assert_eq!(take(&binh, &mut messages).await, 1);
    reads(&binh, &group, &first, "một").await;
    reads(&binh, &group, &second, "hai").await;
    assert_eq!(read(&binh, &group, &older).await, None);
    // The same key goes on for what comes next.
    let after = an.send_text(&group, "ba").await.unwrap();
    reads(&binh, &group, &after, "ba").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_copies_of_a_key_in_one_import_open_what_the_better_opens() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let first = an.send_text(&group, "một").await.unwrap();
    let second = an.send_text(&group, "hai").await.unwrap();
    let mut messages = binh.signed_to_device();
    an.invite(&group, &id(&binh)).await.unwrap();
    accept(&binh, &group).await;

    let mut keys = Vec::new();
    for count in [2, 1] {
        an.share_recent_history(&group, &id(&binh), count, HISTORY, None)
            .await
            .unwrap();
        let message = next(&mut messages).await;
        keys.extend(message.content["keys"].as_array().unwrap().clone());
    }
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0]["session_id"], keys[1]["session_id"]);
    binh.import_room_keys(&group, keys).await.unwrap();
    reads(&binh, &group, &second, "hai").await;
    reads(&binh, &group, &first, "một").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_opens_more_during_an_upload_is_uploaded_too() {
    const UPLOAD: &str = "PUT /_matrix/client/v3/room_keys/keys";
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device_beside(&proxy, "an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    let recovery = binh.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let first = an.send_text(&group, "một").await.unwrap();
    let second = an.send_text(&group, "hai").await.unwrap();
    let mut messages = binh.signed_to_device();
    an.invite(&group, &id(&binh)).await.unwrap();
    accept(&binh, &group).await;
    let backups = binh.sdk().encryption().backups();
    backups.wait_for_steady_state().await.unwrap();

    proxy.fail(UPLOAD, Failure::Hold);
    for count in [1, 2] {
        an.share_recent_history(&group, &id(&binh), count, HISTORY, None)
            .await
            .unwrap();
        assert_eq!(take(&binh, &mut messages).await, 1);
        held(&proxy, UPLOAD).await;
    }
    proxy.heal();
    backups.wait_for_steady_state().await.unwrap();
    drop(backups);
    drop(binh);

    // It has nothing but the backup.
    let new = server.device("binh", "BINH2").await;
    new.recover(&recovery).await.unwrap();
    reads(&new, &group, &second, "hai").await;
    reads(&new, &group, &first, "một").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_was_taken_back_or_cannot_be_read_counts() {
    let server = Homeserver::start().await;
    let (an, binh, chi) = (
        person(&server, "an").await,
        person(&server, "binh").await,
        person(&server, "chi").await,
    );
    let group = group(&an, &[&binh], json!({})).await;
    let mine = an.send_text(&group, "có Bình").await.unwrap();
    reads(&binh, &group, &mine, "có Bình").await;
    an.remove(&group, &id(&binh)).await.unwrap();
    let hidden = an.send_text(&group, "không có Bình").await.unwrap();
    an.invite(&group, &id(&binh)).await.unwrap();
    accept(&binh, &group).await;
    let last = an.send_text(&group, "lại có Bình").await.unwrap();
    reads(&binh, &group, &last, "lại có Bình").await;
    assert_eq!(read(&binh, &group, &hidden).await, None);

    // Two are the last one and the one Bình cannot read: never the one before it.
    let mut messages = chi.signed_to_device();
    eventually("Bình sees the group whole", || async {
        is_in(&binh, &group, &id(&an)).await && is_in(&binh, &group, &id(&binh)).await
    })
    .await;
    binh.invite(&group, &id(&chi)).await.unwrap();
    let shared = binh
        .share_recent_history(&group, &id(&chi), 2, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&chi, &group).await;
    assert_eq!(take(&chi, &mut messages).await, 1);
    reads(&chi, &group, &last, "lại có Bình").await;
    assert_eq!(read(&chi, &group, &mine).await, None);
    assert_eq!(read(&chi, &group, &hidden).await, None);

    // One taken back has no key any more, and still counts.
    let regretted = an.send_text(&group, "nhầm").await.unwrap();
    reads(&binh, &group, &regretted, "nhầm").await;
    an.redact(&group, &EventId::parse(&regretted).unwrap())
        .await
        .unwrap();
    let shared = binh
        .share_recent_history(&group, &id(&chi), 1, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Empty);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_history_with_many_keys_arrives_whole() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let room = an.sdk().get_room(&group).unwrap();
    let mut sent = Vec::new();
    for number in 0..115 {
        sent.push(an.send_text(&group, &number.to_string()).await.unwrap());
        room.discard_room_key().await.unwrap();
    }
    let mut messages = binh.signed_to_device();
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 110, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&binh, &group).await;
    let mut keys = 0;
    while keys < 110 {
        keys += take(&binh, &mut messages).await;
    }
    assert_eq!(keys, 110);
    for number in [5, 6, 60, 114] {
        reads(&binh, &group, &sent[number], &number.to_string()).await;
    }
    assert_eq!(read(&binh, &group, &sent[4]).await, None);

    // The same from the whole history, to someone else.
    let chi = person(&server, "chi").await;
    let shared = an.invite_with_history(&group, &id(&chi), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    // Sent at once, it goes to Chi too.
    let next = an.send_text(&group, "tiếp").await.unwrap();
    accept(&chi, &group).await;
    reads(&chi, &group, &next, "tiếp").await;
    for number in [0, 60, 114] {
        reads(&chi, &group, &sent[number], &number.to_string()).await;
    }
    // Nothing goes to someone who is in the group.
    let shared = an.invite_with_history(&group, &id(&chi), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_device_shares_what_only_the_backup_has() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let key = old.create_identity().await.unwrap();
    let group = group(&old, &[], json!({})).await;
    let older = old.send_text(&group, "cũ").await.unwrap();
    let room = old.sdk().get_room(&group).unwrap();
    // More than a sync brings, so the new device has not looked for the key of each.
    let mut recent = Vec::new();
    for number in 0..30 {
        room.discard_room_key().await.unwrap();
        recent.push(old.send_text(&group, &number.to_string()).await.unwrap());
    }
    let backups = old.sdk().encryption().backups();
    backups.wait_for_steady_state().await.unwrap();
    // It would hand its keys to the new device itself.
    drop(old);

    for (name, is_whole) in [("binh", false), ("chi", true)] {
        let new = server.device("an", &format!("AN-{name}")).await;
        new.recover(&key).await.unwrap();
        eventually("the new device knows the group", || async {
            new.sdk().get_room(&group).is_some()
        })
        .await;
        let other = person(&server, name).await;
        let mut messages = other.signed_to_device();
        if is_whole {
            let shared = new.invite_with_history(&group, &id(&other), None).await;
            assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
            accept(&other, &group).await;
            reads(&other, &group, &older, "cũ").await;
        } else {
            new.invite(&group, &id(&other)).await.unwrap();
            let shared = new
                .share_recent_history(&group, &id(&other), 30, HISTORY, None)
                .await;
            assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
            accept(&other, &group).await;
            assert_eq!(take(&other, &mut messages).await, 30);
            assert_eq!(read(&other, &group, &older).await, None);
        }
        for (number, message) in recent.iter().enumerate() {
            reads(&other, &group, message, &number.to_string()).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_its_owner_did_not_sign_gets_nothing() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let unsigned = server.device("binh", "BINH2").await;
    let stranger = server.device("chi", "CHI1").await;
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "riêng").await.unwrap();

    let (mut signed_gets, mut unsigned_gets) =
        (binh.signed_to_device(), unsigned.signed_to_device());
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&binh, &group).await;
    take(&binh, &mut signed_gets).await;
    reads(&binh, &group, &message, "riêng").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(unsigned_gets.try_recv().is_err());
    assert_eq!(read(&unsigned, &group, &message).await, None);

    // Who signed no device is told of, and invited all the same.
    let shared = an.invite_with_history(&group, &id(&stranger), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    assert!(is_in(&an, &group, &id(&stranger)).await);
    let shared = an
        .share_recent_history(&group, &id(&stranger), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&stranger, &group).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(read(&stranger, &group, &message).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_without_a_key_has_nothing_to_share() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let shared = an.invite_with_history(&group, &id(&binh), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Empty);
    assert!(is_in(&an, &group, &id(&binh)).await);
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Empty);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_that_hides_its_history_shares_none() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    an.set_room_state(
        &group,
        "m.room.history_visibility",
        "",
        &json!({ "history_visibility": "joined" }),
    )
    .await
    .unwrap();
    let room = an.sdk().get_room(&group).unwrap();
    eventually("the group hides its history", || async {
        room.history_visibility() == Some(history_visibility::HistoryVisibility::Joined)
    })
    .await;

    let mut messages = binh.signed_to_device();
    let shared = an.invite_with_history(&group, &id(&binh), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&binh, &group).await;
    nothing_came(&an, &group, &binh, &mut messages).await;
    assert_eq!(read(&binh, &group, &message).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn who_is_invited_stays_so_when_the_history_fails() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let (binh, chi) = (
        server.device_beside(&proxy, "binh", "BINH1").await,
        server.device_beside(&proxy, "chi", "CHI1").await,
    );
    binh.create_identity().await.unwrap();
    chi.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();

    // Without an invitation there is an error, and nobody in the group.
    proxy.fail("/invite", Failure::Status("400 Bad Request"));
    an.invite_with_history(&group, &id(&binh), None)
        .await
        .unwrap_err();
    assert!(!is_in(&an, &group, &id(&binh)).await);

    // The file with the keys does not reach the homeserver.
    proxy.fail("/_matrix/media", Failure::Status("413 Payload Too Large"));
    let shared = an.invite_with_history(&group, &id(&binh), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    assert!(is_in(&an, &group, &id(&binh)).await);
    accept(&binh, &group).await;

    let mut messages = chi.signed_to_device();
    an.invite(&group, &id(&chi)).await.unwrap();
    proxy.fail("/sendToDevice", Failure::Status("400 Bad Request"));
    let shared = an
        .share_recent_history(&group, &id(&chi), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&chi, &group).await;
    assert_eq!(read(&chi, &group, &message).await, None);
    // Sharing again is all it takes.
    proxy.heal();
    let shared = an
        .share_recent_history(&group, &id(&chi), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    take(&chi, &mut messages).await;
    reads(&chi, &group, &message, "trước").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_key_leaves_a_device_that_may_not_invite() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh, chi) = (
        person(&server, "an").await,
        person(&server, "binh").await,
        person(&server, "chi").await,
    );
    let group = group(&an, &[&binh], json!({ "invite": 50 })).await;
    let message = an.send_text(&group, "riêng").await.unwrap();
    reads(&binh, &group, &message, "riêng").await;
    proxy.fail("/_matrix/media", Failure::Status("400 Bad Request"));
    binh.invite_with_history(&group, &id(&chi), None)
        .await
        .unwrap_err();
    assert!(proxy.failed.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn no_history_goes_to_someone_who_replaced_their_identity() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    // They know each other from here.
    let direct = group(&an, &[&binh], json!({})).await;
    let hello = an.send_text(&direct, "chào").await.unwrap();
    reads(&binh, &direct, &hello, "chào").await;
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "riêng").await.unwrap();

    let new = server.device("binh", "BINH2").await;
    let reset = new.reset_identity().await.unwrap();
    let session = reset.auth_session().unwrap().expect("a challenge");
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("binh") });
    new.finish_reset(reset, auth).await.unwrap();
    let shared = an.invite_with_history(&group, &id(&binh), None).await;
    assert!(matches!(shared, Err(BridgeError::IdentityChanged)));
    assert!(!is_in(&an, &group, &id(&binh)).await);
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert!(matches!(shared, Err(BridgeError::IdentityChanged)));

    an.approve_identity(&id(&binh)).await.unwrap();
    let mut messages = new.signed_to_device();
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&new, &group).await;
    take(&new, &mut messages).await;
    reads(&new, &group, &message, "riêng").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_that_came_while_nobody_listened_wait_in_the_store() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 5, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    // This arrives after the keys.
    accept(&binh, &group).await;
    let after = an.send_text(&group, "sau").await.unwrap();
    reads(&binh, &group, &after, "sau").await;
    let session = matrix_bridge::Session {
        user_id: id(&binh).to_string(),
        device_id: "BINH1".to_owned(),
        access_token: binh.sdk().access_token().unwrap(),
    };
    drop(binh);

    // The app starts again, and is closed once more before it is done.
    let binh = server.open("BINH1", "store key").await.unwrap();
    binh.restore(session).await.unwrap();
    binh.start_sync();
    let first = next(&mut binh.signed_to_device()).await;
    let mut messages = binh.signed_to_device();
    let second = next(&mut messages).await;
    assert_eq!(
        (first.id, first.content),
        (second.id.clone(), second.content.clone())
    );
    let keys = second.content["keys"].as_array().unwrap().clone();
    binh.import_room_keys(&group, keys).await.unwrap();
    reads(&binh, &group, &message, "trước").await;
    binh.forget_to_device(&second.id).await.unwrap();
    let mut messages = binh.signed_to_device();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), messages.recv())
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_is_out_gets_no_key() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[&binh], json!({})).await;
    an.remove(&group, &id(&binh)).await.unwrap();
    an.send_text(&group, "không có Bình").await.unwrap();
    let mut messages = binh.signed_to_device();
    let binh_id = id(&binh);
    let share = || an.share_recent_history(&group, &binh_id, 1, HISTORY, None);
    assert_eq!(share().await.unwrap(), HistoryDelivery::Undelivered);

    // The homeserver is asked, not the store, which has not heard of the second removal.
    an.invite(&group, &id(&binh)).await.unwrap();
    an.stop_sync().await;
    let removed = json!({ "membership": "leave" });
    let remove = an.set_room_state(&group, "m.room.member", binh_id.as_str(), &removed);
    remove.await.unwrap();
    assert!(is_in(&an, &group, &binh_id).await);
    assert_eq!(share().await.unwrap(), HistoryDelivery::Undelivered);
    let nothing = tokio::time::timeout(Duration::from_secs(3), messages.recv()).await;
    assert!(nothing.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_invitation_gives_no_key_away() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let before = an.send_text(&group, "trước").await.unwrap();
    proxy.fail("/invite", Failure::Refuse);
    an.invite_with_history(&group, &id(&binh), None)
        .await
        .unwrap_err();
    proxy.heal();

    // Invited without the history now, so that must stay closed.
    an.invite(&group, &id(&binh)).await.unwrap();
    accept(&binh, &group).await;
    let after = an.send_text(&group, "sau").await.unwrap();
    reads(&binh, &group, &after, "sau").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(read(&binh, &group, &before).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_history_hidden_since_the_last_sync_stays_hidden() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    let chi = server.device_beside(&proxy, "chi", "CHI1").await;
    binh.create_identity().await.unwrap();
    chi.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    an.invite(&group, &id(&binh)).await.unwrap();
    an.stop_sync().await;

    // Whether it still shows is not known.
    proxy.fail(
        "/m.room.history_visibility",
        Failure::Status("400 Bad Request"),
    );
    let mut messages = binh.signed_to_device();
    an.share_recent_history(&group, &id(&binh), 1, HISTORY, None)
        .await
        .unwrap_err();
    proxy.heal();
    let hidden = json!({ "history_visibility": "joined" });
    an.set_room_state(&group, "m.room.history_visibility", "", &hidden)
        .await
        .unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 1, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    let shared = an.invite_with_history(&group, &id(&chi), None).await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&chi, &group).await;
    let nothing = tokio::time::timeout(Duration::from_secs(3), messages.recv()).await;
    assert!(nothing.is_err());
    assert_eq!(read(&chi, &group, &message).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_session_is_no_proof_that_keys_went() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let mut others = Vec::new();
    for name in ["binh", "chi"] {
        let other = server.device_beside(&proxy, name, name).await;
        other.create_identity().await.unwrap();
        others.push(other);
    }
    let known = group(&an, &others.iter().collect::<Vec<_>>(), json!({})).await;
    let hello = an.send_text(&known, "chào").await.unwrap();
    for other in &others {
        reads(other, &known, &hello, "chào").await;
    }
    let group = group(&an, &[], json!({})).await;
    an.send_text(&group, "trước").await.unwrap();
    for (other, path) in others.iter().zip(["/_matrix/media", "/sendToDevice"]) {
        proxy.failed.lock().unwrap().clear();
        proxy.fail(path, Failure::Refuse);
        let shared = an.invite_with_history(&group, &id(other), None).await;
        assert!(!proxy.failed.lock().unwrap().is_empty());
        assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered, "{path}");
        proxy.heal();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whoever_joins_before_the_keys_come_reads_them_too() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    // It is tried again until it goes.
    proxy.fail("/_matrix/media", Failure::Status("502 Bad Gateway"));
    let binh_id = id(&binh);
    let inviting = an.invite_with_history(&group, &binh_id, None);
    let joining = async {
        accept(&binh, &group).await;
        eventually("the keys are on their way", || async {
            !proxy.failed.lock().unwrap().is_empty()
        })
        .await;
        assert_eq!(read(&binh, &group, &message).await, None);
        proxy.heal();
    };
    let (shared, ()) = tokio::join!(inviting, joining);
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    reads(&binh, &group, &message, "trước").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_listener_gets_what_is_kept_once_and_nothing_old() {
    let server = Homeserver::start().await;
    let (an, binh) = (person(&server, "an").await, person(&server, "binh").await);
    let group = group(&an, &[], json!({})).await;
    an.send_text(&group, "trước").await.unwrap();
    an.invite(&group, &id(&binh)).await.unwrap();
    let mut first = binh.signed_to_device();
    let share = || async {
        let shared = an
            .share_recent_history(&group, &id(&binh), 1, HISTORY, None)
            .await;
        assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    };
    share().await;
    next(&mut first).await;

    // As many as are kept, of which one is too old.
    let (store, key) = (binh.sdk().state_store(), b"matrix_bridge.to_device");
    let kept = || async { store.get_custom_value(key).await.unwrap().unwrap() };
    let one: Value = serde_json::from_slice(&kept().await).unwrap();
    let mut many = vec![one[0].clone(); 100];
    for (number, message) in many.iter_mut().enumerate() {
        message["message"]["id"] = json!(number.to_string());
    }
    let week = Duration::from_secs(8 * 24 * 60 * 60);
    many[0]["received_at"] = json!(std::time::SystemTime::now() - week);
    let many = serde_json::to_vec(&many).unwrap();
    store.set_custom_value_no_read(key, many).await.unwrap();
    let mut slow = binh.signed_to_device();
    tokio::time::sleep(Duration::from_secs(2)).await;
    share().await;
    for number in 1..100 {
        assert_eq!(next(&mut slow).await.id, number.to_string());
    }
    // Then what came meanwhile, which is all the first one hears.
    let new = next(&mut slow).await.id;
    assert_eq!(next(&mut first).await.id, new);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(slow.try_recv().is_err() && first.try_recv().is_err());
    let kept: Vec<Value> = serde_json::from_slice(&kept().await).unwrap();
    assert_eq!(kept.len(), 100);
    assert_eq!(kept[0]["message"]["id"], "1");
}

#[tokio::test(flavor = "multi_thread")]
async fn who_replaces_their_identity_while_the_keys_are_uploaded_gets_none() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    let new = server.device_beside(&proxy, "binh", "BINH2").await;
    binh.create_identity().await.unwrap();
    let known = group(&an, &[&binh], json!({})).await;
    let hello = an.send_text(&known, "chào").await.unwrap();
    reads(&binh, &known, &hello, "chào").await;
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "riêng").await.unwrap();

    proxy.fail("/_matrix/media", Failure::Status("502 Bad Gateway"));
    let binh_id = id(&binh);
    let inviting = an.invite_with_history(&group, &binh_id, None);
    let replacing = async {
        eventually("the keys are on their way", || async {
            !proxy.failed.lock().unwrap().is_empty()
        })
        .await;
        let reset = new.reset_identity().await.unwrap();
        let session = reset.auth_session().unwrap().expect("a challenge");
        let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("binh") });
        new.finish_reset(reset, auth).await.unwrap();
        proxy.heal();
    };
    let (shared, ()) = tokio::join!(inviting, replacing);
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&new, &group).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(read(&new, &group, &message).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_backup_that_does_not_answer_keeps_no_key_back() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    proxy.fail("GET /_matrix/client/v3/room_keys/keys", Failure::Refuse);
    let shared = an.invite_with_history(&group, &id(&binh), None).await;
    assert!(!proxy.failed.lock().unwrap().is_empty());
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    accept(&binh, &group).await;
    reads(&binh, &group, &message, "trước").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sender_nobody_could_tell_of_is_asked_for_again() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let binh = person(&server, "binh").await;
    let an = server.device_beside(&proxy, "an", "AN1").await;
    an.create_identity().await.unwrap();
    let group = group(&an, &[], json!({})).await;
    an.send_text(&group, "trước").await.unwrap();
    let mut messages = binh.signed_to_device();
    proxy.fail("/keys/query", Failure::Refuse);
    an.invite(&group, &id(&binh)).await.unwrap();
    let shared = an
        .share_recent_history(&group, &id(&binh), 1, HISTORY, None)
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Delivered);
    eventually("the sender is asked for", || async {
        !proxy.failed.lock().unwrap().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(messages.try_recv().is_err());
    proxy.heal();
    // The same listener, without starting the app again.
    let message = tokio::time::timeout(Duration::from_secs(90), messages.recv()).await;
    assert_eq!(message.unwrap().unwrap().event_type, HISTORY);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_that_stopped_sharing_shares_nothing() {
    const SETTING: &str = "org.example.history_sharing";
    let server = Homeserver::start().await;
    let an = person(&server, "an").await;
    let binh = person(&server, "binh").await;
    let chi = person(&server, "chi").await;
    let dung = person(&server, "dung").await;
    let levels = json!({ "events": { SETTING: 0 } });
    let group = group(&an, &[&binh], levels).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    an.invite(&group, &id(&dung)).await.unwrap();
    let mut messages = dung.signed_to_device();
    // Neither a room without the setting nor one that allows it holds anything back.
    let share = || {
        an.share_recent_history(
            &group,
            dung.sdk().user_id().unwrap(),
            1,
            HISTORY,
            Some(SETTING),
        )
    };
    assert_eq!(share().await.unwrap(), HistoryDelivery::Delivered);
    let set = |content: Value| {
        let (binh, group) = (&binh, &group);
        async move {
            binh.set_room_state(group, SETTING, "", &content)
                .await
                .unwrap()
        }
    };
    set(json!({ "allowed": true })).await;
    assert_eq!(share().await.unwrap(), HistoryDelivery::Delivered);
    next(&mut messages).await;
    next(&mut messages).await;

    // Someone else turned it off, which no sync told this device of.
    an.stop_sync().await;
    for off in [json!({ "allowed": false }), json!({ "allowed": "true" })] {
        set(off).await;
        assert_eq!(share().await.unwrap(), HistoryDelivery::Undelivered);
    }
    let shared = an
        .invite_with_history(&group, &id(&chi), Some(SETTING))
        .await;
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&chi, &group).await;
    let nothing = tokio::time::timeout(Duration::from_secs(3), messages.recv()).await;
    assert!(nothing.is_err());
    assert_eq!(read(&chi, &group, &message).await, None);
}

/// Waits until the proxy holds a request with this in its path.
async fn held(proxy: &Proxy, part: &str) {
    eventually(part, || async {
        let failed = proxy.failed.lock().unwrap();
        failed.iter().any(|request| request.contains(part))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_that_stops_sharing_while_the_keys_are_uploaded_shares_nothing() {
    const SETTING: &str = "org.example.history_sharing";
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    let chi = server.device_beside(&proxy, "chi", "CHI1").await;
    binh.create_identity().await.unwrap();
    chi.create_identity().await.unwrap();
    let group = group(&an, &[&binh], json!({ "events": { SETTING: 0 } })).await;
    let message = an.send_text(&group, "trước").await.unwrap();
    proxy.fail("/_matrix/media", Failure::Hold);
    let chi_id = id(&chi);
    let inviting = an.invite_with_history(&group, &chi_id, Some(SETTING));
    let stopping = async {
        held(&proxy, "/_matrix/media").await;
        let off = json!({ "allowed": false });
        binh.set_room_state(&group, SETTING, "", &off)
            .await
            .unwrap();
        // The upload goes through, and the setting is asked for only then.
        proxy.fail(SETTING, Failure::Hold);
        held(&proxy, SETTING).await;
        proxy.heal();
    };
    let (shared, ()) = tokio::join!(inviting, stopping);
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    accept(&chi, &group).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(read(&chi, &group, &message).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_that_stops_sharing_while_the_devices_are_looked_up_shares_nothing() {
    const SETTING: &str = "org.example.history_sharing";
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    let chi = server.device_beside(&proxy, "chi", "CHI1").await;
    binh.create_identity().await.unwrap();
    chi.create_identity().await.unwrap();
    let group = group(&an, &[&binh], json!({ "events": { SETTING: 0 } })).await;
    an.send_text(&group, "trước").await.unwrap();
    let chi_id = id(&chi);
    an.invite(&group, &chi_id).await.unwrap();
    let on = json!({ "allowed": true });
    binh.set_room_state(&group, SETTING, "", &on).await.unwrap();

    let mut messages = chi.signed_to_device();
    // The identity is looked up at the start too: the one after the messages were read is meant.
    proxy.fail("/messages", Failure::Hold);
    let sharing = an.share_recent_history(&group, &chi_id, 1, HISTORY, Some(SETTING));
    let stopping = async {
        held(&proxy, "/messages").await;
        proxy.failed.lock().unwrap().clear();
        proxy.fail("/keys/query", Failure::Hold);
        held(&proxy, "/keys/query").await;
        let off = json!({ "allowed": false });
        binh.set_room_state(&group, SETTING, "", &off)
            .await
            .unwrap();
        proxy.heal();
    };
    let (shared, ()) = tokio::join!(sharing, stopping);
    assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
    let nothing = tokio::time::timeout(Duration::from_secs(3), messages.recv()).await;
    assert!(nothing.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn what_changes_between_two_messages_stops_the_next() {
    const SETTING: &str = "org.example.history_sharing";
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = person(&server, "an").await;
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    let chi = server.device_beside(&proxy, "chi", "CHI1").await;
    binh.create_identity().await.unwrap();
    chi.create_identity().await.unwrap();
    let chi_id = id(&chi);
    let mut messages = chi.signed_to_device();
    for leaves in [false, true] {
        let group = group(&an, &[&binh], json!({ "events": { SETTING: 0 } })).await;
        let room = an.sdk().get_room(&group).unwrap();
        // One more than fits in a message.
        for number in 0..41 {
            an.send_text(&group, &number.to_string()).await.unwrap();
            room.discard_room_key().await.unwrap();
        }
        an.invite(&group, &chi_id).await.unwrap();
        proxy.failed.lock().unwrap().clear();
        proxy.fail("/sendToDevice/", Failure::Hold);
        let sharing = an.share_recent_history(&group, &chi_id, 41, HISTORY, Some(SETTING));
        let stopping = async {
            held(&proxy, "/sendToDevice/").await;
            if leaves {
                eventually("the invitation arrives", || async {
                    chi.invitations().contains(&group)
                })
                .await;
                chi.leave(&group).await.unwrap();
            } else {
                let off = json!({ "allowed": false });
                binh.set_room_state(&group, SETTING, "", &off)
                    .await
                    .unwrap();
            }
            proxy.heal();
        };
        let (shared, ()) = tokio::join!(sharing, stopping);
        assert_eq!(shared.unwrap(), HistoryDelivery::Undelivered);
        // What was on its way cannot be taken back.
        let first = next(&mut messages).await;
        assert_eq!(first.content["keys"].as_array().unwrap().len(), 40);
        let nothing = tokio::time::timeout(Duration::from_secs(3), messages.recv()).await;
        assert!(nothing.is_err());
    }
}
