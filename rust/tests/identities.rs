mod support;

use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use matrix_bridge::{
    BridgeClient, BridgeError, DeviceTrust, PendingState, SyncState, matrix_sdk::ruma::RoomId,
};
use serde_json::{Value, json};
use support::{Homeserver, JWT_LOGIN, encrypted_room, eventually, file, read, reads, token};

/// What the room says about its members' identities, the last one last.
async fn follow(client: &BridgeClient, room_id: &RoomId) -> Arc<Mutex<Vec<Vec<String>>>> {
    let mut changes = client.identity_changes(room_id).await.unwrap();
    let told = Arc::new(Mutex::new(Vec::new()));
    let filled = told.clone();
    tokio::spawn(async move {
        while let Some(changed) = changes.next().await {
            filled.lock().unwrap().push(changed);
        }
    });
    told
}

async fn tells(told: &Mutex<Vec<Vec<String>>>, expected: &[&str]) {
    eventually(&format!("the room tells {expected:?}"), || async {
        told.lock()
            .unwrap()
            .last()
            .is_some_and(|last| last == expected)
    })
    .await;
}

fn text(body: &str) -> Value {
    json!({ "msgtype": "m.text", "body": body })
}

async fn send(
    client: &BridgeClient,
    room_id: &RoomId,
    body: &str,
) -> matrix_bridge::Result<String> {
    client.send(room_id, "m.room.message", &text(body)).await
}

async fn reset(client: &BridgeClient, user: &str) -> matrix_bridge::Result<String> {
    let reset = client.reset_identity().await?;
    let session = reset.auth_session()?.expect("a challenge");
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token(user) });
    client.finish_reset(reset, auth).await
}

async fn is_online(client: &BridgeClient) {
    let mut state = client.sync_state();
    let online = state.wait_for(|state| *state == SyncState::Online);
    online.await.unwrap();
}

/// The text of the newest message a device can read.
async fn newest(client: &BridgeClient, room_id: &RoomId) -> Option<String> {
    let room = client.sdk().get_room(room_id).unwrap();
    let messages = room
        .messages(matrix_bridge::matrix_sdk::room::MessagesOptions::backward())
        .await
        .unwrap();
    let event_id = messages.chunk.first()?.event_id()?;
    read(client, room_id, event_id.as_str()).await
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_goes_to_who_replaced_their_identity_until_the_user_accepts_it() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let rooms = [
        encrypted_room(&an, &binh).await,
        encrypted_room(&an, &binh).await,
    ];
    let told = [follow(&an, &rooms[0]).await, follow(&an, &rooms[1]).await];
    tells(&told[0], &[]).await;
    send(&an, &rooms[0], "trước").await.unwrap();
    eventually("a message goes", || async {
        newest(&binh, &rooms[0]).await.as_deref() == Some("trước")
    })
    .await;

    // Binh lost everything and starts anew.
    let new = server.device("binh", "BINH2").await;
    reset(&new, "binh").await.unwrap();
    for (room, told) in rooms.iter().zip(&told) {
        tells(told, &["@binh:bridge.test"]).await;
        assert!(matches!(
            send(&an, room, "chưa được gửi").await,
            Err(BridgeError::IdentityChanged)
        ));
        assert!(matches!(
            an.send_file(room, file("a.txt", "text/plain", vec![1]), None)
                .await,
            Err(BridgeError::IdentityChanged)
        ));
    }

    an.approve_identity("@binh:bridge.test".try_into().unwrap())
        .await
        .unwrap();
    for (room, told) in rooms.iter().zip(&told) {
        tells(told, &[]).await;
        send(&an, room, "sau").await.unwrap();
        eventually("the new device reads it", || async {
            newest(&new, room).await.as_deref() == Some("sau")
        })
        .await;
    }
    // Each change was told once.
    assert_eq!(told[0].lock().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_waited_for_the_network_does_not_go_to_a_new_identity() {
    let mut server = Homeserver::start().await;
    let session = server.session("an", "AN1").await;
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session.clone()).await.unwrap();
    an.start_sync();
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    send(&an, &room_id, "trước").await.unwrap();
    eventually("a message goes", || async {
        newest(&binh, &room_id).await.as_deref() == Some("trước")
    })
    .await;

    server.stop();
    send(&an, &room_id, "đang chờ").await.unwrap();
    an.stop_sync().await;
    drop(an);
    server.start_again().await;
    let new = server.device("binh", "BINH2").await;
    reset(&new, "binh").await.unwrap();

    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session).await.unwrap();
    let mut updates = an.timeline(&room_id).unwrap();
    let pending = Arc::new(Mutex::new(Vec::new()));
    let filled = pending.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            *filled.lock().unwrap() = update.pending;
        }
    });
    let told = follow(&an, &room_id).await;
    an.start_sync();
    is_online(&an).await;
    tells(&told, &["@binh:bridge.test"]).await;
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    let state = |pending: &Mutex<Vec<matrix_bridge::PendingMessage>>| {
        let pending = pending.lock().unwrap();
        pending
            .iter()
            .map(|message| message.state)
            .collect::<Vec<_>>()
    };
    assert_eq!(state(&pending), [PendingState::Waiting]);
    assert_eq!(newest(&new, &room_id).await, None);

    an.approve_identity("@binh:bridge.test".try_into().unwrap())
        .await
        .unwrap();
    eventually("it goes once accepted", || async {
        newest(&new, &room_id).await.as_deref() == Some("đang chờ")
    })
    .await;
    eventually("nothing is pending", || async {
        state(&pending).is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_the_homeserver_refuses_loses_nothing() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    let key = an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let sent = an.send_text(&room_id, "lịch sử").await.unwrap();

    // One that is only begun, and one with a token that is not signed right.
    an.reset_identity().await.unwrap();
    let reset = an.reset_identity().await.unwrap();
    let session = reset.auth_session().unwrap().unwrap();
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") + "x" });
    assert!(an.finish_reset(reset, auth).await.is_err());

    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
    send(&an, &room_id, "vẫn gửi được").await.unwrap();
    let new = server.device("an", "AN2").await;
    new.recover(&key).await.unwrap();
    reads(&new, &room_id, &sent, "lịch sử").await;
    // Binh was not told of anything.
    assert!(binh.changed_identities(&room_id).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_the_app_was_closed_in_is_finished_by_the_device_that_began_it() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let old_key = old.create_identity().await.unwrap();
    let an = server.device("an", "AN2").await;
    an.recover(&old_key).await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);

    // As `finish_reset` does, up to the answer of the homeserver.
    an.stop_sync().await;
    let handle = an.sdk().encryption().reset_cross_signing().await.unwrap();
    let handle = handle.unwrap();
    let store = an.sdk().state_store();
    store
        .set_custom_value_no_read(b"matrix_bridge.identity_finished", vec![0])
        .await
        .unwrap();
    let matrix_bridge::matrix_sdk::encryption::CrossSigningResetAuthType::Uiaa(info) =
        handle.auth_type()
    else {
        panic!("another kind of challenge");
    };
    let auth = json!({ "type": JWT_LOGIN, "session": info.session(), "token": token("an") });
    let auth = serde_json::from_value(auth).unwrap();
    handle.auth(auth).await.unwrap();

    assert_eq!(an.trust().await.unwrap(), DeviceTrust::NoIdentity);
    let new_key = an.create_identity().await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert_eq!(old.trust().await.unwrap(), DeviceTrust::Unverified);
    assert!(old.recover(&old_key).await.is_err());
    old.recover(&new_key).await.unwrap();
    eventually("the old device is verified again", || async {
        old.trust().await.unwrap() == DeviceTrust::Verified
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_was_signed_out_knows_it_at_once() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    is_online(&an).await;
    an.sdk().logout().await.unwrap();
    let mut state = an.sync_state();
    let signed_out = state.wait_for(|state| *state == SyncState::SignedOut);
    tokio::time::timeout(std::time::Duration::from_secs(40), signed_out)
        .await
        .expect("the sync tells")
        .unwrap();
}
