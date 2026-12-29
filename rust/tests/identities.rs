mod support;

use std::sync::{Arc, Mutex};

use matrix_bridge::{
    BridgeClient, BridgeError, DeviceTrust, PendingState, SyncState, matrix_sdk::ruma::RoomId,
};
use serde_json::{Value, json};
use support::{
    Failure, Homeserver, JWT_LOGIN, Proxy, encrypted_room, eventually, file, invite, read, reads,
    token,
};

/// What the room says about its members' identities, the last one last.
async fn follow(client: &BridgeClient, room_id: &RoomId) -> Arc<Mutex<Vec<Vec<String>>>> {
    let mut changes = client.identity_changes(room_id).await.unwrap();
    let told = Arc::new(Mutex::new(Vec::new()));
    let filled = told.clone();
    tokio::spawn(async move {
        while let Some(changed) = changes.recv().await {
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
    let mut state = an.sync_state();
    let offline = state.wait_for(|state| *state == SyncState::Offline);
    offline.await.unwrap();
    drop(state);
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
    drop(state);
    // It stays so, whatever the app does.
    assert!(!an.stop_sync().await);
    assert_eq!(*an.sync_state().borrow(), SyncState::SignedOut);
}

/// The states of what is pending in a room, the last ones told.
fn pending(client: &BridgeClient, room_id: &RoomId) -> Arc<Mutex<Vec<PendingState>>> {
    let mut updates = client.timeline(room_id).unwrap();
    let states = Arc::new(Mutex::new(Vec::new()));
    let filled = states.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            *filled.lock().unwrap() = update.pending.iter().map(|message| message.state).collect();
        }
    });
    states
}

async fn becomes(pending: &Mutex<Vec<PendingState>>, expected: &[PendingState]) {
    eventually(&format!("pending is {expected:?}"), || async {
        *pending.lock().unwrap() == expected
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_waits_does_not_go_to_someone_who_comes_with_a_new_identity() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let chi = server.device("chi", "CHI1").await;
    chi.create_identity().await.unwrap();
    let with_chi = encrypted_room(&an, &chi).await;
    let told = follow(&an, &with_chi).await;
    send(&an, &with_chi, "trước").await.unwrap();
    eventually("a message goes", || async {
        newest(&chi, &with_chi).await.as_deref() == Some("trước")
    })
    .await;
    let new = server.device("chi", "CHI2").await;
    reset(&new, "chi").await.unwrap();
    tells(&told, &["@chi:bridge.test"]).await;

    let room_id = encrypted_room(&an, &binh).await;
    let states = pending(&an, &room_id);
    let refused = send(&an, &room_id, &"a".repeat(70_000)).await.unwrap();
    becomes(&states, &[PendingState::Failed]).await;
    send(&an, &room_id, "bí mật").await.unwrap();
    becomes(&states, &[PendingState::Failed, PendingState::Waiting]).await;
    invite(&an, &new, &room_id).await;
    assert!(an.cancel(&room_id, &refused).await.unwrap());
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);

    // Without them it goes, though nobody accepted anything.
    let room = an.sdk().get_room(&room_id).unwrap();
    room.kick_user(new.sdk().user_id().unwrap(), None)
        .await
        .unwrap();
    becomes(&states, &[]).await;
    eventually("it goes to the others", || async {
        newest(&binh, &room_id).await.as_deref() == Some("bí mật")
    })
    .await;
    assert!(matches!(
        an.send_text(&with_chi, "x").await,
        Err(BridgeError::IdentityChanged)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn what_waited_stays_until_the_homeserver_told_who_replaced_their_identity() {
    let mut server = Homeserver::start().await;
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    send(&an, &room_id, "trước").await.unwrap();
    eventually("a message goes", || async {
        newest(&binh, &room_id).await.as_deref() == Some("trước")
    })
    .await;

    proxy.fail("/", Failure::Break);
    let mut state = an.sync_state();
    state
        .wait_for(|state| *state == SyncState::Offline)
        .await
        .unwrap();
    let states = pending(&an, &room_id);
    send(&an, &room_id, "đang chờ").await.unwrap();
    let new = server.device_beside(&proxy, "binh", "BINH2").await;
    reset(&new, "binh").await.unwrap();

    // The network is back, but not for the keys.
    proxy.fail("/keys/query", Failure::Break);
    is_online(&an).await;
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);
    proxy.heal();
    let told = follow(&an, &room_id).await;
    tells(&told, &["@binh:bridge.test"]).await;
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);
    assert_eq!(newest(&new, &room_id).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_reset_leaves_no_note_on_a_device_without_the_identity() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    let key = an.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    let reset = new.reset_identity().await.unwrap();
    let session = reset.auth_session().unwrap().unwrap();
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") + "x" });
    assert!(new.finish_reset(reset, auth).await.is_err());
    // As when another device verifies it: nothing asks for the trust before the keys come.
    let secrets = new.sdk().encryption().secret_storage();
    let store = secrets.open_secret_store(&key).await.unwrap();
    store.import_secrets().await.unwrap();
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Verified);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_that_breaks_after_the_homeserver_took_the_identity_goes_on() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    let old_key = an.create_identity().await.unwrap();
    proxy.fail("/keys/signatures/upload", Failure::Break);
    assert!(reset(&an, "an").await.is_err());
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::NoIdentity);
    proxy.heal();
    let key = an.create_identity().await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
    assert!(an.recovery_key_id(&old_key).await.unwrap().is_none());

    // One that did not reach the homeserver changed nothing.
    let begun = an.reset_identity().await.unwrap();
    let session = begun.auth_session().unwrap().unwrap();
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") });
    proxy.fail("/keys/device_signing/upload", Failure::Break);
    assert!(an.finish_reset(begun, auth).await.is_err());
    proxy.heal();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_sent_at_once_before_a_sync_told_who_replaced_their_identity() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let now = async |body: &str| {
        an.send_now(&room_id, "m.room.message", &text(body), body)
            .await
    };
    let sent = now("trước").await.unwrap();
    reads(&binh, &room_id, &sent, "trước").await;
    an.stop_sync().await;
    let new = server.device("binh", "BINH2").await;
    reset(&new, "binh").await.unwrap();

    assert!(matches!(now("bí mật").await, Err(BridgeError::SyncTimeout)));
    assert_ne!(newest(&binh, &room_id).await.as_deref(), Some("bí mật"));
    an.start_sync();
    assert!(matches!(
        now("bí mật").await,
        Err(BridgeError::IdentityChanged)
    ));
    an.approve_identity("@binh:bridge.test".try_into().unwrap())
        .await
        .unwrap();
    let sent = now("sau").await.unwrap();
    reads(&new, &room_id, &sent, "sau").await;
}

/// The app may have two accounts, or have switched to another one while the user authenticated.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_of_another_client_changes_nothing() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    let key = binh.create_identity().await.unwrap();
    let begun = an.reset_identity().await.unwrap();
    let session = begun.auth_session().unwrap().unwrap();
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") });
    assert!(matches!(
        binh.finish_reset(begun, auth).await,
        Err(BridgeError::OtherSession)
    ));
    for client in [&an, &binh] {
        assert_eq!(client.trust().await.unwrap(), DeviceTrust::Verified);
    }
    assert!(binh.recovery_key_id(&key).await.unwrap().is_some());
}

/// The new recovery key would stop working, and that of the reset would open nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_that_something_came_before_changes_nothing() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let begin = async |asks: bool| {
        if !asks {
            proxy.fail("/keys/device_signing/upload", Failure::Authorize("an"));
        }
        let begun = an.reset_identity().await.unwrap();
        proxy.heal();
        let session = begun.auth_session().unwrap();
        assert_eq!(session.is_some(), asks);
        let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") });
        (begun, auth)
    };

    // This device finished it already.
    let (begun, auth) = begin(false).await;
    let key = an.create_identity().await.unwrap();
    assert!(matches!(
        an.finish_reset(begun, auth).await,
        Err(BridgeError::IdentityExists)
    ));
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());

    // It began another one since.
    let (first, first_auth) = begin(false).await;
    let (second, second_auth) = begin(false).await;
    assert!(matches!(
        an.finish_reset(first, first_auth).await,
        Err(BridgeError::IdentityExists)
    ));
    let key = an.finish_reset(second, second_auth).await.unwrap();
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());

    // Another device replaced the identity.
    for (asks, device_id) in [(false, "AN2"), (true, "AN3")] {
        let (begun, auth) = begin(asks).await;
        let other = server.device("an", device_id).await;
        let key = reset(&other, "an").await.unwrap();
        assert!(matches!(
            an.finish_reset(begun, auth).await,
            Err(BridgeError::IdentityExists)
        ));
        assert_eq!(an.trust().await.unwrap(), DeviceTrust::Unverified);
        assert_eq!(other.trust().await.unwrap(), DeviceTrust::Verified);
        assert!(other.recovery_key_id(&key).await.unwrap().is_some());
        an.recover(&key).await.unwrap();
    }

    // This one was verified meanwhile: the user found their key.
    let late = server.device("an", "AN4").await;
    let begun = late.reset_identity().await.unwrap();
    let session = begun.auth_session().unwrap();
    let auth = json!({ "type": JWT_LOGIN, "session": session, "token": token("an") });
    let key = an.new_recovery_key().await.unwrap();
    late.recover(&key).await.unwrap();
    assert!(matches!(
        late.finish_reset(begun, auth).await,
        Err(BridgeError::IdentityExists)
    ));
    assert!(late.recovery_key_id(&key).await.unwrap().is_some());
}

/// The identity is replaced by `reset_identity` then, before the app calls `finish_reset`.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_without_authentication_goes_on_after_the_app_was_closed() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let session = server.session("an", "AN1").await;
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session.clone()).await.unwrap();
    an.start_sync();
    let old_key = an.create_identity().await.unwrap();
    proxy.fail("/keys/device_signing/upload", Failure::Authorize("an"));
    let begun = an.reset_identity().await.unwrap();
    assert_eq!(begun.auth_session().unwrap(), None);
    proxy.heal();
    drop(begun);
    an.stop_sync().await;
    drop(an);

    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session).await.unwrap();
    an.start_sync();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::NoIdentity);
    let key = an.create_identity().await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
    assert!(an.recovery_key_id(&old_key).await.unwrap().is_none());

    // And without closing it.
    proxy.fail("/keys/device_signing/upload", Failure::Authorize("an"));
    let begun = an.reset_identity().await.unwrap();
    let key = an.finish_reset(begun, Value::Null).await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
}

/// The app was closed while the homeserver was asked, which wanted the user to authenticate.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_that_never_reached_the_homeserver_is_none() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let session = server.session("an", "AN1").await;
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session.clone()).await.unwrap();
    an.start_sync();
    let key = an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    proxy.fail("/keys/device_signing/upload", Failure::Silence);
    let begun = tokio::time::timeout(std::time::Duration::from_secs(5), an.reset_identity());
    assert!(begun.await.is_err());
    assert!(!proxy.failed.lock().unwrap().is_empty());
    proxy.heal();
    an.stop_sync().await;
    drop(an);

    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session).await.unwrap();
    an.start_sync();
    // By the store alone, then by what the homeserver says.
    send(&an, &room_id, "vẫn gửi được").await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_goes_once_the_sync_was_stopped() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    send(&an, &room_id, "trước").await.unwrap();
    eventually("a message goes", || async {
        newest(&binh, &room_id).await.as_deref() == Some("trước")
    })
    .await;
    let states = pending(&an, &room_id);
    let refused = send(&an, &room_id, &"a".repeat(70_000)).await.unwrap();
    becomes(&states, &[PendingState::Failed]).await;
    send(&an, &room_id, "đang chờ").await.unwrap();
    becomes(&states, &[PendingState::Failed, PendingState::Waiting]).await;

    an.stop_sync().await;
    let new = server.device("binh", "BINH2").await;
    reset(&new, "binh").await.unwrap();
    assert!(an.cancel(&room_id, &refused).await.unwrap());
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);
    assert!(matches!(
        an.send_text(&room_id, "x").await,
        Err(BridgeError::SyncTimeout)
    ));
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);
    assert_eq!(newest(&binh, &room_id).await.as_deref(), Some("trước"));

    let told = follow(&an, &room_id).await;
    an.start_sync();
    tells(&told, &["@binh:bridge.test"]).await;
    assert!(matches!(
        an.send_text(&room_id, "x").await,
        Err(BridgeError::IdentityChanged)
    ));
    assert_eq!(*states.lock().unwrap(), [PendingState::Waiting]);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_waited_for_its_turn_does_not_go_once_the_sync_was_stopped() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let binh = server.device_beside(&proxy, "binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    proxy.fail("/send/m.room.encrypted", Failure::Silence);
    let now = async |body: &str| {
        an.send_now(&room_id, "m.room.message", &text(body), body)
            .await
    };
    let stop = async {
        eventually("the first one is on its way", || async {
            !proxy.failed.lock().unwrap().is_empty()
        })
        .await;
        an.stop_sync().await;
        let new = server.device_beside(&proxy, "binh", "BINH2").await;
        reset(&new, "binh").await.unwrap();
        proxy.heal();
    };
    let (_, second, third, ()) =
        tokio::join!(now("một"), now("hai"), an.send_text(&room_id, "ba"), stop);
    for late in [second, third] {
        assert!(matches!(late, Err(BridgeError::SyncTimeout)), "{late:?}");
    }
}
