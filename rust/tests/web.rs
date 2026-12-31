//! The same account and rooms on this library and on matrix-js-sdk, as an app beside its web version.

mod support;

use std::process::Stdio;

use base64::{Engine, engine::general_purpose::STANDARD};
use matrix_bridge::{
    BridgeClient, DeviceTrust, HistoryDelivery, SignedToDevice,
    matrix_sdk::ruma::{RoomId, UserId},
};
use serde_json::{Value, json};
use support::{Homeserver, encrypted_room, eventually, read, reads};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};

struct Web {
    _process: Child,
    pipes: Mutex<(ChildStdin, Lines<BufReader<ChildStdout>>)>,
}

impl Web {
    async fn start(server: &Homeserver, user: &str, device_id: &str) -> Self {
        let mut process = Command::new("node")
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../interop/peer.mjs"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap()).lines();
        let web = Self {
            _process: process,
            pipes: Mutex::new((input, output)),
        };
        let session = server.session(user, device_id).await;
        web.call(
            "login",
            json!({
                "accessToken": session.access_token, "deviceId": session.device_id,
                "url": server.url, "userId": session.user_id,
            }),
        )
        .await;
        web
    }

    async fn call(&self, command: &str, args: Value) -> Value {
        self.ask(command, args)
            .await
            .unwrap_or_else(|error| panic!("web {command}: {error}"))
    }

    async fn ask(&self, command: &str, mut args: Value) -> Result<Value, String> {
        args["command"] = json!(command);
        let mut pipes = self.pipes.lock().await;
        pipes
            .0
            .write_all(format!("{args}\n").as_bytes())
            .await
            .unwrap();
        let line = pipes
            .1
            .next_line()
            .await
            .unwrap()
            .expect("the web device stopped");
        let mut answer: Value = serde_json::from_str(&line).unwrap();
        match answer.get("error") {
            Some(error) => Err(error.as_str().unwrap().to_owned()),
            None => Ok(answer["ok"].take()),
        }
    }

    async fn reads(&self, room: &str, event: &str, text: &str) {
        eventually(&format!("the web reads \"{text}\""), || async {
            self.call("read", json!({ "roomId": room, "eventId": event }))
                .await
                == json!(text)
        })
        .await;
    }

    async fn send(&self, room: &str, body: &str) -> String {
        self.call("send", json!({ "roomId": room, "body": body }))
            .await
            .as_str()
            .unwrap()
            .to_owned()
    }
}

async fn verified(app: &BridgeClient) {
    eventually("the app is verified", || async {
        app.trust().await.unwrap() == DeviceTrust::Verified
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_recovery_key_of_the_web_opens_the_app() {
    let server = Homeserver::start().await;
    let web = Web::start(&server, "an", "WEB1").await;
    let key = web.call("createIdentity", json!({})).await;
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let chi = server.device("an", "APP0").await;
    chi.recover(key.as_str().unwrap()).await.unwrap();
    verified(&chi).await;
    let room = encrypted_room(&chi, &binh).await;
    let history = web.send(room.as_str(), "từ web").await;
    reads(&binh, &room, &history, "từ web").await;

    let app = server.device("an", "APP1").await;
    assert_eq!(app.trust().await.unwrap(), DeviceTrust::Unverified);
    app.recover(key.as_str().unwrap()).await.unwrap();
    verified(&app).await;
    reads(&app, &room, &history, "từ web").await;
    let sent = app.send_text(&room, "từ app").await.unwrap();
    web.reads(room.as_str(), &sent, "từ app").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_recovery_key_of_the_app_opens_the_web() {
    let server = Homeserver::start().await;
    let (app, binh) = (
        server.device("an", "APP1").await,
        server.device("binh", "BINH1").await,
    );
    let key = app.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&app, &binh).await;
    let history = binh.send_text(&room, "lịch sử").await.unwrap();
    reads(&app, &room, &history, "lịch sử").await;

    let web = Web::start(&server, "an", "WEB1").await;
    assert_eq!(web.call("verified", json!({})).await, json!(false));
    assert!(
        web.ask("send", json!({ "roomId": room, "body": "x" }))
            .await
            .is_err()
    );
    web.call("recover", json!({ "recoveryKey": key })).await;
    assert_eq!(web.call("verified", json!({})).await, json!(true));
    web.reads(room.as_str(), &history, "lịch sử").await;
    let sent = web.send(room.as_str(), "từ web").await;
    reads(&app, &room, &sent, "từ web").await;
    reads(&binh, &room, &sent, "từ web").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_app_scans_the_code_of_a_new_web() {
    let server = Homeserver::start().await;
    let (app, binh) = (
        server.device("an", "APP1").await,
        server.device("binh", "BINH1").await,
    );
    app.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&app, &binh).await;
    let history = binh.send_text(&room, "lịch sử").await.unwrap();
    reads(&app, &room, &history, "lịch sử").await;

    let web = Web::start(&server, "an", "WEB1").await;
    let (_, mut incoming) = app.incoming_verifications();
    let accept = async {
        let request = incoming.recv().await.unwrap();
        assert_eq!(request.device_id, "WEB1");
        request.accept().await.unwrap()
    };
    let (code, flow) = tokio::join!(web.call("requestVerification", json!({})), accept);
    flow.ready().await.unwrap();
    let scanned = flow
        .scan_qr(&STANDARD.decode(code.as_str().unwrap()).unwrap())
        .await
        .unwrap();
    web.call("confirmScan", json!({})).await;
    scanned.done().await.unwrap();

    eventually("the web is verified", || async {
        web.call("verified", json!({})).await == json!(true)
    })
    .await;
    web.reads(room.as_str(), &history, "lịch sử").await;
    let sent = web.send(room.as_str(), "từ web").await;
    reads(&binh, &room, &sent, "từ web").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_app_scans_the_code_of_a_verified_web() {
    let server = Homeserver::start().await;
    let web = Web::start(&server, "an", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();

    let app = server.device("an", "APP1").await;
    // A device ignores the request of one it has not heard of yet.
    eventually("the web knows the app", || async {
        web.call("knows", json!({ "deviceId": "APP1" })).await == json!(true)
    })
    .await;
    let flow = app.request_verification().await.unwrap();
    let code = web.call("acceptVerification", json!({})).await;
    let methods = flow.ready().await.unwrap();
    assert!(!methods.iter().any(|method| method == "m.qr_code.scan.v1"));
    let scanned = flow
        .scan_qr(&STANDARD.decode(code.as_str().unwrap()).unwrap())
        .await
        .unwrap();
    web.call("confirmScan", json!({})).await;
    scanned.done().await.unwrap();
    verified(&app).await;
    eventually(
        "the app has the private keys, to verify another device",
        || async {
            let encryption = app.sdk().encryption();
            let status = encryption.cross_signing_status().await.unwrap();
            status.is_complete() && encryption.backups().are_enabled().await
        },
    )
    .await;

    let room = encrypted_room(&app, &binh).await;
    let sent = web.send(room.as_str(), "từ web").await;
    reads(&app, &room, &sent, "từ web").await;
    let answer = app.send_text(&room, "từ app").await.unwrap();
    web.reads(room.as_str(), &answer, "từ app").await;
}

const ROOM_HISTORY: &str = "org.example.room_history";

async fn joins(app: &BridgeClient, room: &RoomId) {
    eventually("the invitation arrives", || async {
        app.invitations().iter().any(|id| id == room)
    })
    .await;
    app.join(room).await.unwrap();
    // The room's state comes with the next sync, not with the join: until then a group that does not share its
    // history looks like one that has no setting.
    eventually("the room's state arrives", || async {
        app.room_state(room, "m.room.history_visibility", "")
            .await
            .unwrap()
            .is_some()
    })
    .await;
}

async fn next_of(
    messages: &mut tokio::sync::mpsc::UnboundedReceiver<SignedToDevice>,
    event_type: &str,
) -> SignedToDevice {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let message = messages.recv().await.unwrap();
            if message.event_type == event_type {
                return message;
            }
        }
    })
    .await
    .expect("the message arrives")
}

/// What an app applies before importing the latest messages a member shared: the group allows sharing, and the
/// sender may add members.
async fn import_shared_history(app: &BridgeClient, message: &SignedToDevice) -> usize {
    let room = RoomId::parse(message.content["room_id"].as_str().unwrap()).unwrap();
    let allowed = app
        .room_state(&room, "org.example.history_sharing", "")
        .await
        .unwrap()
        .is_none_or(|setting| setting["allowed"] == json!(true));
    if !allowed || !app.may_invite(&room, &message.sender).await.unwrap() {
        return 0;
    }
    let keys = message.content["keys"].as_array().unwrap().clone();
    app.import_room_keys(&room, keys).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_app_reads_the_whole_history_the_web_shares_when_inviting() {
    let server = Homeserver::start().await;
    let web = Web::start(&server, "an", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let app = server.device("binh", "APP1").await;
    app.create_identity().await.unwrap();
    let room = web.call("createRoom", json!({})).await;
    let room = RoomId::parse(room.as_str().unwrap()).unwrap();
    let before = web.send(room.as_str(), "trước khi Bình vào").await;

    web.call(
        "invite",
        json!({ "roomId": room, "userId": "@binh:bridge.test" }),
    )
    .await;
    joins(&app, &room).await;
    reads(&app, &room, &before, "trước khi Bình vào").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_app_takes_the_latest_messages_the_web_shares_and_nothing_before() {
    let server = Homeserver::start().await;
    let web = Web::start(&server, "an", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let app = server.device("binh", "APP1").await;
    app.create_identity().await.unwrap();
    let mut messages = app.signed_to_device();
    let room = web.call("createRoom", json!({})).await;
    let room = RoomId::parse(room.as_str().unwrap()).unwrap();
    let older = web.send(room.as_str(), "cũ").await;
    let latest = web.send(room.as_str(), "mới").await;

    web.call(
        "inviteWithoutHistory",
        json!({ "roomId": room, "userId": "@binh:bridge.test" }),
    )
    .await;
    web.call(
        "shareFrom",
        json!({ "roomId": room, "userId": "@binh:bridge.test", "fromEventId": latest }),
    )
    .await;
    // The keys come before the user has joined, as they may: the app keeps them until it has.
    let message = next_of(&mut messages, ROOM_HISTORY).await;
    assert_eq!(message.sender, "@an:bridge.test");
    assert_eq!(message.device_id, "WEB1");
    joins(&app, &room).await;
    assert_eq!(import_shared_history(&app, &message).await, 1);
    reads(&app, &room, &latest, "mới").await;
    assert_eq!(read(&app, &room, &older).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_app_takes_no_history_from_a_group_that_does_not_share_it() {
    let server = Homeserver::start().await;
    let web = Web::start(&server, "an", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let app = server.device("binh", "APP1").await;
    app.create_identity().await.unwrap();
    let mut messages = app.signed_to_device();
    let room = web
        .call("createRoom", json!({ "historySharing": false }))
        .await;
    let room = RoomId::parse(room.as_str().unwrap()).unwrap();
    let message_id = web.send(room.as_str(), "riêng").await;

    web.call(
        "inviteWithoutHistory",
        json!({ "roomId": room, "userId": "@binh:bridge.test" }),
    )
    .await;
    web.call(
        "shareFrom",
        json!({ "roomId": room, "userId": "@binh:bridge.test", "fromEventId": message_id }),
    )
    .await;
    let message = next_of(&mut messages, ROOM_HISTORY).await;
    joins(&app, &room).await;
    assert_eq!(import_shared_history(&app, &message).await, 0);
    assert_eq!(read(&app, &room, &message_id).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_from_a_device_its_owner_did_not_sign_never_reach_the_app() {
    let server = Homeserver::start().await;
    let signed = Web::start(&server, "an", "WEB1").await;
    signed.call("createIdentity", json!({})).await;
    let unsigned = Web::start(&server, "chi", "WEB2").await;
    let app = server.device("binh", "APP1").await;
    app.create_identity().await.unwrap();
    let mut messages = app.signed_to_device();
    // Web devices encrypt only for people they follow, as those sharing a room with them.
    let room = signed.call("createRoom", json!({})).await;
    for user in ["@chi:bridge.test", "@binh:bridge.test"] {
        signed
            .call(
                "inviteWithoutHistory",
                json!({ "roomId": room, "userId": user }),
            )
            .await;
    }

    eventually("the unsigned device reaches the app", || async {
        unsigned
            .ask(
                "sendToDevice",
                json!({ "type": ROOM_HISTORY, "userId": "@binh:bridge.test", "content": { "from": "chi" } }),
            )
            .await
            .is_ok()
    })
    .await;
    signed
        .call(
            "sendToDevice",
            json!({ "type": "vn.test.after", "userId": "@binh:bridge.test", "content": { "from": "an" } }),
        )
        .await;
    let after = next_of(&mut messages, "vn.test.after").await;
    assert_eq!(after.content["from"], json!("an"));
    // Give a message that arrived just before a moment longer to be checked, then make sure none came.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    while let Ok(message) = messages.try_recv() {
        assert_ne!(message.sender, "@chi:bridge.test", "{message:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_web_reads_the_whole_history_the_app_shares_when_inviting() {
    let server = Homeserver::start().await;
    let app = server.device("an", "APP1").await;
    app.create_identity().await.unwrap();
    let web = Web::start(&server, "binh", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let room = app.create_group(None, vec![], &json!({})).await.unwrap();
    let before = app.send_text(&room, "trước khi Bình vào").await.unwrap();

    let binh = UserId::parse("@binh:bridge.test").unwrap();
    let shared = app.invite_with_history(&room, &binh, None).await.unwrap();
    assert_eq!(shared, HistoryDelivery::Delivered);
    web.reads(room.as_str(), &before, "trước khi Bình vào")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_web_takes_the_latest_messages_the_app_shares_and_nothing_before() {
    let server = Homeserver::start().await;
    let app = server.device("an", "APP1").await;
    app.create_identity().await.unwrap();
    let web = Web::start(&server, "binh", "WEB1").await;
    web.call("createIdentity", json!({})).await;
    let room = app.create_group(None, vec![], &json!({})).await.unwrap();
    let older = app.send_text(&room, "cũ").await.unwrap();
    let latest = app.send_text(&room, "mới").await.unwrap();

    let binh = UserId::parse("@binh:bridge.test").unwrap();
    app.invite(&room, &binh).await.unwrap();
    let shared = app.share_recent_history(&room, &binh, 1, ROOM_HISTORY, None);
    assert_eq!(shared.await.unwrap(), HistoryDelivery::Delivered);
    let taken = web.call("takeHistory", json!({ "roomId": room })).await;
    assert_eq!(taken, json!(1));
    web.reads(room.as_str(), &latest, "mới").await;
    let read = web.call("read", json!({ "roomId": room, "eventId": older }));
    assert_eq!(read.await, Value::Null);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_web_reads_the_first_message_of_the_app() {
    let server = Homeserver::start().await;
    let app = server.device("an", "APP1").await;
    app.create_identity().await.unwrap();
    for round in 0..5 {
        let user = format!("binh{round}");
        let web = Web::start(&server, &user, "WEB1").await;
        web.call("createIdentity", json!({})).await;
        let user_id = UserId::parse(format!(
            "@{user}:{}",
            app.sdk().user_id().unwrap().server_name()
        ));
        let room = app
            .open_direct_room(
                &user_id.unwrap(),
                &format!("dm_an_{user}"),
                &json!({}),
                false,
            )
            .await
            .unwrap();
        let first = app.send_text(&room, "chào").await.unwrap();
        web.reads(room.as_str(), &first, "chào").await;
    }
}
