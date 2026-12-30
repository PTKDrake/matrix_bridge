mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use matrix_bridge::{
    BridgeClient, BridgeError, ClientConfig, DeviceTrust, Draft, FileThumbnail, Message,
    OutgoingFile, PendingMessage, PendingState, SyncState, TimelineItem,
    matrix_sdk::ruma::{RoomId, api::client::room::create_room::v3::Request as CreateRoom},
};
use serde_json::{Value, json};
use support::{Failure, Homeserver, Proxy, encrypted_room, eventually, file, reads};
use tokio::sync::Mutex;

#[derive(Default)]
struct Shown {
    items: Vec<TimelineItem>,
    pending: Vec<PendingMessage>,
    typing: Vec<String>,
    /// The messages after each update, with what is pending.
    seen: Vec<Vec<String>>,
    /// How much of a file was uploaded, after each update that told it.
    uploaded: Vec<u8>,
}

impl Shown {
    fn arrived(&self) -> Vec<String> {
        self.items
            .iter()
            .filter_map(|item| match item.message.as_ref()? {
                Message::Content(event) => body(event),
                _ => None,
            })
            .collect()
    }

    fn pending(&self) -> Vec<(String, PendingState)> {
        self.pending
            .iter()
            .filter_map(|message| Some((body(&message.event)?, message.state)))
            .collect()
    }
}

fn body(event: &Value) -> Option<String> {
    Some(event["content"]["body"].as_str()?.to_owned())
}

fn timeline(client: &BridgeClient, room_id: &RoomId) -> Arc<Mutex<Shown>> {
    let mut updates = client.timeline(room_id).unwrap();
    let shown = Arc::new(Mutex::new(Shown::default()));
    let filled = shown.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            let mut shown = filled.lock().await;
            let end = update.index + update.removed;
            shown.items.splice(update.index..end, update.items);
            shown.pending = update.pending;
            shown.typing = update.typing;
            let uploaded = shown.pending.iter().filter_map(|message| message.uploaded);
            let uploaded: Vec<_> = uploaded.collect();
            shown.uploaded.extend(uploaded);
            let mut now = shown.arrived();
            now.extend(shown.pending().into_iter().map(|(body, _)| body));
            shown.seen.push(now);
        }
    });
    shown
}

async fn becomes(what: &str, shown: &Mutex<Shown>, check: impl Fn(&Shown) -> bool) {
    for _ in 0..240 {
        if check(&*shown.lock().await) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let shown = shown.lock().await;
    panic!(
        "did not happen: {what}; arrived {:?}, pending {:?}",
        shown.arrived(),
        shown.pending()
    );
}

async fn send(client: &BridgeClient, room_id: &RoomId, body: &str) -> String {
    let content = json!({ "msgtype": "m.text", "body": body });
    client
        .send(room_id, "m.room.message", &content)
        .await
        .unwrap()
}

/// Once shown, a message never goes away or shows twice.
fn assert_steady(shown: &Shown, bodies: &[&str]) {
    for body in bodies {
        let counts: Vec<_> = shown
            .seen
            .iter()
            .map(|now| now.iter().filter(|shown| shown == body).count())
            .skip_while(|count| *count == 0)
            .collect();
        assert!(!counts.is_empty(), "{body} never showed");
        assert!(
            counts.iter().all(|count| *count == 1),
            "{body} showed {counts:?} times"
        );
    }
}

async fn pair(server: &Homeserver) -> (BridgeClient, BridgeClient) {
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    (an, binh)
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_wait_for_the_network_and_go_once_in_order() {
    let mut server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let session = server.session("an", "AN1").await;
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));

    let mut sent = Vec::new();
    for text in ["một", "hai", "ba"] {
        sent.push(Some(send(&an, &room_id, text).await));
    }
    for shown in [&an_shown, &binh_shown] {
        becomes("they arrive", shown, |shown| {
            shown.arrived() == ["một", "hai", "ba"] && shown.pending.is_empty()
        })
        .await;
    }
    assert_steady(&*an_shown.lock().await, &["một", "hai", "ba"]);
    let kept: Vec<_> = {
        let shown = an_shown.lock().await;
        let texts = shown.items.iter().filter(
            |item| matches!(&item.message, Some(Message::Content(event)) if body(event).is_some()),
        );
        texts.map(|item| item.transaction_id.clone()).collect()
    };
    assert_eq!(kept, sent);
    let last = an_shown.lock().await.items.last().unwrap().event_id.clone();
    reads(&binh, &room_id, &last, "ba").await;

    server.stop();
    eventually("the device is offline", || async {
        *an.sync_state().borrow() == SyncState::Offline
    })
    .await;
    for text in ["bốn", "năm", "sáu"] {
        send(&an, &room_id, text).await;
    }
    becomes("they wait", &an_shown, |shown| {
        shown.arrived() == ["một", "hai", "ba"]
            && shown.pending()
                == ["bốn", "năm", "sáu"].map(|body| (body.to_owned(), PendingState::Waiting))
    })
    .await;
    server.start_again().await;
    for shown in [&an_shown, &binh_shown] {
        becomes("they go once online", shown, |shown| {
            shown.arrived() == ["một", "hai", "ba", "bốn", "năm", "sáu"] && shown.pending.is_empty()
        })
        .await;
    }
    assert_steady(&*an_shown.lock().await, &["bốn", "năm", "sáu"]);

    // The app is closed while a message waits, and opened again still offline.
    server.stop();
    send(&an, &room_id, "bảy").await;
    let draft = Draft {
        text: "đang viết cho Bình".to_owned(),
        html: Some(
            "đang viết cho <a href=\"https://matrix.to/#/@binh:chat.test\">Bình</a>".to_owned(),
        ),
    };
    an.save_draft(&room_id, draft.clone()).await.unwrap();
    drop(an);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session).await.unwrap();
    assert_eq!(an.draft(&room_id).await.unwrap(), draft);
    an.save_draft(&room_id, Draft::default()).await.unwrap();
    assert_eq!(an.draft(&room_id).await.unwrap(), Draft::default());
    an.save_draft(&room_id, draft).await.unwrap();
    an.clear_drafts().await.unwrap();
    assert_eq!(an.draft(&room_id).await.unwrap(), Draft::default());
    let an_shown = timeline(&an, &room_id);
    becomes("it is still there", &an_shown, |shown| {
        shown.pending().iter().any(|(body, _)| body == "bảy")
    })
    .await;
    server.start_again().await;
    an.start_sync();
    for shown in [&an_shown, &binh_shown] {
        becomes("it goes too", shown, |shown| {
            shown.pending.is_empty()
                && shown.arrived().iter().filter(|body| *body == "bảy").count() == 1
        })
        .await;
    }
    assert_steady(&*an_shown.lock().await, &["bảy"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_message_holds_those_after_it_until_it_is_dropped() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));

    // A homeserver takes no event over 64 KB.
    let long = "a".repeat(70_000);
    let refused = send(&an, &room_id, &long).await;
    send(&an, &room_id, "sau").await;
    let held = |shown: &Shown| {
        shown.pending()
            == [
                (long.clone(), PendingState::Failed),
                ("sau".to_owned(), PendingState::Waiting),
            ]
    };
    becomes("it failed", &an_shown, held).await;
    an.retry(&room_id, &refused).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    becomes("it failed again", &an_shown, held).await;

    assert!(an.cancel(&room_id, &refused).await.unwrap());
    becomes("the next one goes", &binh_shown, |shown| {
        shown.arrived() == ["sau"]
    })
    .await;
    becomes("nothing is left", &an_shown, |shown| {
        shown.pending.is_empty() && shown.arrived() == ["sau"]
    })
    .await;
    assert!(!an.cancel(&room_id, &refused).await.unwrap());

    // Nor a file over 24 MB.
    let refused = an
        .send_file(
            &room_id,
            file("lớn.bin", "application/octet-stream", vec![0; 30 << 20]),
            None,
        )
        .await
        .unwrap();
    send(&an, &room_id, "sau nữa").await;
    becomes("the file holds the next one", &an_shown, |shown| {
        shown.pending()
            == [
                ("lớn.bin".to_owned(), PendingState::Failed),
                ("sau nữa".to_owned(), PendingState::Waiting),
            ]
    })
    .await;
    assert!(an.cancel(&room_id, &refused).await.unwrap());
    becomes("it goes once the file is dropped", &binh_shown, |shown| {
        shown.arrived() == ["sau", "sau nữa"]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_queued_from_an_unverified_device_or_in_clear() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let content = json!({ "msgtype": "m.text", "body": "không" });

    let second = server.device("an", "AN2").await;
    eventually("the second device knows the room", || async {
        second.sdk().get_room(&room_id).is_some()
    })
    .await;
    assert!(matches!(
        second.send(&room_id, "m.room.message", &content).await,
        Err(BridgeError::NotVerified)
    ));

    let reaction =
        json!({ "m.relates_to": { "rel_type": "m.annotation", "event_id": "$a", "key": "👍" } });
    assert!(matches!(
        an.send(&room_id, "m.reaction", &reaction).await,
        Err(BridgeError::NeverEncrypted)
    ));

    let clear = an.sdk().create_room(CreateRoom::new()).await.unwrap();
    assert!(matches!(
        an.send(clear.room_id(), "m.room.message", &content).await,
        Err(BridgeError::RoomNotEncrypted)
    ));
    assert!(matches!(
        an.send_file(clear.room_id(), file("a.txt", "text/plain", vec![1]), None)
            .await,
        Err(BridgeError::RoomNotEncrypted)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_queued_while_the_identity_is_unfinished() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&binh, &an).await;
    let first = server.device("dung", "DUNG1").await;
    first
        .sdk()
        .encryption()
        .bootstrap_cross_signing(None)
        .await
        .unwrap();
    support::invite(&binh, &first, &room_id).await;
    let content = json!({ "msgtype": "m.text", "body": "chưa" });
    for _ in 0..2 {
        assert!(matches!(
            first.send(&room_id, "m.room.message", &content).await,
            Err(BridgeError::NotVerified)
        ));
        assert!(matches!(
            first
                .send_file(&room_id, file("a.txt", "text/plain", vec![1]), None)
                .await,
            Err(BridgeError::NotVerified)
        ));
        assert_eq!(first.trust().await.unwrap(), DeviceTrust::NoIdentity);
    }

    first.create_identity().await.unwrap();
    let shown = timeline(&binh, &room_id);
    send(&first, &room_id, "rồi").await;
    becomes("it goes once finished", &shown, |shown| {
        shown.arrived() == ["rồi"]
    })
    .await;

    // A reset the user did not finish changed nothing.
    first.reset_identity().await.unwrap();
    send(&first, &room_id, "vẫn vậy").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_is_queued_at_once_when_the_network_hangs_after_a_restart() {
    queues_after_a_restart(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn so_it_is_with_a_store_from_before_the_note_about_the_identity() {
    queues_after_a_restart(false).await;
}

async fn queues_after_a_restart(has_note: bool) {
    let server = Homeserver::start().await;
    let session = server.session("an", "AN1").await;
    let an = server.open("AN1", "store key").await.unwrap();
    an.restore(session.clone()).await.unwrap();
    an.start_sync();
    an.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    if !has_note {
        let store = an.sdk().state_store();
        let note = store.remove_custom_value(b"matrix_bridge.identity_finished");
        assert_eq!(note.await.unwrap(), Some(vec![1]));
    }
    drop(an);
    tokio::time::sleep(Duration::from_secs(1)).await;

    // It takes connections and never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let an = BridgeClient::open(ClientConfig {
        homeserver_url: format!("http://{}", silent.local_addr().unwrap()),
        store_path: server.store("AN1"),
        store_key: "store key".to_owned(),
    })
    .await
    .unwrap();
    an.restore(session).await.unwrap();
    an.start_sync();
    let content = json!({ "msgtype": "m.text", "body": "treo" });
    let queued = async {
        an.send(&room_id, "m.room.message", &content).await.unwrap();
        an.send_file(&room_id, file("a.txt", "text/plain", vec![1]), None)
            .await
            .unwrap();
    };
    tokio::time::timeout(Duration::from_secs(2), queued)
        .await
        .unwrap();
    let shown = timeline(&an, &room_id);
    becomes("they are pending", &shown, |shown| {
        let bodies: Vec<_> = shown.pending().into_iter().map(|(body, _)| body).collect();
        bodies == ["treo", "a.txt"]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn files_and_texts_keep_their_order() {
    let mut server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));
    let bodies = ["một.txt", "hai", "ba.txt", "bốn"];
    let messages = async || {
        for body in bodies {
            if body.ends_with(".txt") {
                an.send_file(&room_id, file(body, "text/plain", b"xin".to_vec()), None)
                    .await
                    .unwrap();
            } else {
                send(&an, &room_id, body).await;
            }
        }
    };

    server.stop();
    eventually("the device is offline", || async {
        *an.sync_state().borrow() == SyncState::Offline
    })
    .await;
    messages().await;
    becomes("they wait in order", &an_shown, |shown| {
        shown.pending() == bodies.map(|body| (body.to_owned(), PendingState::Waiting))
    })
    .await;
    server.start_again().await;
    for shown in [&an_shown, &binh_shown] {
        becomes("they arrive in order", shown, |shown| {
            shown.arrived() == bodies && shown.pending.is_empty()
        })
        .await;
    }
    let shown = an_shown.lock().await;
    assert_steady(&shown, &bodies);
    for now in &shown.seen {
        let places: Vec<_> = now
            .iter()
            .map(|shown| bodies.iter().position(|body| body == shown))
            .collect();
        assert!(places.is_sorted(), "out of order: {now:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_arrives_encrypted_and_typing_is_told() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&binh, &room_id);

    an.typing(&room_id, true).await.unwrap();
    becomes("An types", &shown, |shown| {
        shown.typing == ["@an:bridge.test"]
    })
    .await;
    an.typing(&room_id, false).await.unwrap();
    becomes("An stopped", &shown, |shown| shown.typing.is_empty()).await;

    an.send_file(
        &room_id,
        file("message.txt", "text/plain", b"xin".to_vec()),
        None,
    )
    .await
    .unwrap();
    becomes("the file arrives", &shown, |shown| {
        shown.items.iter().any(|item| {
            item.is_encrypted
                && matches!(&item.message, Some(Message::Content(event))
                    if event["content"]["msgtype"] == "m.file"
                        && event["content"]["body"] == "message.txt"
                        && event["content"]["info"]["mimetype"] == "text/plain"
                        && event["content"]["file"]["url"].as_str().is_some_and(|url| url.starts_with("mxc://bridge.test/")))
        })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_answers_a_message_also_without_network() {
    let mut server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&an, &room_id);
    let question = binh.send_text(&room_id, "Gửi báo cáo nhé").await.unwrap();
    becomes("the question", &shown, |shown| {
        shown.arrived() == ["Gửi báo cáo nhé"]
    })
    .await;
    let question = matrix_bridge::matrix_sdk::ruma::EventId::parse(&question).unwrap();
    server.stop();
    tokio::time::timeout(
        Duration::from_secs(5),
        an.send_file(
            &room_id,
            file("a.txt", "text/plain", b"xin".to_vec()),
            Some(question.clone()),
        ),
    )
    .await
    .expect("it does not wait for the network")
    .unwrap();
    server.start_again().await;
    becomes("the answer", &timeline(&binh, &room_id), |shown| {
        shown.items.iter().any(|item| {
            matches!(&item.message, Some(Message::Content(event))
                if event["content"]["body"] == "a.txt"
                    && event["content"]["m.relates_to"]["m.in_reply_to"]["event_id"] == question.as_str()
                    && event["content"]["m.mentions"]["user_ids"][0] == "@binh:bridge.test")
        })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_inside_a_message_is_read_with_its_key_only() {
    let mut server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let picture = b"the picture of a link".to_vec();

    let file = an.upload_encrypted(picture.clone()).await.unwrap();
    assert_eq!(file["v"], "v2");
    assert_eq!(file["key"]["alg"], "A256CTR");
    let mut wrong = file.clone();
    wrong["hashes"]["sha256"] = json!("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU");
    assert!(binh.download_encrypted(wrong).await.is_err());
    assert!(binh.download_encrypted(json!({})).await.is_err());
    assert_eq!(
        binh.download_encrypted(file.clone()).await.unwrap(),
        picture
    );

    server.stop();
    // Kept from before.
    assert_eq!(binh.download_encrypted(file).await.unwrap(), picture);
    let failed = tokio::time::timeout(Duration::from_secs(90), an.upload_encrypted(picture));
    assert!(failed.await.unwrap().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_picture_and_a_video_tell_what_they_are() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));
    // As the configuration of the homeserver says.
    assert_eq!(an.max_upload_size().await.unwrap(), 24 << 20);

    let (picture, small) = (vec![7; 20 << 20], vec![1, 2, 3]);
    let thumbnail = Some(FileThumbnail {
        mime_type: "image/webp".to_owned(),
        data: small.clone(),
        size: (800, 600),
    });
    an.send_file(
        &room_id,
        OutgoingFile {
            size: Some((4000, 3000)),
            thumbnail: thumbnail.clone(),
            ..file("ảnh.jpg", "image/jpeg", picture.clone())
        },
        None,
    )
    .await
    .unwrap();
    an.send_file(
        &room_id,
        OutgoingFile {
            size: Some((1920, 1080)),
            duration: Some(Duration::from_millis(61_500)),
            thumbnail,
            ..file("phim.mp4", "video/mp4", vec![9; 1000])
        },
        None,
    )
    .await
    .unwrap();
    // The app cannot make a thumbnail of everything.
    an.send_file(&room_id, file("lạ.mkv", "video/x-matroska", vec![5]), None)
        .await
        .unwrap();

    for shown in [&an_shown, &binh_shown] {
        becomes("they arrive", shown, |shown| {
            shown.arrived() == ["ảnh.jpg", "phim.mp4", "lạ.mkv"] && shown.pending.is_empty()
        })
        .await;
    }
    assert_steady(&*an_shown.lock().await, &["ảnh.jpg", "phim.mp4", "lạ.mkv"]);
    assert!(an_shown.lock().await.uploaded.contains(&100));

    let contents: Vec<Value> = {
        let shown = binh_shown.lock().await;
        let contents = shown.items.iter().filter_map(|item| match &item.message {
            Some(Message::Content(event)) => Some(event["content"].clone()),
            _ => None,
        });
        contents
            .filter(|content| content["file"].is_object())
            .collect()
    };
    let [image, video, unknown] = contents.as_slice() else {
        panic!("{contents:?}");
    };
    assert_eq!(image["msgtype"], "m.image");
    let info = &image["info"];
    assert_eq!(
        (&info["w"], &info["h"], &info["size"], &info["mimetype"]),
        (
            &json!(4000),
            &json!(3000),
            &json!(20 << 20),
            &json!("image/jpeg")
        )
    );
    assert_eq!(
        info["thumbnail_info"],
        json!({ "w": 800, "h": 600, "size": 3, "mimetype": "image/webp" })
    );
    let original = binh.download_encrypted(image["file"].clone()).await;
    assert!(original.unwrap() == picture);
    let thumbnail = binh
        .download_encrypted(info["thumbnail_file"].clone())
        .await;
    assert_eq!(thumbnail.unwrap(), small);

    assert_eq!(video["msgtype"], "m.video");
    let info = &video["info"];
    assert_eq!(
        (&info["w"], &info["h"], &info["duration"]),
        (&json!(1920), &json!(1080), &json!(61_500))
    );
    assert!(info["thumbnail_file"].is_object());
    assert_eq!(unknown["msgtype"], "m.video");
    assert!(unknown["info"]["thumbnail_file"].is_null());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_looks_for_what_it_answers_holds_nothing_else() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&binh, &room_id);
    proxy.fail("/event/", Failure::Status("502 Bad Gateway"));
    let unknown = matrix_bridge::matrix_sdk::ruma::EventId::parse("$unknown").unwrap();
    let sending = an.send_file(
        &room_id,
        file("a.txt", "text/plain", vec![1]),
        Some(unknown),
    );
    let others = async {
        eventually("the file waits", || async {
            !proxy.failed.lock().unwrap().is_empty()
        })
        .await;
        tokio::time::timeout(Duration::from_secs(5), send(&an, &room_id, "sau"))
            .await
            .expect("a text does not wait for the file");
        becomes("the text", &shown, |shown| shown.arrived() == ["sau"]).await;
    };
    let sending = tokio::time::timeout(Duration::from_secs(60), sending);
    let (sent, ()) = tokio::join!(sending, others);
    assert!(sent.expect("it gives up").is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn sending_at_once_beside_the_queue_survives_every_new_room_key() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    // Every message gets a key of its own, so two that are encrypted together would share a spent one.
    let encryption = json!({ "algorithm": "m.megolm.v1.aes-sha2", "rotation_period_msgs": 1 });
    an.set_room_state(&room_id, "m.room.encryption", "", &encryption)
        .await
        .unwrap();
    eventually("the setting is known", || async {
        an.room_state(&room_id, "m.room.encryption", "")
            .await
            .unwrap()
            == Some(encryption.clone())
    })
    .await;
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));
    let text = |body: String| json!({ "msgtype": "m.text", "body": body });
    for n in 0..10 {
        let (a, b) = (format!("a{n}"), format!("b{n}"));
        let (a_text, b_text) = (text(a.clone()), text(b.clone()));
        let queued = format!("q{n}");
        let ((), one, two, three) = tokio::join!(
            async {
                send(&an, &room_id, &queued).await;
            },
            an.send_now(&room_id, "m.room.message", &a_text, &a),
            an.send_now(&room_id, "m.room.message", &b_text, &b),
            an.send_text(&room_id, "t"),
        );
        one.unwrap();
        two.unwrap();
        three.unwrap();
    }
    becomes("nothing waits", &an_shown, |shown| shown.pending.is_empty()).await;
    becomes("all is read", &binh_shown, |shown| {
        shown.arrived().len() == 40
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_what_its_own_key_makes_of_it() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let picture = b"the picture of a link".to_vec();
    let file = an.upload_encrypted(picture.clone()).await.unwrap();
    // Whoever is in the room knows the address and the hash, and can send them with another key.
    let mut forged = file.clone();
    forged["key"]["k"] = json!("A".repeat(43));
    let garbage = binh.download_encrypted(forged.clone()).await.unwrap();
    assert_ne!(garbage, picture);
    assert_eq!(
        binh.download_encrypted(file.clone()).await.unwrap(),
        picture
    );
    assert_eq!(binh.download_encrypted(forged).await.unwrap(), garbage);
    assert_eq!(
        binh.download_encrypted(file.clone()).await.unwrap(),
        picture
    );
    let mut wrong = file.clone();
    wrong["hashes"]["sha256"] = json!("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU");
    assert!(binh.download_encrypted(wrong).await.is_err());
    assert!(!an.upload_encrypted(Vec::new()).await.unwrap().is_null());

    proxy.fail("/media/", Failure::Status("502 Bad Gateway"));
    // Kept from before.
    assert_eq!(binh.download_encrypted(file).await.unwrap(), picture);
    let failed = tokio::time::timeout(Duration::from_secs(60), an.upload_encrypted(picture));
    assert!(failed.await.expect("it gives up").is_err());
}

/// The names in a folder.
fn names(folder: &tempfile::TempDir) -> Vec<String> {
    let entries = std::fs::read_dir(folder.path()).unwrap();
    entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// More than the store keeps.
fn large() -> Vec<u8> {
    (0..21_u32 << 18).flat_map(u32::to_le_bytes).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_written_out_only_when_it_is_whole() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let folder = tempfile::tempdir().unwrap();
    let target = folder.path().join("a file");
    std::fs::write(&target, "from before").unwrap();
    let kept = || {
        assert_eq!(names(&folder), ["a file"]);
        assert_eq!(std::fs::read(&target).unwrap(), b"from before");
    };
    let received = AtomicU64::new(0);
    let video = large();
    let file = an.upload_encrypted(video.clone()).await.unwrap();
    let mut forged = file.clone();
    forged["hashes"]["sha256"] = json!("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU");
    let mut without_hash = file.clone();
    without_hash["hashes"] = json!({});
    for broken in [forged, without_hash, json!({})] {
        let failed = binh.download_file(broken, None, &target, &received).await;
        assert!(matches!(failed, Err(BridgeError::BrokenFile)), "{failed:?}");
        kept();
    }
    for failure in [Failure::Cut(4 << 20), Failure::Status("404 Not Found")] {
        proxy.fail("/media/", failure);
        let failed = binh.download_file(file.clone(), None, &target, &received);
        let failed = failed.await;
        assert!(matches!(failed, Err(BridgeError::Sdk(_))), "{failed:?}");
        kept();
    }
    proxy.heal();
    // Also a whole file does not take the place of another.
    let failed = binh.download_file(file.clone(), None, &target, &received);
    let failed = failed.await;
    assert!(matches!(failed, Err(BridgeError::Sdk(_))), "{failed:?}");
    kept();
    std::fs::remove_file(&target).unwrap();

    let received = AtomicU64::new(0);
    let (one, other) = tokio::join!(
        binh.download_file(file.clone(), None, &target, &received),
        binh.download_file(file.clone(), None, &target, &received),
    );
    assert!(one.is_ok() != other.is_ok(), "{one:?} {other:?}");
    assert_eq!(names(&folder), ["a file"]);
    assert!(std::fs::read(&target).unwrap() == video);
    assert_eq!(received.into_inner(), 2 * video.len() as u64);

    let nowhere = folder.path().join("no folder/a file");
    let received = AtomicU64::new(0);
    let failed = binh.download_file(file, None, &nowhere, &received).await;
    assert!(matches!(failed, Err(BridgeError::Sdk(_))), "{failed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_given_up_leaves_nothing() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let folder = tempfile::tempdir().unwrap();
    let target = folder.path().join("a file");
    let video = large();
    let file = an.upload_encrypted(video.clone()).await.unwrap();

    // In the middle, and with all of it here but not yet checked.
    for (failure, all) in [
        (Some(Failure::Stall(4 << 20)), 3 << 20),
        (None, video.len() as u64),
    ] {
        proxy.heal();
        if let Some(failure) = failure {
            proxy.fail("/media/", failure);
        }
        let received = AtomicU64::new(0);
        let arrived = async {
            while received.load(Ordering::Relaxed) < all {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            biased;
            () = arrived => {}
            done = binh.download_file(file.clone(), None, &target, &received) => panic!("{done:?}"),
        }
        eventually("nothing is left", || async { names(&folder).is_empty() }).await;
        // Nor does it come later.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(names(&folder).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_is_written_out_again_without_network() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let folder = tempfile::tempdir().unwrap();
    let target = folder.path().join("a file");
    let file = an.upload_encrypted(b"a document".to_vec()).await.unwrap();
    let received = AtomicU64::new(0);
    binh.download_file(file.clone(), Some(10), &target, &received)
        .await
        .unwrap();
    std::fs::remove_file(&target).unwrap();
    proxy.fail("/media/", Failure::Break);
    binh.download_file(file.clone(), Some(10), &target, &received)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"a document");
    std::fs::remove_file(&target).unwrap();
    assert_eq!(
        binh.download_encrypted(file.clone()).await.unwrap(),
        b"a document"
    );
    // The store is not asked for one that would fill the memory.
    let failed = binh.download_file(file.clone(), Some(21 << 20), &target, &received);
    assert!(matches!(failed.await, Err(BridgeError::Sdk(_))));
    proxy.heal();

    // The same error as for one the store does not have.
    let mut without_hash = file.clone();
    without_hash["hashes"] = json!({});
    let mut forged = file;
    forged["hashes"]["sha256"] = json!("47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU");
    for broken in [without_hash, forged] {
        let failed = binh.download_encrypted(broken.clone()).await;
        assert!(matches!(failed, Err(BridgeError::BrokenFile)), "{failed:?}");
        let failed = binh.download_file(broken, None, &target, &received).await;
        assert!(matches!(failed, Err(BridgeError::BrokenFile)), "{failed:?}");
    }

    let empty = an.upload_encrypted(Vec::new()).await.unwrap();
    binh.download_file(empty, None, &target, &received)
        .await
        .unwrap();
    assert!(std::fs::read(&target).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_comes_from_a_homeserver_before_authenticated_media() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    proxy.fail("/versions", Failure::Answer(r#"{"versions":["v1.10"]}"#));
    let an = server.device("an", "AN1").await;
    let folder = tempfile::tempdir().unwrap();
    let target = folder.path().join("a file");
    let file = an.upload_encrypted(b"a document".to_vec()).await.unwrap();
    let received = AtomicU64::new(0);
    proxy.fail(
        "/client/v1/media/download/",
        Failure::Status("404 Not Found"),
    );
    an.download_file(file, None, &target, &received)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"a document");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_upload_limit_is_not_waited_for_without_end() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    proxy.fail("/media/", Failure::Status("502 Bad Gateway"));
    let limit = tokio::time::timeout(Duration::from_secs(45), an.max_upload_size());
    assert!(limit.await.expect("it gives up").is_err());
    proxy.heal();
    assert_eq!(an.max_upload_size().await.unwrap(), 24 << 20);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_uploaded_already_says_so_when_the_room_is_opened_again() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let uploaded = |shown: &Shown| shown.pending.first().map(|message| message.uploaded);
    // Of an empty one the SDK tells no progress.
    for (count, size) in [1000, 0].into_iter().enumerate() {
        let shown = timeline(&an, &room_id);
        proxy.fail("/send/m.room.encrypted/", Failure::Break);
        let sent = an.send_file(&room_id, file("a.txt", "text/plain", vec![1; size]), None);
        sent.await.unwrap();
        becomes("it is uploaded", &shown, |shown| {
            uploaded(shown) == Some(Some(100))
        })
        .await;
        proxy.failed.lock().unwrap().clear();
        eventually("its message does not go", || async {
            !proxy.failed.lock().unwrap().is_empty()
        })
        .await;
        let again = timeline(&an, &room_id);
        becomes("it is pending", &again, |shown| !shown.pending.is_empty()).await;
        assert_eq!(uploaded(&*again.lock().await), Some(Some(100)));
        proxy.heal();
        becomes("it arrives", &again, |shown| {
            shown.arrived().len() == count + 1 && shown.pending.is_empty()
        })
        .await;
    }
}

/// As when the app stops waiting, or something panics.
#[tokio::test(flavor = "multi_thread")]
async fn sending_at_once_that_is_given_up_leaves_the_queue_open() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&an, &room_id);
    let content = json!({ "msgtype": "m.text", "body": "bỏ dở" });
    proxy.fail("/send/m.room.encrypted", Failure::Silence);
    let given_up = an.send_now(&room_id, "m.room.message", &content, "now-1");
    assert!(
        tokio::time::timeout(Duration::from_secs(3), given_up)
            .await
            .is_err()
    );
    assert!(!proxy.failed.lock().unwrap().is_empty());
    proxy.heal();
    send(&an, &room_id, "sau đó").await;
    becomes("the queue goes on", &shown, |shown| {
        shown.pending.is_empty() && !shown.arrived().is_empty()
    })
    .await;
    an.send_now(&room_id, "m.room.message", &content, "now-1")
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn content_that_is_no_object_is_refused() {
    let server = Homeserver::start().await;
    let (an, binh) = pair(&server).await;
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&an, &room_id);
    for content in [json!(null), json!("x"), json!([1])] {
        for event_type in ["m.room.message", "test.other"] {
            assert!(an.send(&room_id, event_type, &content).await.is_err());
            let sent = an.send_now(&room_id, event_type, &content, "now-1");
            assert!(sent.await.is_err());
        }
    }
    assert!(shown.lock().await.pending.is_empty());
    send(&an, &room_id, "sau đó").await;
    becomes("the queue goes on", &shown, |shown| {
        shown.pending.is_empty() && !shown.arrived().is_empty()
    })
    .await;
}
