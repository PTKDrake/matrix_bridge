mod support;

use std::{sync::Arc, time::Duration};

use matrix_bridge::{
    BridgeClient, Message, TimelineItem,
    matrix_sdk::ruma::{
        EventId, RoomId, TransactionId, api::client::message::send_message_event,
        events::room::message::RoomMessageEventContent,
    },
};
use serde_json::json;
use support::{Homeserver, encrypted_room, eventually, reads};
use tokio::sync::Mutex;

/// The timeline as an app has it after applying every update.
#[derive(Default)]
struct Shown {
    items: Vec<TimelineItem>,
    typing: Vec<String>,
    /// How many items the last update brought.
    last_update: usize,
}

fn timeline(client: &BridgeClient, room_id: &RoomId) -> Arc<Mutex<Shown>> {
    let mut updates = client.timeline(room_id).unwrap();
    let shown = Arc::new(Mutex::new(Shown::default()));
    let filled = shown.clone();
    tokio::spawn(async move {
        while let Some(update) = updates.recv().await {
            let mut shown = filled.lock().await;
            shown.last_update = update.items.len();
            let end = update.index + update.removed;
            shown.items.splice(update.index..end, update.items);
            shown.typing = update.typing;
        }
    });
    shown
}

async fn becomes(what: &str, shown: &Mutex<Shown>, check: impl Fn(&Shown) -> bool) {
    for _ in 0..120 {
        if check(&*shown.lock().await) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let shown = shown.lock().await;
    panic!(
        "did not happen: {what}; the messages are {:#?}",
        messages(&shown)
    );
}

fn body(item: &TimelineItem) -> Option<&str> {
    match item.message.as_ref()? {
        Message::Content(event) => event["content"]["body"].as_str(),
        _ => None,
    }
}

/// Everything but the state events a new room begins with.
fn messages(shown: &Shown) -> Vec<&TimelineItem> {
    shown
        .items
        .iter()
        .filter(|item| {
            !matches!(&item.message, Some(Message::Content(event)) if event.get("state_key").is_some())
        })
        .collect()
}

fn bodies(shown: &Shown) -> Vec<Option<&str>> {
    messages(shown).into_iter().map(body).collect()
}

fn reader_ids(item: &TimelineItem) -> Vec<&str> {
    item.readers
        .iter()
        .map(|reader| reader.user_id.as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeline_follows_what_happens_to_its_messages() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let an_room = an.sdk().get_room(&room_id).unwrap();
    let binh_room = binh.sdk().get_room(&room_id).unwrap();
    let (an_shown, binh_shown) = (timeline(&an, &room_id), timeline(&binh, &room_id));

    let first = an.send_text(&room_id, "Chào Bình").await.unwrap();
    let second = an.send_text(&room_id, "Họp lúc 3 giờ").await.unwrap();
    becomes("the messages in order", &binh_shown, |shown| {
        bodies(shown) == [Some("Chào Bình"), Some("Họp lúc 3 giờ")]
            && messages(shown).iter().all(|item| {
                item.sender == "@an:bridge.test"
                    && item.is_encrypted
                    && !item.is_edited
                    && item.sent_at > 0
            })
    })
    .await;
    // The room and its members are told as well.
    assert!(binh_shown.lock().await.items.iter().any(|item| {
        matches!(&item.message, Some(Message::Content(event)) if event["type"] == "m.room.member")
            && !item.is_encrypted
    }));

    // Read up to the first only, then all.
    binh.mark_read_to(&room_id, &EventId::parse(&first).unwrap(), false)
        .await
        .unwrap();
    becomes("who read how far", &an_shown, |shown| {
        let messages = messages(shown);
        reader_ids(messages[0]) == ["@binh:bridge.test"]
            && messages[0].readers[0].at.is_some()
            && reader_ids(messages[1]) == ["@an:bridge.test"]
    })
    .await;
    binh.mark_read_to(&room_id, &EventId::parse(&second).unwrap(), false)
        .await
        .unwrap();
    becomes("both read all", &an_shown, |shown| {
        let messages = messages(shown);
        messages[0].readers.is_empty()
            && reader_ids(messages[1]) == ["@an:bridge.test", "@binh:bridge.test"]
    })
    .await;

    // An answer, edited: it stays in its place and still says what it answers.
    let answer = binh_room
        .send_raw(
            "m.room.message",
            json!({
                "msgtype": "m.text",
                "body": "Ok",
                "m.relates_to": { "m.in_reply_to": { "event_id": second } },
            }),
        )
        .await
        .unwrap()
        .response
        .event_id;
    let third = an.send_text(&room_id, "Phòng 2 nhé").await.unwrap();
    let edit = |target: &str, text: &str| {
        json!({
            "msgtype": "m.text",
            "body": format!("* {text}"),
            "m.new_content": { "msgtype": "m.text", "body": text },
            "m.relates_to": { "rel_type": "m.replace", "event_id": target },
        })
    };
    binh_room
        .send_raw("m.room.message", edit(answer.as_str(), "Ok, em tới"))
        .await
        .unwrap();
    // Nobody edits the message of someone else.
    binh_room
        .send_raw("m.room.message", edit(&third, "Phòng 9 nhé"))
        .await
        .unwrap();
    an_room
        .send_raw(
            "m.reaction",
            json!({ "m.relates_to": { "rel_type": "m.annotation", "event_id": answer, "key": "👍" } }),
        )
        .await
        .unwrap();
    becomes(
        "the edit and the reaction are on the message",
        &an_shown,
        |shown| {
            let messages = messages(shown);
            messages.len() == 4
                && body(messages[2]) == Some("Ok, em tới")
                && messages[2].is_edited
                && matches!(&messages[2].message, Some(Message::Content(event))
                if event["content"]["m.relates_to"]["m.in_reply_to"]["event_id"] == second.as_str())
                && messages[2].reactions.len() == 1
                && messages[2].reactions[0].key == "👍"
                && messages[2].reactions[0].sender == "@an:bridge.test"
        },
    )
    .await;
    // Another message shows that the refused edit has arrived too.
    binh.send_text(&room_id, "Xong").await.unwrap();
    becomes("one more message", &an_shown, |shown| {
        bodies(shown).last() == Some(&Some("Xong"))
    })
    .await;
    {
        let shown = an_shown.lock().await;
        let refused = messages(&shown)[3];
        assert_eq!(
            (body(refused), refused.is_edited),
            (Some("Phòng 2 nhé"), false)
        );
        assert!(shown.last_update < 4, "only what changed is told");
    }

    let reaction = messages(&*an_shown.lock().await)[2].reactions[0]
        .event_id
        .clone();
    an_room
        .redact(&EventId::parse(&reaction).unwrap(), None, None)
        .await
        .unwrap();
    an_room
        .redact(&EventId::parse(&second).unwrap(), None, None)
        .await
        .unwrap();
    becomes("taken back", &binh_shown, |shown| {
        let messages = messages(shown);
        messages.len() == 5
            && messages[2].reactions.is_empty()
            && messages[1].message.is_none()
            && messages[1].taken_back.as_ref().is_some_and(|taken_back| {
                taken_back.by == "@an:bridge.test" && taken_back.at >= messages[1].sent_at
            })
    })
    .await;

    // A message in clear is told for what it is.
    an.sdk()
        .send(
            send_message_event::v3::Request::new(
                room_id.clone(),
                TransactionId::new(),
                &RoomMessageEventContent::text_plain("Không mã hóa"),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    becomes("a message in clear", &binh_shown, |shown| {
        messages(shown)
            .last()
            .is_some_and(|item| body(item) == Some("Không mã hóa") && !item.is_encrypted)
    })
    .await;

    an_room.typing_notice(true).await.unwrap();
    becomes("someone is typing", &binh_shown, |shown| {
        shown.typing == ["@an:bridge.test"]
    })
    .await;
    assert!(an_shown.lock().await.typing.is_empty());
    an_room.typing_notice(false).await.unwrap();
    becomes("nobody is typing", &binh_shown, |shown| {
        shown.typing.is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn older_messages_come_in_pages() {
    let mut server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    let recovery_key = an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&binh, &an).await;

    // A device that was away while the others wrote and the user read elsewhere.
    let session = server.session("an", "AN2").await;
    let away = server.open("AN2", "store key").await.unwrap();
    away.restore(session.clone()).await.unwrap();
    away.start_sync();
    away.recover(&recovery_key).await.unwrap();
    eventually("the room", || async {
        away.sdk().get_room(&room_id).is_some()
    })
    .await;
    away.stop_sync().await;
    let mut last = String::new();
    for number in 1..=120 {
        last = binh
            .send_text(&room_id, &format!("Tin {number}"))
            .await
            .unwrap();
    }
    reads(&an, &room_id, &last, "Tin 120").await;
    // The SDK looks back by itself until what was read, to count what was not.
    an.mark_read_to(&room_id, &EventId::parse(&last).unwrap(), false)
        .await
        .unwrap();
    away.start_sync();
    let shown = timeline(&away, &room_id);
    becomes("the newest messages", &shown, |shown| {
        bodies(shown).last() == Some(&Some("Tin 120"))
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(messages(&*shown.lock().await).len() < 60);

    let mut pages = 0;
    while away.load_older(&room_id, 30).await.unwrap() {
        pages += 1;
        assert!(pages < 20, "the start is never reached");
    }
    assert!(pages > 1);
    let expected: Vec<_> = (1..=120).map(|number| format!("Tin {number}")).collect();
    becomes("everything, in order and once", &shown, |shown| {
        bodies(shown)
            .into_iter()
            .flatten()
            .eq(expected.iter().map(String::as_str))
            && messages(shown).len() == 120
    })
    .await;

    // With no network the messages come from the store.
    away.stop_sync().await;
    drop(away);
    server.stop();
    let again = server.open("AN2", "store key").await.unwrap();
    again.restore(session).await.unwrap();
    let shown = timeline(&again, &room_id);
    becomes("the stored messages", &shown, |shown| {
        bodies(shown).last() == Some(&Some("Tin 120"))
    })
    .await;
    while again.load_older(&room_id, 30).await.unwrap() {}
    becomes("all of them", &shown, |shown| {
        bodies(shown).first() == Some(&Some("Tin 1"))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_become_readable_once_their_keys_come() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    let recovery_key = an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&binh, &an).await;
    binh.send_text(&room_id, "Bí mật").await.unwrap();
    let last = binh.send_text(&room_id, "Bí mật nữa").await.unwrap();
    reads(&an, &room_id, &last, "Bí mật nữa").await;

    let new = server.device("an", "AN2").await;
    eventually("the room", || async {
        new.sdk().get_room(&room_id).is_some()
    })
    .await;
    let shown = timeline(&new, &room_id);
    becomes("no key yet", &shown, |shown| {
        let messages = messages(shown);
        messages.len() == 2
            && messages
                .iter()
                .all(|item| item.message == Some(Message::Undecryptable) && item.is_encrypted)
    })
    .await;
    new.recover(&recovery_key).await.unwrap();
    becomes("decrypted later", &shown, |shown| {
        bodies(shown) == [Some("Bí mật"), Some("Bí mật nữa")]
    })
    .await;
}
