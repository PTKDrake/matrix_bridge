mod support;

use std::{sync::Arc, time::Duration};

use matrix_bridge::{
    BridgeClient, Message, RoomsRequest, TimelineItem,
    matrix_sdk::ruma::{
        EventId, RoomId, TransactionId,
        api::client::message::send_message_event,
        events::{
            receipt::{ReceiptThread, ReceiptType},
            room::message::RoomMessageEventContent,
        },
    },
};
use serde_json::json;
use support::{Failure, Homeserver, Proxy, encrypted_room, eventually, reads};
use tokio::sync::Mutex;

/// The timeline as an app has it after applying every update.
#[derive(Default)]
struct Shown {
    items: Vec<TimelineItem>,
    typing: Vec<String>,
    /// How many items the last update brought.
    last_update: usize,
    /// The fewest messages there were since the test last looked.
    fewest: usize,
    cuts: usize,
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
            shown.fewest = shown.fewest.min(messages(&shown).len());
            shown.cuts += usize::from(update.was_cut);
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
            "m.new_content": {
                "msgtype": "m.text",
                "body": text,
                "m.relates_to": { "m.in_reply_to": { "event_id": "$other" } },
            },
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

    // An edit cannot make a message an answer.
    let last = binh.send_text(&room_id, "Mai nhé").await.unwrap();
    binh_room
        .send_raw("m.room.message", edit(&last, "Mốt nhé"))
        .await
        .unwrap();
    becomes("an edit is only an edit", &an_shown, |shown| {
        matches!(&messages(shown).last().unwrap().message, Some(Message::Content(event))
            if event["content"]["body"] == "Mốt nhé" && event["content"].get("m.relates_to").is_none())
    })
    .await;

    // What happened to the room is no message, taken back or saying it edits one.
    let topic = an_room.set_room_topic("Họp").await.unwrap().event_id;
    an_room.redact(&topic, None, None).await.unwrap();
    an_room
        .send_state_event_raw("test.state", "", edit(&last, "Ẩn"))
        .await
        .unwrap();
    becomes("changes of the room", &binh_shown, |shown| {
        let of_type = |event_type: &str| {
            shown.items.iter().find(|item| {
                matches!(&item.message, Some(Message::Content(event)) if event["type"] == event_type)
            })
        };
        of_type("m.room.topic").is_some_and(|item| item.taken_back.is_some())
            && of_type("test.state").is_some()
            && bodies(shown).last() == Some(&Some("Mốt nhé"))
    })
    .await;

    // Reading an old message again, as on another device, does not make the later ones unread.
    let own_place = |shown: &Shown| {
        shown
            .items
            .iter()
            .position(|item| reader_ids(item).contains(&"@binh:bridge.test"))
    };
    binh.mark_read_to(&room_id, &EventId::parse(&last).unwrap(), false)
        .await
        .unwrap();
    let place = own_place(&*an_shown.lock().await);
    binh.mark_read_to(&room_id, &EventId::parse(&first).unwrap(), false)
        .await
        .unwrap();
    // The homeserver tells of a receipt before the message sent after it.
    let after = an.send_text(&room_id, "Sau đó").await.unwrap();
    reads(&binh, &room_id, &after, "Sau đó").await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let receipt = binh_room
        .load_user_receipt(
            ReceiptType::Read,
            &ReceiptThread::Unthreaded,
            binh.sdk().user_id().unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_ne!(receipt.0, first);
    assert!(own_place(&*an_shown.lock().await) >= place);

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
    // Opened before, the timeline would join the new messages with what it told.
    eventually("the sync", || async {
        let cache = away.sdk().event_cache().unwrap();
        let events = cache
            .room(&room_id)
            .await
            .unwrap()
            .0
            .events()
            .await
            .unwrap();
        events
            .iter()
            .any(|event| event.event_id().is_some_and(|id| id == last.as_str()))
    })
    .await;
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

#[tokio::test(flavor = "multi_thread")]
async fn missing_many_messages_does_not_lose_those_before() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&binh, &an).await;
    let send = async |numbers: std::ops::RangeInclusive<usize>| {
        let mut last = String::new();
        for number in numbers {
            last = binh
                .send_text(&room_id, &format!("Tin {number}"))
                .await
                .unwrap();
        }
        EventId::parse(&last).unwrap()
    };
    let last = send(1..=30).await;
    let shown = timeline(&an, &room_id);
    becomes("the messages", &shown, |shown| {
        bodies(shown).last() == Some(&Some("Tin 30"))
    })
    .await;
    an.mark_read_to(&room_id, &last, false).await.unwrap();
    while an.load_older(&room_id, 50).await.unwrap() {}
    eventually("all of them", || async {
        messages(&*shown.lock().await).len() == 30
    })
    .await;

    // More than one sync brings: the list stays whole, with nothing asked by the app.
    an.stop_sync().await;
    shown.lock().await.fewest = usize::MAX;
    send(31..=100).await;
    an.start_sync();
    becomes("the missed messages", &shown, |shown| {
        messages(shown).len() == 100 && bodies(shown).last() == Some(&Some("Tin 100"))
    })
    .await;
    {
        let shown = shown.lock().await;
        assert!(shown.fewest >= 30, "only {} were left", shown.fewest);
        assert_eq!(shown.cuts, 0);
    }

    // Far more: it starts again from the newest, says so, and the others can be loaded.
    an.stop_sync().await;
    send(101..=500).await;
    an.start_sync();
    becomes("the newest messages", &shown, |shown| {
        bodies(shown).last() == Some(&Some("Tin 500"))
    })
    .await;
    assert_eq!(shown.lock().await.cuts, 1);
    while an.load_older(&room_id, 50).await.unwrap() {}
    let expected: Vec<_> = (1..=500).map(|number| format!("Tin {number}")).collect();
    becomes("everything, in order and once", &shown, |shown| {
        bodies(shown)
            .into_iter()
            .eq(expected.iter().map(|text| Some(text.as_str())))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_reacts_takes_back_and_hides() {
    const HIDDEN: &str = "test.hidden";
    let mut server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&an, &room_id);
    let message = an.send_text(&room_id, "Họp lúc 3 giờ").await.unwrap();
    let message = EventId::parse(&message).unwrap();
    reads(&binh, &room_id, message.as_str(), "Họp lúc 3 giờ").await;

    let first = binh.react(&room_id, &message, "👍").await.unwrap();
    let second = binh.react(&room_id, &message, "❤️").await.unwrap();
    becomes("both reactions", &shown, |shown| {
        messages(shown).first().is_some_and(|message| {
            let reactions = &message.reactions;
            reactions.len() == 2 && reactions[0].event_id == first && reactions[1].key == "❤️"
        })
    })
    .await;
    let first = EventId::parse(&first).unwrap();
    binh.redact(&room_id, &first).await.unwrap();
    // As after an answer that was lost.
    binh.redact(&room_id, &first).await.unwrap();
    becomes("one reaction", &shown, |shown| {
        let reactions = &messages(shown)[0].reactions;
        reactions.len() == 1 && reactions[0].event_id == second
    })
    .await;

    binh.redact(&room_id, &message)
        .await
        .expect_err("the message of someone else");
    an.redact(&room_id, &message).await.unwrap();
    becomes("taken back", &shown, |shown| {
        messages(shown)[0].message.is_none()
    })
    .await;

    let again = server.device("binh", "BINH2").await;
    assert_eq!(
        binh.fetch_room_account_data(&room_id, HIDDEN)
            .await
            .unwrap(),
        None
    );
    for ids in [json!([message]), json!([message, first])] {
        let content = json!({ "event_ids": ids });
        binh.set_room_account_data(&room_id, HIDDEN, &content)
            .await
            .unwrap();
        assert_eq!(
            again
                .fetch_room_account_data(&room_id, HIDDEN)
                .await
                .unwrap(),
            Some(content)
        );
    }

    server.stop();
    let started = std::time::Instant::now();
    assert!(binh.react(&room_id, &message, "👍").await.is_err());
    assert!(
        binh.fetch_room_account_data(&room_id, HIDDEN)
            .await
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(60));
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_homeserver_tells_what_was_taken_back() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&binh, &room_id);
    let body_of = |body: &str| json!({ "msgtype": "m.text", "body": body });

    // Matrix allows no such number, but the homeserver cannot see it.
    let content = json!({ "msgtype": "m.text", "body": "bí mật", "ratio": 1.5 });
    an.send(&room_id, "m.room.message", &content).await.unwrap();
    becomes("the message", &shown, |shown| {
        bodies(shown) == [Some("bí mật")]
    })
    .await;
    let message = messages(&*shown.lock().await)[0].event_id.clone();
    let message = EventId::parse(&message).unwrap();
    an.redact(&room_id, &message).await.unwrap();
    becomes("taken back", &shown, |shown| {
        let item = messages(shown)[0];
        item.message.is_none()
            && item
                .taken_back
                .as_ref()
                .is_some_and(|taken_back| taken_back.by == "@an:bridge.test" && taken_back.at > 0)
    })
    .await;
    let mut lists = binh.rooms(RoomsRequest::default());
    let list = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let list = lists.recv().await.unwrap();
            let last = list.rooms.iter().find_map(|room| room.last_message.clone());
            if let Some(last) = last {
                return last;
            }
        }
    });
    let last = list.await.unwrap();
    assert_eq!(
        (last.event_id.as_str(), last.message),
        (message.as_str(), None)
    );

    // An encrypted event takes nothing back here: the homeserver could not check it.
    let content = json!({ "msgtype": "m.text", "body": "của An", "ratio": 1.5 });
    an.send(&room_id, "m.room.message", &content).await.unwrap();
    becomes("another message", &shown, |shown| {
        messages(shown).len() == 2
    })
    .await;
    let target = messages(&*shown.lock().await)[1].event_id.clone();
    let forged = json!({ "redacts": target, "reason": "x" });
    binh.send(&room_id, "m.room.redaction", &forged)
        .await
        .unwrap();
    binh.send(&room_id, "m.room.message", &body_of("sau"))
        .await
        .unwrap();
    becomes("what came after", &shown, |shown| {
        bodies(shown) == [None, Some("của An"), Some("sau")]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reaction_that_is_there_already_is_returned() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&binh, &room_id);
    let message = an.send_text(&room_id, "Họp lúc 3 giờ").await.unwrap();
    let message = EventId::parse(&message).unwrap();
    let first = binh.react(&room_id, &message, "👍").await.unwrap();
    becomes("the reaction", &shown, |shown| {
        messages(shown)
            .first()
            .is_some_and(|item| item.reactions.len() == 1)
    })
    .await;
    // As after an answer that was lost.
    let again = binh.react(&room_id, &message, "👍").await.unwrap();
    assert_eq!(first, again);

    // Also before a sync brought it, and among those of others.
    binh.stop_sync().await;
    let other = binh.react(&room_id, &message, "❤️").await.unwrap();
    an.react(&room_id, &message, "❤️").await.unwrap();
    assert_eq!(binh.react(&room_id, &message, "❤️").await.unwrap(), other);
    for number in 0..120 {
        an.react(&room_id, &message, &format!("{number}"))
            .await
            .unwrap();
    }
    assert_eq!(binh.react(&room_id, &message, "❤️").await.unwrap(), other);
    // One that was taken back is not there.
    let other = EventId::parse(other).unwrap();
    binh.redact(&room_id, &other).await.unwrap();
    let new = binh.react(&room_id, &message, "❤️").await.unwrap();
    assert_ne!(new, other);
    assert_eq!(binh.react(&room_id, &message, "❤️").await.unwrap(), new);
}

#[tokio::test(flavor = "multi_thread")]
async fn account_data_of_a_room_is_none_only_when_the_homeserver_says_so() {
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let an = server.device("an", "AN1").await;
    let binh = server.device("binh", "BINH1").await;
    an.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let content = json!({ "event_ids": ["$a"] });
    an.set_room_account_data(&room_id, "test.hidden", &content)
        .await
        .unwrap();
    proxy.fail("/account_data/", Failure::Status("404 Not Found"));
    let answer = an.fetch_room_account_data(&room_id, "test.hidden").await;
    assert!(answer.is_err(), "{answer:?}");
    proxy.heal();
    for content in [json!([]), json!("text"), json!(null)] {
        let refused = an.set_room_account_data(&room_id, "test.hidden", &content);
        assert!(refused.await.is_err(), "{content}");
    }
    let answer = an.fetch_room_account_data(&room_id, "test.hidden").await;
    assert_eq!(answer.unwrap(), Some(content));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_edits_pins_and_sends_at_once() {
    const PINNED: &str = "m.room.pinned_events";
    let mut server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room_id = encrypted_room(&an, &binh).await;
    let shown = timeline(&binh, &room_id);
    let message = an.send_text(&room_id, "Họp lúc 3 giờ").await.unwrap();
    reads(&binh, &room_id, &message, "Họp lúc 3 giờ").await;

    let edit = json!({
        "msgtype": "m.text",
        "body": "* Họp lúc 4 giờ",
        "m.new_content": { "msgtype": "m.text", "body": "Họp lúc 4 giờ" },
        "m.relates_to": { "rel_type": "m.replace", "event_id": message },
    });
    let sent = an
        .send_now(&room_id, "m.room.message", &edit, "edit-1")
        .await
        .unwrap();
    // As after an answer that was lost.
    let again = an
        .send_now(&room_id, "m.room.message", &edit, "edit-1")
        .await
        .unwrap();
    assert_eq!(sent, again);
    becomes("the edit", &shown, |shown| {
        let messages = messages(shown);
        messages.len() == 1
            && messages[0].is_edited
            && messages[0].is_encrypted
            && body(messages[0]) == Some("Họp lúc 4 giờ")
    })
    .await;
    let reaction = json!({
        "m.relates_to": { "rel_type": "m.annotation", "event_id": message, "key": "👍" },
    });
    an.send_now(&room_id, "m.reaction", &reaction, "reaction-1")
        .await
        .expect_err("it would go in clear");

    let pinned = json!({ "pinned": [message] });
    binh.set_room_state(&room_id, PINNED, "", &pinned)
        .await
        .expect_err("only who made the room may pin");
    an.set_room_state(&room_id, PINNED, "", &pinned)
        .await
        .unwrap();
    eventually("the pin is known", async || {
        binh.room_state(&room_id, PINNED, "")
            .await
            .unwrap()
            .as_ref()
            == Some(&pinned)
    })
    .await;

    server.stop();
    let started = std::time::Instant::now();
    assert!(
        an.send_now(&room_id, "m.room.message", &edit, "edit-2")
            .await
            .is_err()
    );
    assert!(
        an.set_room_state(&room_id, PINNED, "", &pinned)
            .await
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(90));
}
