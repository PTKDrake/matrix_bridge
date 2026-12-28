mod support;

use matrix_bridge::{
    BridgeClient, BridgeError,
    matrix_sdk::{RoomState, ruma::OwnedRoomId},
};
use serde_json::json;
use support::{Homeserver, eventually, reads};

async fn open(
    client: &BridgeClient,
    other: &BridgeClient,
    alias: &str,
) -> matrix_bridge::Result<OwnedRoomId> {
    let other = other.sdk().user_id().unwrap();
    client
        .open_direct_room(
            other,
            alias,
            &json!({ "events": { "m.room.pinned_events": 0 } }),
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
