mod support;

use matrix_bridge::{BridgeClient, BridgeError, DeviceTrust, Message, matrix_sdk::ruma::EventId};
use serde_json::json;
use support::{Homeserver, JWT_LOGIN, encrypted_room, eventually, invite, read, reads, token};

#[tokio::test(flavor = "multi_thread")]
async fn two_people_read_each_other() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::NoIdentity);
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    assert!(matches!(
        an.create_identity().await,
        Err(BridgeError::IdentityExists)
    ));

    let room = encrypted_room(&an, &binh).await;
    let first = an.send_text(&room, "Chào Bình").await.unwrap();
    reads(&binh, &room, &first, "Chào Bình").await;
    let second = binh.send_text(&room, "Chào An").await.unwrap();
    reads(&an, &room, &second, "Chào An").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_identity_left_half_way_is_finished_by_the_device_that_began_it() {
    let server = Homeserver::start().await;
    for with_backup in [false, true] {
        let user = if with_backup { "binh" } else { "an" };
        let first = server.device(user, &format!("{user}1")).await;
        let encryption = first.sdk().encryption();
        encryption.bootstrap_cross_signing(None).await.unwrap();
        if with_backup {
            encryption.backups().create().await.unwrap();
        }

        let other = server.device(user, &format!("{user}2")).await;
        assert_eq!(other.trust().await.unwrap(), DeviceTrust::Unverified);
        assert!(matches!(
            other.create_identity().await,
            Err(BridgeError::IdentityExists)
        ));

        assert_eq!(first.trust().await.unwrap(), DeviceTrust::NoIdentity);
        let recovery_key = first.create_identity().await.unwrap();
        assert_eq!(first.trust().await.unwrap(), DeviceTrust::Verified);
        assert!(encryption.backups().are_enabled().await);
        other.recover(&recovery_key).await.unwrap();
        assert_eq!(other.trust().await.unwrap(), DeviceTrust::Verified);
        assert!(other.sdk().encryption().backups().are_enabled().await);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn devices_that_start_together_get_one_identity() {
    let server = Homeserver::start().await;
    for round in 0..4 {
        let user = format!("an{round}");
        let (one, two) = (
            server.device(&user, &format!("ONE{round}")).await,
            server.device(&user, &format!("TWO{round}")).await,
        );
        let results = tokio::join!(one.create_identity(), two.create_identity());
        let (key, loser) = match results {
            (Ok(key), Err(BridgeError::IdentityExists)) => (key, two),
            (Err(BridgeError::IdentityExists), Ok(key)) => (key, one),
            other => panic!("not one identity: {other:?}"),
        };
        assert_eq!(loser.trust().await.unwrap(), DeviceTrust::Unverified);
        loser.recover(&key).await.unwrap();
        assert_eq!(loser.trust().await.unwrap(), DeviceTrust::Verified);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_nobody_verified_neither_reads_nor_sends_until_it_gets_the_recovery_key() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    let recovery_key = an.create_identity().await.unwrap();
    let key_of_binh = binh.create_identity().await.unwrap();
    let room = encrypted_room(&an, &binh).await;
    let before = binh.send_text(&room, "trước khi có máy mới").await.unwrap();
    reads(&an, &room, &before, "trước khi có máy mới").await;

    let new = server.device("an", "AN2").await;
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);
    assert!(matches!(
        new.create_identity().await,
        Err(BridgeError::IdentityExists)
    ));
    eventually("the new device knows the room", || async {
        new.sdk().get_room(&room).is_some()
    })
    .await;
    let after = binh.send_text(&room, "sau khi có máy mới").await.unwrap();
    reads(&an, &room, &after, "sau khi có máy mới").await;
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert_eq!(read(&new, &room, &before).await, None);
    assert_eq!(read(&new, &room, &after).await, None);
    assert!(matches!(
        new.send_text(&room, "x").await,
        Err(BridgeError::NotVerified)
    ));

    for not_a_key in [
        "",
        "mật khẩu của tôi",
        "EsTc 5rr1 4Jhp 6bbb 6bbb 6bbb 6bbb 6bbb 6bbb 6bbb 6bbb 6bbb",
        &recovery_key[..recovery_key.len() - 1],
    ] {
        assert!(matches!(
            new.recover(not_a_key).await,
            Err(BridgeError::MalformedRecoveryKey)
        ));
    }
    assert!(matches!(
        new.recover(&key_of_binh).await,
        Err(BridgeError::WrongRecoveryKey)
    ));
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);

    // As a file or a password manager may give it back.
    new.recover(&format!("{}\r\n", recovery_key.replace(' ', "")))
        .await
        .unwrap();
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Verified);
    reads(&new, &room, &before, "trước khi có máy mới").await;
    reads(&new, &room, &after, "sau khi có máy mới").await;
    let sent = new.send_text(&room, "từ máy mới").await.unwrap();
    reads(&binh, &room, &sent, "từ máy mới").await;

    let replaced = new.new_recovery_key().await.unwrap();
    let third = server.device("an", "AN3").await;
    assert!(matches!(
        third.recover(&recovery_key).await,
        Err(BridgeError::WrongRecoveryKey)
    ));
    third.recover(&replaced).await.unwrap();
    reads(&third, &room, &before, "trước khi có máy mới").await;
}

/// A device ignores the verification request of one it has not heard of.
async fn knows(device: &BridgeClient, other: &str) {
    eventually("the verified device knows the new one", || async {
        let user = device.sdk().user_id().unwrap();
        let encryption = device.sdk().encryption();
        let known = encryption.get_device(user, other.into()).await;
        known.unwrap().is_some()
    })
    .await;
}

/// `new_shows`: the new device shows the code and the verified one scans it, or the other way round.
async fn verify_with_qr(new_shows: bool) {
    let mut server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&an, &binh).await;
    let before = binh.send_text(&room, "lịch sử").await.unwrap();
    reads(&an, &room, &before, "lịch sử").await;

    let new = server.device("an", "AN2").await;
    knows(&an, "AN2").await;
    let mut incoming = an.incoming_verifications();
    let new_flow = new.request_verification().await.unwrap();
    let request = tokio::time::timeout(std::time::Duration::from_secs(20), incoming.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request.device_id, "AN2");
    let old_flow = request.accept().await.unwrap();
    let methods = new_flow.ready().await.unwrap();
    assert!(methods.iter().any(|method| method == "m.qr_code.scan.v1"));
    assert!(!methods.iter().any(|method| method == "m.sas.v1"));
    old_flow.ready().await.unwrap();

    let (shower, scanner) = if new_shows {
        (&new_flow, &old_flow)
    } else {
        (&old_flow, &new_flow)
    };
    let (code, shown) = shower.show_qr().await.unwrap();
    assert!(matches!(
        scanner.scan_qr(b"https://example.com").await,
        Err(BridgeError::InvalidQrCode)
    ));
    let scanned = scanner.scan_qr(&code).await.unwrap();
    shown.scanned().await.unwrap();
    assert_ne!(
        new.trust().await.unwrap(),
        DeviceTrust::Verified,
        "not before the user confirms the scan"
    );
    shown.confirm().await.unwrap();
    shown.done().await.unwrap();
    scanned.done().await.unwrap();

    // Nobody asks `trust` before: what the device has must do.
    reads(&new, &room, &before, "lịch sử").await;
    // The SDK asks for the private keys beside telling that the scan is done. The old device refuses what comes first,
    // and the SDK does not ask again, so one that scanned may stay without a key. It can send all the same.
    eventually("the new device has the identity", || async {
        let encryption = new.sdk().encryption();
        let status = encryption.cross_signing_status().await.unwrap();
        let device = encryption.get_own_device().await.unwrap().unwrap();
        device.is_cross_signed_by_owner() && (status.is_complete() || !new_shows)
    })
    .await;
    server.stop();
    let content = json!({ "msgtype": "m.text", "body": "khi mất mạng" });
    new.send(&room, "m.room.message", &content).await.unwrap();
    new.send_file(&room, "a.txt", "text/plain", vec![1])
        .await
        .unwrap();
    server.start_again().await;

    eventually("the new device is verified", || async {
        new.trust().await.unwrap() == DeviceTrust::Verified
    })
    .await;
    reads(&new, &room, &before, "lịch sử").await;
    let sent = new.send_text(&room, "từ máy mới").await.unwrap();
    reads(&binh, &room, &sent, "từ máy mới").await;
}

/// As when the first request never arrived: the second must stand, not end with the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_device_asks_for_verification_again() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    knows(&old, "AN2").await;
    let mut incoming = old.incoming_verifications();

    let first = new.request_verification().await.unwrap();
    let second = new.request_verification().await.unwrap();
    assert!(matches!(
        first.ready().await,
        Err(BridgeError::VerificationCancelled(_))
    ));
    tokio::select! {
        ready = second.ready() => assert!(ready.is_ok()),
        // The first one may come before the news that it ended.
        () = async {
            while let Ok(request) = incoming.recv().await {
                let _ = request.accept().await;
            }
        } => panic!("the device stopped"),
        () = tokio::time::sleep(std::time::Duration::from_secs(20)) => panic!("nobody answered"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_verified_device_scans_the_code_of_a_new_one() {
    verify_with_qr(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_device_scans_the_code_of_a_verified_one() {
    verify_with_qr(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resetting_the_identity_takes_authentication_and_unverifies_the_other_devices() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let old_key = old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;

    let reset = new.reset_identity().await.unwrap();
    let session = reset
        .auth_session()
        .unwrap()
        .expect("the homeserver asks for authentication");
    let new_key = new
        .finish_reset(
            reset,
            json!({ "type": JWT_LOGIN, "session": session, "token": token("an") }),
        )
        .await
        .unwrap();
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Verified);
    assert_eq!(old.trust().await.unwrap(), DeviceTrust::Unverified);
    assert!(matches!(
        old.recover(&old_key).await,
        Err(BridgeError::WrongRecoveryKey)
    ));
    old.recover(&new_key).await.unwrap();
    eventually("the old device is verified again", || async {
        old.trust().await.unwrap() == DeviceTrust::Verified
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_keeps_its_identity_after_a_restart_and_its_store_is_encrypted() {
    let server = Homeserver::start().await;
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let session = server.session("an", "AN1").await;
    let an = server.open("AN1", "right").await.unwrap();
    an.restore(session.clone()).await.unwrap();
    an.start_sync();
    an.create_identity().await.unwrap();
    let room = encrypted_room(&an, &binh).await;
    let message = binh
        .send_text(&room, "bí mật không được nằm trên đĩa")
        .await
        .unwrap();
    reads(&an, &room, &message, "bí mật không được nằm trên đĩa").await;
    an.stop_sync().await;
    drop(an);

    assert!(server.open("AN1", "wrong").await.is_err());
    for entry in std::fs::read_dir(server.store("AN1")).unwrap() {
        // SQLite removes its write-ahead log when the last connection closes.
        let Ok(bytes) = std::fs::read(entry.unwrap().path()) else {
            continue;
        };
        for secret in ["bí mật không được", session.access_token.as_str()] {
            assert!(
                !bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes())
            );
        }
    }

    let an = server.open("AN1", "right").await.unwrap();
    an.restore(session).await.unwrap();
    an.start_sync();
    assert_eq!(an.trust().await.unwrap(), DeviceTrust::Verified);
    reads(&an, &room, &message, "bí mật không được nằm trên đĩa").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_member_invited_later_reads_the_history_shared_with_the_invitation() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    let chi = server.device("chi", "CHI1").await;
    for device in [&an, &binh, &chi] {
        device.create_identity().await.unwrap();
    }
    let room = encrypted_room(&an, &binh).await;
    let before = an.send_text(&room, "trước khi Chi vào").await.unwrap();
    reads(&binh, &room, &before, "trước khi Chi vào").await;
    invite(&an, &chi, &room).await;
    reads(&chi, &room, &before, "trước khi Chi vào").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_was_not_running_decrypts_the_message_a_push_announces() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    an.create_identity().await.unwrap();
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&an, &binh).await;
    let first = an.send_text(&room, "trước").await.unwrap();
    reads(&binh, &room, &first, "trước").await;
    binh.stop_sync().await;
    drop(binh);

    // A new Megolm session: the key reaches Bình only in a sync Bình has not run yet.
    an.sdk()
        .get_room(&room)
        .unwrap()
        .discard_room_key()
        .await
        .unwrap();
    let pushed = an.send_text(&room, "thông báo").await.unwrap();

    let woken = server.open("BINH1", "store key").await.unwrap();
    woken
        .restore(server.session("binh", "BINH1").await)
        .await
        .unwrap();
    let pushed_id = EventId::parse(&pushed).unwrap();
    assert_eq!(
        woken.message(&room, &pushed_id).await.unwrap(),
        Message::Undecryptable
    );
    let started = std::time::Instant::now();
    let message = woken
        .notification(&room, &EventId::parse(&pushed).unwrap())
        .await
        .unwrap();
    let Message::Content(event) = message else {
        panic!("{message:?}");
    };
    assert_eq!(event["content"]["body"], "thông báo");
    eprintln!("decrypted after {:?}", started.elapsed());
}
