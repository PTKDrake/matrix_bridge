mod support;

use matrix_bridge::{
    BridgeClient, BridgeError, DeviceTrust, IncomingVerification, Message, VerificationFlow,
    matrix_sdk::ruma::{EventId, serde::Raw},
};
use serde_json::json;
use support::{
    Failure, Homeserver, JWT_LOGIN, Proxy, encrypted_room, eventually, file, invite, read, reads,
    token,
};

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

/// The homeserver keeps the secret storage, and may lose or withhold what is in it.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_key_that_opens_nothing_verifies_nothing() {
    let server = Homeserver::start().await;
    let first = server.device("an", "AN1").await;
    let recovery_key = first.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    for name in ["master", "self_signing", "user_signing"] {
        let secret = format!("m.cross_signing.{name}");
        let nothing = json!({ "encrypted": {} });
        let nothing = Raw::new(&nothing).unwrap().cast_unchecked();
        let account = first.sdk().account();
        account
            .set_account_data_raw(secret.into(), nothing)
            .await
            .unwrap();
    }
    let result = new.recover(&recovery_key).await;
    assert!(
        matches!(result, Err(BridgeError::IdentityIncomplete)),
        "{result:?}"
    );
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);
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

/// The new device is signed, and has the private keys of the identity and of the key backup.
async fn holds_everything(device: &BridgeClient) {
    eventually("the new device has the identity", || async {
        let encryption = device.sdk().encryption();
        let own = encryption.get_own_device().await.unwrap().unwrap();
        let status = encryption.cross_signing_status().await.unwrap();
        own.is_cross_signed_by_owner()
            && status.is_complete()
            && encryption.backups().are_enabled().await
    })
    .await;
}

/// The verification `new` asks for and `old` accepts, as each of them sees it.
async fn verification(
    new: &BridgeClient,
    old: &BridgeClient,
) -> (VerificationFlow, VerificationFlow) {
    knows(old, new.sdk().device_id().unwrap().as_str()).await;
    let (_, mut incoming) = old.incoming_verifications();
    let new_flow = new.request_verification().await.unwrap();
    let old_flow = request_of(&mut incoming).await.accept().await.unwrap();
    new_flow.ready().await.unwrap();
    old_flow.ready().await.unwrap();
    (new_flow, old_flow)
}

async fn request_of(
    incoming: &mut tokio::sync::broadcast::Receiver<IncomingVerification>,
) -> IncomingVerification {
    tokio::time::timeout(std::time::Duration::from_secs(20), incoming.recv())
        .await
        .expect("the request arrives")
        .unwrap()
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
    let (_, mut incoming) = an.incoming_verifications();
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
    // The SDK asks for the private keys beside telling that the scan is done, and the old device refuses what comes
    // first. The new one asks again: without them it could not verify another device.
    holds_everything(&new).await;
    server.stop();
    let content = json!({ "msgtype": "m.text", "body": "khi mất mạng" });
    new.send(&room, "m.room.message", &content).await.unwrap();
    new.send_file(&room, file("a.txt", "text/plain", vec![1]), None)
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
    let (_, mut incoming) = old.incoming_verifications();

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

/// Whoever scans the code of another verification is told, and no device is signed.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_works_only_for_its_verification() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;

    let (new_flow, old_flow) = verification(&new, &old).await;
    assert_eq!(new_flow.device_id().as_deref(), Some("AN1"));
    assert_eq!(old_flow.device_id().as_deref(), Some("AN2"));
    let (first, shown) = new_flow.show_qr().await.unwrap();
    // Showing it again, as when a screen is built again, keeps the code and the verification.
    let (again, _) = new_flow.show_qr().await.unwrap();
    assert_eq!(first, again);

    // For a new code the new device asks again, which ends the verification before on both devices.
    let (next_flow, next_old_flow) = verification(&new, &old).await;
    for ended in [
        shown.scanned().await,
        new_flow.ended().await,
        old_flow.ended().await,
    ] {
        assert!(matches!(ended, Err(BridgeError::VerificationCancelled(_))));
    }
    let (code, shown) = next_flow.show_qr().await.unwrap();
    assert_ne!(first, code);
    assert!(old_flow.scan_qr(&first).await.is_err());
    assert!(matches!(
        next_old_flow.scan_qr(&first).await,
        Err(BridgeError::InvalidQrCode)
    ));
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);

    // The right code still works after that.
    let scanned = next_old_flow.scan_qr(&code).await.unwrap();
    shown.scanned().await.unwrap();
    shown.confirm().await.unwrap();
    scanned.done().await.unwrap();
    next_old_flow.ended().await.unwrap();
    next_flow.ended().await.unwrap();
    holds_everything(&new).await;
}

/// A camera reads the same code in one frame after another.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_can_be_scanned_again() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    let (new_flow, old_flow) = verification(&new, &old).await;
    let (code, shown) = new_flow.show_qr().await.unwrap();

    let (first, second) = tokio::join!(old_flow.scan_qr(&code), old_flow.scan_qr(&code));
    let (first, second) = (first.unwrap(), second.unwrap());
    // One of its own now would take the place of the scan.
    assert!(matches!(
        old_flow.show_qr().await,
        Err(BridgeError::VerificationCancelled(_))
    ));
    shown.scanned().await.unwrap();
    let third = old_flow.scan_qr(&code).await.unwrap();
    shown.confirm().await.unwrap();
    for scanned in [first, second, third] {
        tokio::time::timeout(std::time::Duration::from_secs(20), scanned.done())
            .await
            .expect("every scan ends")
            .unwrap();
    }
}

/// Two parts of an app are told of one request, and both accept it and show its code.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_accepted_twice_has_one_code() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    knows(&old, "AN2").await;
    let (_, mut incoming) = old.incoming_verifications();
    let new_flow = new.request_verification().await.unwrap();
    let early = request_of(&mut incoming).await;
    let late = old.incoming_verifications().0.unwrap();

    let (by_early, by_late) = tokio::join!(early.accept(), late.accept());
    let (by_early, by_late) = (by_early.unwrap(), by_late.unwrap());
    new_flow.ready().await.unwrap();
    let (first, second) = tokio::join!(by_early.show_qr(), by_late.show_qr());
    let ((first, shown), (second, also_shown)) = (first.unwrap(), second.unwrap());
    assert_eq!(first, second);

    let scanned = new_flow.scan_qr(&first).await.unwrap();
    shown.scanned().await.unwrap();
    shown.confirm().await.unwrap();
    // The other part may ask only now, or once all is done.
    for _ in 0..2 {
        tokio::time::timeout(std::time::Duration::from_secs(20), also_shown.scanned())
            .await
            .expect("it was scanned")
            .unwrap();
        scanned.done().await.unwrap();
        also_shown.done().await.unwrap();
    }
    by_late.ended().await.unwrap();

    // One that was declined cannot be accepted any more.
    let third = server.device("an", "AN3").await;
    knows(&old, "AN3").await;
    third.request_verification().await.unwrap();
    let request = request_of(&mut incoming).await;
    request.decline().await.unwrap();
    assert!(matches!(
        request.accept().await,
        Err(BridgeError::VerificationCancelled(_))
    ));
}

/// The stores close with the client of the SDK, so nothing but a device in use may hold it.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_device_leaves_nothing_running() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    let sdk = [&old, &new].map(|device| device.sdk().downgrade());
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&old, &binh).await;

    let (_, incoming) = old.incoming_verifications();
    let (new_flow, old_flow) = verification(&new, &old).await;
    let (code, shown) = new_flow.show_qr().await.unwrap();
    old_flow.show_qr().await.unwrap();
    let scanned = old_flow.scan_qr(&code).await.unwrap();
    shown.scanned().await.unwrap();
    shown.confirm().await.unwrap();
    scanned.done().await.unwrap();
    drop((incoming, new_flow, old_flow, shown, scanned));
    // Still listening, and nothing changes any more.
    let _changes = old.device_changes().await.unwrap();
    let _data = old.account_data_changes();
    let _identities = old.identity_changes(&room).await.unwrap();

    drop((old, new));
    eventually("both clients are gone", || async {
        sdk.iter().all(|client| client.strong_count() == 0)
    })
    .await;
}

/// Both show a code, and one of them scans the other's.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_shows_a_code_can_scan_the_other_one_instead() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;

    let (new_flow, old_flow) = verification(&new, &old).await;
    let (_, unused) = new_flow.show_qr().await.unwrap();
    let (code, shown) = old_flow.show_qr().await.unwrap();
    let scanned = new_flow.scan_qr(&code).await.unwrap();
    assert!(unused.scanned().await.is_err());
    // As when the screen is built again: the code from before is of no use now.
    assert!(matches!(
        new_flow.show_qr().await,
        Err(BridgeError::VerificationCancelled(_))
    ));
    shown.scanned().await.unwrap();
    shown.confirm().await.unwrap();
    scanned.done().await.unwrap();
    holds_everything(&new).await;
}

/// The camera of a device gives a last picture after its own code was scanned.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_comes_too_late_changes_nothing() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;

    let (new_flow, old_flow) = verification(&new, &old).await;
    let (late, _) = new_flow.show_qr().await.unwrap();
    let (code, shown) = old_flow.show_qr().await.unwrap();
    let scanned = new_flow.scan_qr(&code).await.unwrap();
    let is_late = async || {
        assert!(matches!(
            old_flow.scan_qr(&late).await,
            Err(BridgeError::InvalidQrCode)
        ));
    };
    shown.scanned().await.unwrap();
    is_late().await;
    shown.confirm().await.unwrap();
    is_late().await;
    scanned.done().await.unwrap();
    shown.done().await.unwrap();
    is_late().await;
    old_flow.ended().await.unwrap();
    holds_everything(&new).await;
}

/// Neither would confirm the scan of the other, and both would wait until the verification is too old.
#[tokio::test(flavor = "multi_thread")]
async fn two_devices_that_scan_each_other_at_once_start_again() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;

    let (new_flow, old_flow) = verification(&new, &old).await;
    let (code_of_new, _) = new_flow.show_qr().await.unwrap();
    let (code_of_old, _) = old_flow.show_qr().await.unwrap();
    // Without a sync neither is told of the scan of the other one before its own.
    new.stop_sync().await;
    old.stop_sync().await;
    let by_new = new_flow.scan_qr(&code_of_old).await.unwrap();
    let by_old = old_flow.scan_qr(&code_of_new).await.unwrap();
    new.start_sync();
    old.start_sync();
    let ended = async {
        tokio::join!(
            by_new.done(),
            by_old.done(),
            new_flow.ended(),
            old_flow.ended()
        )
    };
    let (first, second, third, fourth) =
        tokio::time::timeout(std::time::Duration::from_secs(20), ended)
            .await
            .expect("the verification ends");
    for ended in [first, second, third, fourth] {
        assert!(matches!(ended, Err(BridgeError::VerificationCancelled(_))));
    }
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);

    let (new_flow, old_flow) = verification(&new, &old).await;
    let (code, shown) = new_flow.show_qr().await.unwrap();
    let scanned = old_flow.scan_qr(&code).await.unwrap();
    shown.scanned().await.unwrap();
    shown.confirm().await.unwrap();
    scanned.done().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn either_device_can_cancel_a_verification() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    knows(&old, "AN2").await;

    // Declined before it is accepted.
    let (_, mut incoming) = old.incoming_verifications();
    let flow = new.request_verification().await.unwrap();
    request_of(&mut incoming).await.decline().await.unwrap();
    assert!(matches!(
        flow.ready().await,
        Err(BridgeError::VerificationCancelled(_))
    ));

    // By the device that shows the code, after the other one scanned it: "that was not me".
    let (new_flow, old_flow) = verification(&new, &old).await;
    let (code, shown) = new_flow.show_qr().await.unwrap();
    let scanned = old_flow.scan_qr(&code).await.unwrap();
    shown.scanned().await.unwrap();
    new_flow.cancel().await.unwrap();
    assert!(matches!(
        scanned.done().await,
        Err(BridgeError::VerificationCancelled(_))
    ));
    assert!(old_flow.ended().await.is_err());
    // Confirming late does not verify it either.
    let _ = shown.confirm().await;
    assert!(shown.done().await.is_err());
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Unverified);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_of_two_verified_devices_takes_a_request() {
    let server = Homeserver::start().await;
    let first = server.device("an", "AN1").await;
    let key = first.create_identity().await.unwrap();
    let second = server.device("an", "AN2").await;
    second.recover(&key).await.unwrap();
    let new = server.device("an", "AN3").await;
    knows(&first, "AN3").await;
    knows(&second, "AN3").await;

    let (_, mut to_first) = first.incoming_verifications();
    let (_, mut to_second) = second.incoming_verifications();
    let flow = new.request_verification().await.unwrap();
    let (by_first, by_second) = (
        request_of(&mut to_first).await,
        request_of(&mut to_second).await,
    );
    assert!(by_first.methods.contains(&"m.qr_code.scan.v1".to_owned()));
    // Who starts listening now is told as well.
    let (open, _) = second.incoming_verifications();
    assert_eq!(open.unwrap().device_id, "AN3");
    by_first.accept().await.unwrap();
    flow.ready().await.unwrap();
    assert_eq!(flow.device_id().as_deref(), Some("AN1"));
    assert!(matches!(
        by_second.ended().await,
        Err(BridgeError::VerificationTaken)
    ));
    assert!(second.incoming_verifications().0.is_none());
}

/// A device that is signed and has no private keys yet: the other one was closed right after it signed.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_without_the_private_keys_verifies_nobody_until_it_has_them() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let key = old.create_identity().await.unwrap();
    let new = server.device("an", "AN2").await;
    // Signed by hand, so nothing asked for the keys.
    knows(&old, "AN2").await;
    let encryption = old.sdk().encryption();
    let device = encryption
        .get_device(old.sdk().user_id().unwrap(), "AN2".into())
        .await
        .unwrap()
        .unwrap();
    device.verify().await.unwrap();
    eventually("the new device is signed", || async {
        new.trust().await.unwrap() == DeviceTrust::Verified
    })
    .await;

    // A new recovery key would replace one that works with one that opens nothing.
    assert!(matches!(
        new.new_recovery_key().await,
        Err(BridgeError::IdentityIncomplete)
    ));
    assert!(new.recovery_key_id(&key).await.unwrap().is_some());

    let third = server.device("an", "AN3").await;
    knows(&new, "AN3").await;
    let (_, mut incoming) = new.incoming_verifications();
    let flow = third.request_verification().await.unwrap();
    let request = request_of(&mut incoming).await;
    assert!(matches!(
        request.accept().await,
        Err(BridgeError::IdentityIncomplete)
    ));
    // Not refused for good: another device, or this one later, can still accept it.
    new.recover(&key).await.unwrap();
    request.accept().await.unwrap();
    flow.ready().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn account_data_reaches_the_other_devices() {
    const TYPE: &str = "org.example.note";
    let server = Homeserver::start().await;
    let (first, second) = (
        server.device("an", "AN1").await,
        server.device("an", "AN2").await,
    );
    assert_eq!(first.account_data(TYPE).await.unwrap(), None);
    assert_eq!(first.fetch_account_data(TYPE).await.unwrap(), None);

    let mut changes = second.account_data_changes();
    for text in ["one", "two"] {
        let content = json!({ "text": text });
        first.set_account_data(TYPE, &content).await.unwrap();
        assert_eq!(
            first.fetch_account_data(TYPE).await.unwrap(),
            Some(content.clone())
        );
        let told = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while changes.recv().await.unwrap() != TYPE {}
        });
        told.await.unwrap();
        assert_eq!(second.account_data(TYPE).await.unwrap(), Some(content));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_key_is_known_as_the_current_one_until_it_is_replaced() {
    let server = Homeserver::start().await;
    let (an, binh) = (
        server.device("an", "AN1").await,
        server.device("binh", "BINH1").await,
    );
    // Also before there is an identity.
    for not_a_key in ["", "no recovery key"] {
        assert!(matches!(
            an.recovery_key_id(not_a_key).await,
            Err(BridgeError::MalformedRecoveryKey)
        ));
    }
    let old = an.create_identity().await.unwrap();
    let of_binh = binh.create_identity().await.unwrap();
    let id = an.recovery_key_id(&old).await.unwrap().unwrap();
    let default = "m.secret_storage.default_key";
    assert_eq!(
        an.fetch_account_data(default).await.unwrap(),
        Some(json!({ "key": id }))
    );
    assert_eq!(an.recovery_key_id(&of_binh).await.unwrap(), None);
    assert!(matches!(
        an.recovery_key_id("no recovery key").await,
        Err(BridgeError::MalformedRecoveryKey)
    ));

    let other = server.device("an", "AN2").await;
    other.recover(&old).await.unwrap();
    let new = other.new_recovery_key().await.unwrap();
    assert_eq!(an.recovery_key_id(&old).await.unwrap(), None);
    let new_id = an.recovery_key_id(&new).await.unwrap().unwrap();
    assert_ne!(new_id, id);
}

/// The app notes by the ID that the user kept a key that works.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_key_is_current_only_while_it_brings_the_identity_back() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    let key = an.create_identity().await.unwrap();
    let id = an.recovery_key_id(&key).await.unwrap();
    assert!(id.is_some());
    for name in ["master", "self_signing", "user_signing"] {
        let secret = format!("m.cross_signing.{name}");
        let whole = an.fetch_account_data(&secret).await.unwrap().unwrap();
        let of_key = &whole["encrypted"][id.as_deref().unwrap()];
        let mut changed = of_key.clone();
        changed["ciphertext"] = json!("AAAA");
        for broken in [
            json!({ "encrypted": {} }),
            json!({ "encrypted": { "another": of_key } }),
            json!({ "encrypted": { id.as_deref().unwrap(): changed } }),
            json!({ "encrypted": { id.as_deref().unwrap(): "text" } }),
            json!({}),
        ] {
            an.set_account_data(&secret, &broken).await.unwrap();
            assert_eq!(an.recovery_key_id(&key).await.unwrap(), None, "{broken}");
        }
        an.set_account_data(&secret, &whole).await.unwrap();
        assert_eq!(an.recovery_key_id(&key).await.unwrap(), id);
    }

    // The keys of an identity that is no longer the one of the account.
    let mut old = Vec::new();
    for name in ["master", "self_signing", "user_signing"] {
        let secret = format!("m.cross_signing.{name}");
        let content = an.fetch_account_data(&secret).await.unwrap().unwrap();
        old.push((secret, content));
    }
    let default = "m.secret_storage.default_key";
    let reset = an.reset_identity().await.unwrap();
    let session = reset.auth_session().unwrap().unwrap();
    an.finish_reset(
        reset,
        json!({ "type": JWT_LOGIN, "session": session, "token": token("an") }),
    )
    .await
    .unwrap();
    for (secret, content) in &old {
        an.set_account_data(secret, content).await.unwrap();
    }
    an.set_account_data(default, &json!({ "key": id }))
        .await
        .unwrap();
    assert_eq!(an.recovery_key_id(&key).await.unwrap(), None);
}

/// Account data cannot be deleted, so clients leave an empty object, which is not what the type should have.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_key_is_not_current_once_the_secret_storage_is_emptied() {
    const DEFAULT: &str = "m.secret_storage.default_key";
    let server = Homeserver::start().await;
    let (an, other) = (
        server.device("an", "AN1").await,
        server.device("an", "AN2").await,
    );
    let key = an.create_identity().await.unwrap();
    let id = an.recovery_key_id(&key).await.unwrap().unwrap();
    let of_key = format!("m.secret_storage.key.{id}");
    let mut content = an.fetch_account_data(&of_key).await.unwrap().unwrap();

    // Without these any key would seem to be the right one.
    let whole = content.clone();
    content.as_object_mut().unwrap().remove("mac");
    an.set_account_data(&of_key, &content).await.unwrap();
    assert_eq!(an.recovery_key_id(&key).await.unwrap(), None);
    an.set_account_data(&of_key, &json!({})).await.unwrap();
    assert_eq!(an.recovery_key_id(&key).await.unwrap(), None);
    an.set_account_data(&of_key, &whole).await.unwrap();
    assert_eq!(an.recovery_key_id(&key).await.unwrap().as_ref(), Some(&id));

    eventually("the other device has the key", || async {
        other.account_data(DEFAULT).await.unwrap() == Some(json!({ "key": id }))
    })
    .await;
    let mut changes = other.account_data_changes();
    an.set_account_data(DEFAULT, &json!({})).await.unwrap();
    assert_eq!(an.recovery_key_id(&key).await.unwrap(), None);
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while changes.recv().await.unwrap() != DEFAULT {}
    })
    .await
    .expect("the change is told");
    // Some homeservers tell of an empty object as of nothing.
    let now = other.fetch_account_data(DEFAULT).await.unwrap();
    assert!(now.is_none_or(|now| now == json!({})));

    for content in [json!([]), json!("text"), json!(null)] {
        let refused = an.set_account_data("org.example.note", &content).await;
        assert!(refused.is_err());
    }
}

/// Other clients let the user choose a passphrase beside the recovery key.
#[tokio::test(flavor = "multi_thread")]
async fn a_passphrase_is_no_recovery_key() {
    let server = Homeserver::start().await;
    let an = server.device("an", "AN1").await;
    an.create_identity().await.unwrap();
    let store = an.sdk().encryption().secret_storage();
    let store = store
        .create_secret_store()
        .with_passphrase("mật khẩu của tôi")
        .await
        .unwrap();
    let key = store.secret_storage_key();
    assert!(an.recovery_key_id(&key).await.unwrap().is_some());
    for not_a_key in ["mật khẩu của tôi", "another passphrase"] {
        assert!(matches!(
            an.recovery_key_id(not_a_key).await,
            Err(BridgeError::MalformedRecoveryKey)
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_devices_of_the_account() {
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let key = old.create_identity().await.unwrap();
    let mut changes = old.device_changes().await.unwrap();
    server.device("binh", "BINH1").await;
    let new = server.device("an", "AN2").await;
    let mut told = async |device: &str| {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while !changes.recv().await.unwrap().iter().any(|id| id == device) {}
        })
        .await
        .expect("the change is told");
    };
    told("AN2").await;
    let devices = old.devices().await.unwrap();
    assert_eq!(devices.len(), 2);
    let find = |id: &str| {
        let device = devices.iter().find(|device| device.device_id == id);
        device.unwrap().clone()
    };
    assert!(find("AN1").is_current && find("AN1").is_verified);
    assert!(!find("AN2").is_current && !find("AN2").is_verified);
    assert_eq!(find("AN2").display_name.as_deref(), Some("Test · AN2"));
    assert!(find("AN2").last_seen_at.is_some());

    new.recover(&key).await.unwrap();
    told("AN2").await;
    eventually("the new device counts as verified", || async {
        let devices = old.devices().await.unwrap();
        devices.iter().all(|device| device.is_verified)
    })
    .await;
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

/// Whether another new device reads the history with this recovery key alone.
async fn brings_back(
    server: &Homeserver,
    device_id: &str,
    key: &str,
    room: &matrix_bridge::matrix_sdk::ruma::RoomId,
    event_id: &str,
) {
    let new = server.device("an", device_id).await;
    new.recover(key).await.unwrap();
    reads(&new, room, event_id, "lịch sử").await;
    new.stop_sync().await;
}

/// `recover` gets the keys of the identity first, and may break off before that of the backup.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_without_the_key_of_the_backup_makes_no_recovery_key() {
    const BACKUP_KEY: &str = "m.megolm_backup.v1";
    let server = Homeserver::start().await;
    let old = server.device("an", "AN1").await;
    let key = old.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&old, &binh).await;
    let sent = old.send_text(&room, "lịch sử").await.unwrap();
    let backups = old.sdk().encryption().backups();
    backups.wait_for_steady_state().await.unwrap();
    let secret = old.fetch_account_data(BACKUP_KEY).await.unwrap().unwrap();
    // It does not answer the new device, which would ask it for what is missing.
    old.stop_sync().await;

    let new = server.device("an", "AN2").await;
    let nothing = json!({});
    let set = async |content| new.set_account_data(BACKUP_KEY, content).await.unwrap();
    set(&nothing).await;
    // It is verified all the same, so this may or may not be an error.
    let _ = new.recover(&key).await;
    assert_eq!(new.recovery_key_id(&key).await.unwrap(), None);
    set(&secret).await;
    assert_eq!(new.trust().await.unwrap(), DeviceTrust::Verified);
    let id = new.recovery_key_id(&key).await.unwrap();
    assert!(id.is_some());
    assert!(matches!(
        new.new_recovery_key().await,
        Err(BridgeError::IdentityIncomplete)
    ));
    assert_eq!(new.recovery_key_id(&key).await.unwrap(), id);
    brings_back(&server, "AN3", &key, &room, &sent).await;

    new.recover(&key).await.unwrap();
    let key = new.new_recovery_key().await.unwrap();
    assert!(new.recovery_key_id(&key).await.unwrap().is_some());
    brings_back(&server, "AN4", &key, &room, &sent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_that_come_from_a_replaced_backup_go_into_the_new_one() {
    const DOWNLOAD: &str = "GET /_matrix/client/v3/room_keys/keys/";
    let mut server = Homeserver::start().await;
    let proxy = Proxy::before(&mut server).await;
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let old = server.device("an", "AN1").await;
    let key = old.create_identity().await.unwrap();
    let room = encrypted_room(&old, &binh).await;
    let sent = old.send_text(&room, "lịch sử").await.unwrap();
    let backups = old.sdk().encryption().backups();
    backups.wait_for_steady_state().await.unwrap();
    // It would put the key into the new backup itself.
    old.stop_sync().await;
    drop(backups);
    drop(old);

    proxy.fail(DOWNLOAD, Failure::HoldAnswer);
    let new = server.device("an", "AN2").await;
    new.recover(&key).await.unwrap();
    let backups = new.sdk().encryption().backups();
    let replacing = async {
        eventually("the old backup answers", || async {
            let requests = proxy.failed.lock().unwrap();
            requests.iter().any(|request| request.ends_with("answered"))
        })
        .await;
        backups.disable_and_delete().await.unwrap();
        backups.create().await.unwrap();
        assert_eq!(read(&new, &room, &sent).await, None);
        proxy.heal();
    };
    let (downloaded, ()) = tokio::join!(backups.download_room_keys_for_room(&room), replacing);
    downloaded.unwrap();
    reads(&new, &room, &sent, "lịch sử").await;
    backups.wait_for_steady_state().await.unwrap();
    let key = new.new_recovery_key().await.unwrap();
    new.stop_sync().await;
    brings_back(&server, "AN3", &key, &room, &sent).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_key_follows_the_backup_there_is() {
    let server = Homeserver::start().await;
    let first = server.device("an", "AN1").await;
    let key = first.create_identity().await.unwrap();
    let binh = server.device("binh", "BINH1").await;
    binh.create_identity().await.unwrap();
    let room = encrypted_room(&first, &binh).await;
    let sent = first.send_text(&room, "lịch sử").await.unwrap();
    let second = server.device("an", "AN2").await;
    second.recover(&key).await.unwrap();
    reads(&second, &room, &sent, "lịch sử").await;

    // Another client replaced the backup, and the first device does not know it yet.
    let backups = second.sdk().encryption().backups();
    backups.disable_and_delete().await.unwrap();
    backups.create().await.unwrap();
    backups.wait_for_steady_state().await.unwrap();
    assert_eq!(first.recovery_key_id(&key).await.unwrap(), None);
    assert!(matches!(
        first.new_recovery_key().await,
        Err(BridgeError::IdentityIncomplete)
    ));
    let key = second.new_recovery_key().await.unwrap();
    assert!(first.recovery_key_id(&key).await.unwrap().is_some());
    brings_back(&server, "AN3", &key, &room, &sent).await;

    // Or deleted it: what a device can read goes into a new one.
    backups.disable_and_delete().await.unwrap();
    first.stop_sync().await;
    let key = first.new_recovery_key().await.unwrap();
    assert!(first.recovery_key_id(&key).await.unwrap().is_some());
    second.stop_sync().await;
    brings_back(&server, "AN4", &key, &room, &sent).await;
}
