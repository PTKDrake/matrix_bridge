# matrix_bridge

Encrypted Matrix chat for Flutter (Android and iOS) over [matrix-rust-sdk](https://github.com/matrix-org/matrix-rust-sdk), through [flutter_rust_bridge](https://github.com/fzyzcjy/flutter_rust_bridge).

It covers what an app beside a matrix-js-sdk web client needs: continuing a session its backend made, an encrypted store, the chat identity, recovery keys, QR verification in both directions, resetting the identity, the list of rooms with their last message and unread count, the timeline of a room, sending messages and files with a queue that waits for the network, the history shared on invite, and decrypting the message a push announces. For history an app shares its own way, it gives to-device messages from signed devices, room state, invite rights and key import, and leaves the rules to the app. It knows nothing about the app around it.

Status: a first version, not used in production. Showing media is not covered yet; Rust code can reach the SDK with `BridgeClient::sdk`.

## Layout

- `rust/`: the crate. `src/api.rs` is what Dart sees; the rest does not depend on Flutter.
- `lib/`: Dart bindings, generated into `lib/src/rust`. Do not edit those.
- `interop/`: a matrix-js-sdk device the Rust tests drive.
- `example/`: shows that the native library loads.

## Build

`rustup`, the Android NDK for Android, Xcode for iOS. Building an Android or iOS app builds the crate: `hook/build.dart` is a Dart build hook (through `flutter_rust_bridge_hooks`), so Flutter compiles it with the toolchain and targets of `rust/rust-toolchain.toml`, which rustup installs on first use, and bundles it as `libmatrix_bridge.so` or `matrix_bridge.framework`. No CocoaPods, Swift package or Gradle plugin is involved; the Android plugin is only the Java that loads the library. Other targets are skipped, so `flutter test` of an app needs no Rust.

After changing `rust/src/api.rs`: `flutter_rust_bridge_codegen generate` (2.13.0).

## Test

The tests run a real [tuwunel](https://github.com/matrix-construct/tuwunel) homeserver:

```bash
export TUWUNEL_BIN=/path/to/tuwunel
(cd interop && pnpm install)
(cd rust && cargo test && cargo build --release)
flutter test
```

`example/integration_test/https_test.dart` runs on an Android device against a homeserver behind HTTPS. It takes two sessions of one account with no chat identity yet, as base64 of the JSON list its comment describes:

```bash
cd example
flutter drive --profile --driver test_driver/integration_test.dart --target integration_test/https_test.dart --dart-define-from-file=sessions.json
```

Use `--profile`: opening the encrypted store takes seconds in a debug build.

CI (`.github/workflows/ci.yml`) runs these, then builds the Android example in release and reports its size. Run it by hand with "Build for iOS" to build for iOS as well.

## Things to know

- **Trust of senders.** The SDK is asked to decrypt everything, and `message` refuses what an unsigned device sent. Code that reads events through `sdk()` must check this itself. The stricter SDK setting loses the history shared with an invitation when the inviter was not met before.
- **The list of rooms.** `rooms` tells every room once, then what changed. A last message has its edits applied, is empty when it was taken back, and obeys the rule above. Rules of the app stay in the app: it asks for its own state events and account data by type and gets them as JSON. The device syncs every member of a room, as names need them, not only those who spoke.
- **The timeline of a room.** `timeline` tells everything the device holds once, then only the run of items that changed; `load_older` adds older ones. After being away, the messages missed are joined with those before; when there are too many, the timeline starts again from the newest and `was_cut` says so. Edits, reactions and taking back are applied to the message they are about, and an edit counts only when its author wrote the message. A message whose key comes later is told again. State events are items too, and which ones to show is up to the app, as are event types it does not know. `is_encrypted` is false for a message sent in clear, which the homeserver could have written. A room nobody has read is loaded back by the SDK itself, to count what is unread.
- **Rooms of two people.** `open_direct_room` finds the room of two people by an alias the app derives from both, or creates it, so starting at the same time, or again after an error, leads to the same room. The homeserver does not reserve an alias, so the device asks again one second after it created a room and gives up one that lost it, with its invitation; another client that does not do this, or a homeserver that is slower than that, can still leave two rooms. Anyone can give a room such an alias. So an invitation counts only from the other person, and the homeserver, not the store, is asked how the room is: with anyone else in it, when it can be entered or read without an invitation, or when its history is only for those who joined and the other person has not, it is `InvalidDirectRoom`. Nobody is invited to such a room, and a device that had just joined it leaves again, as it does when the other person is gone; it then also removes the alias if it may, so that the two can start anew. The alias and the room are asked for once more at the very end, as both can change while the call waits. After an error of the network it stays, and calling again goes on. The power levels of a new room carry a mark until the other person has the same power, so a room whose making was interrupted is finished by the next call, and no other room is touched. Someone added later is for the app to notice, from the members `rooms` tells. It answers when the store knows that the other person is in the room or invited: a message sent earlier would share its key with nobody, and they could never read it.
- **Sending.** `send` and `send_file` put a message in a queue in the encrypted store and return at once, also with no network. They refuse a device that is not verified, a room that is not encrypted, and one with someone who replaced their identity, by what the store knows: also whether the identity is finished, from a note of this device or, without one, from the synced default key of the secret storage. When that does not tell, they refuse instead of asking the homeserver. `m.reaction` is refused, as the SDK, like every client, sends it in clear. The messages of a room go in order, and wait while the app is closed. They go only while the device syncs, once the homeserver answered: only then does it know who replaced their identity meanwhile. One the homeserver refuses is `Failed` and holds those after it until `retry` or `cancel`. `TimelineUpdate::pending` has what is on its way; a message is always there or among the items, never in both, and the item keeps its `transaction_id` while the timeline is open. Trying again uses the same transaction ID, so a message whose answer was lost does not arrive twice. `save_draft` keeps what the user is writing, with its formatting, in the same store, and `clear_drafts` removes it from every room.
- **Sending at once.** `send_now` is for what the user waits for, as an edit or a message forwarded to several rooms: it goes past the queue, refuses what `send` refuses, and answers with the event ID or an error. It waits up to 15 seconds for the device to be online, as only a sync tells who replaced their identity. The caller names the transaction, so trying again after a lost answer does not send it twice. `set_room_state` replaces a state event with an empty state key, as the pinned messages; state is never encrypted. `MatrixRoomMember.powerLevel` with the `m.room.power_levels` asked for in `state` tells who may.
- **Pictures and videos.** `send_file` takes an `OutgoingFile`: the app gives the size, the duration and a thumbnail, as the homeserver sees none of it. The thumbnail is encrypted on its own. `PendingMessage::uploaded` tells how much is uploaded. A file over `max_upload_size` is not uploaded: it is `Failed` and holds the messages after it, so check before sending.
- **Files inside a message.** `upload_encrypted` is for a file that is part of a message the app writes itself, as the picture of a link preview: it returns the `EncryptedFile` to put in, whose key only an encrypted message may carry. It needs the network, unlike `send_file`. `download_encrypted` gives the content of any `EncryptedFile`; the store keeps one of up to 20 MB, until it was not asked for in 60 days or others need the room (400 MB for all).
- **Large files.** `download_encrypted` holds the whole file in memory, more than twice. `download_file` writes it to a path as it arrives, in a few MB of memory, so use it for videos and documents. Give it the `size` the message tells: the store, which has files of up to 20 MB, hands one out only as a whole and needs three times its size for that, so it is not asked for a larger one. Without a `size` it is always asked, and may still have a large file this device just sent. The hash of a Matrix file is one for all of it, so nothing is at the path before it is `Done`; until then the file has a random name in the same folder. Nothing may be at the path before: such a download `Failed`, and what is there stays. When Dart stops listening, the download ends and leaves nothing. Only a file that was `Done` in that very moment is at the path already, so remove what is there after you cancel. The file is in clear: use a folder only the app can read, remove the file, and empty the folder when the app starts, as an app that was killed leaves what it was writing. `BrokenFile` means that what the homeserver has is not what the message tells of, and trying again does not help.
- **Reacting and taking back.** `react` and `redact` go to the homeserver at once, not through the queue, and fail within about a minute without network. The timeline shows them after the next sync. A reaction is in clear. `fetch_room_account_data` and `set_room_account_data` are for what the user keeps about a room, as the messages they removed for themselves: writing replaces all of it, so read it from the homeserver first.
- **Cancelling a stream.** The future of `cancel()` completes only when the stream has something to tell, as in a quiet room never. Do not wait for it.
- **Verifying a device.** One device shows a QR code and the other scans it; the one that shows it confirms the scan. `request_verification` asks the verified devices, and `incoming_verifications` tells them, also of a request that came before anybody listened. A verification has one code, valid for ten minutes at most: for a new code, ask again, which ends the verification before. The code of another verification is `InvalidQrCode` and signs nothing. `ended` tells when the other side cancelled, was too slow (`VerificationTimedOut`), or when another verified device was faster (`VerificationTaken`). A device that shows a code can still scan the other's instead. A code scanned again, as in the next frame of a camera, gives the same scan, and when two parts of an app accept the same request they show the same code. Once the other device scanned the code of this one, a late scan is `InvalidQrCode` and changes nothing. Two devices that scan each other at the same moment end with `VerificationCancelled`: ask again.
- **Private keys after a verification.** The SDK asks the other devices for them once, and they refuse what arrives before they know that the scan is done. The device asks again, with growing pauses, until it has them; until then it can read and send, and `accept` refuses to verify another device with `IdentityIncomplete`.
- **Devices of the account.** `devices` asks the homeserver, and says of each whether the identity signed it. `device_changes` tells which ones logged in or were signed, not which logged out; before `restore` it has one error, an `AnyhowException`, and ends.
- **Account data.** `account_data` is what the last sync brought, without network; `fetch_account_data` asks the homeserver, and `set_account_data` is seen by `account_data` after the next sync. `account_data_changes` tells the type of everything a sync brings, also when the content stayed the same. When a type of the Matrix specification gets content it should not have, as `m.secret_storage.default_key` after another device turned recovery off, `account_data` keeps what was before and only `fetch_account_data` has the new one. The homeserver reads account data: put no secret in it that is not encrypted.
- **Which recovery key is current.** `recovery_key_id` gives the ID of a recovery key while it brings the identity and the key backup of the account back, and nothing once another device replaced it or the homeserver lost what it opens. An app can note by that ID that the user kept the key.
- **Changing the identity.** It runs with no sync beside it: a sync already under way can make the SDK drop the new private keys. A recovery key is returned only after it has been shown to open the identity. `reset_identity` changes nothing yet, unless the homeserver asks for no authentication, and `finish_reset` deletes the old key backup only after the homeserver took the new identity, so a refused password or token loses nothing. When the app is closed in between, `trust` is `NoIdentity` and `create_identity` finishes it.
- **Someone else replaced their identity.** They may have lost their devices, or someone took over their account. `send` refuses with `IdentityChanged` in every room they are in, and what was waiting stays `Waiting`, until `approve_identity`. Only a sync tells of it, so nothing goes while none runs: what is queued waits, and `send_text` is `SyncTimeout`. `identity_changes` tells who it is, for a room. A message that is being encrypted at the very moment the change arrives can still go to the new identity, as in other clients.
- **Being signed out.** When another device signs this one out, `sync_state` is `SignedOut` and the sync ends. The app then deletes the store.

- **HTTPS on Android.** Certificates are checked by Android's own trust store. `initMatrixBridge()` has the plugin load the library and set this up; until then nothing native is loaded, so an app can bundle the library with chat turned off. The trust store's Kotlin part comes from the Maven repository of `rustls-platform-verifier` on GitHub, so the first Android build needs to reach it.
- **Logs.** Nothing native is logged. The default logger of flutter_rust_bridge is left out on purpose: it writes every request to logcat, in release builds too.

- **Pushes.** Firebase runs the handler of a push in an isolate of its own, in the process of the app when it runs. Opening a store that is open in this process gives the same device, so the two isolates never run two clients on one store. `notification` waits for the key of the message from the running sync, or syncs itself when the app was not running.
- **Importing keys.** The SDK imports room keys only from an export file. `import_room_keys` writes one into the store directory for a moment, encrypted with a passphrase nobody keeps.

## Not checked yet

- iOS has been built, not run.
- On Android it ran on an emulator, not on a phone.
- A real push on a phone: `notification` is tested on Linux and the shared store between isolates in Dart, not with Firebase.
- The Notification Service Extension of iOS, a process of its own: it needs the cross-process lock of the SDK, and its memory limit.

## Licence

Apache-2.0. The crates built into the app have their own licences, listed in `assets/rust_licenses.json`; an app calls `registerMatrixBridgeLicenses()` to show them on Flutter's licence page. After changing Rust dependencies, run `node tool/licenses.mjs`.
