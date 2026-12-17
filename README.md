# matrix_bridge

Encrypted Matrix chat for Flutter (Android and iOS) over [matrix-rust-sdk](https://github.com/matrix-org/matrix-rust-sdk), through [flutter_rust_bridge](https://github.com/fzyzcjy/flutter_rust_bridge).

It covers what an app beside a matrix-js-sdk web client needs: continuing a session its backend made, an encrypted store, the chat identity, recovery keys, QR verification in both directions, resetting the identity and sending text. It knows nothing about the app around it.

Status: a first version, not used in production. Rooms, timelines, media and push are not covered yet; Rust code can reach the SDK with `BridgeClient::sdk`.

## Layout

- `rust/`: the crate. `src/api.rs` is what Dart sees; the rest does not depend on Flutter.
- `lib/`: Dart bindings, generated into `lib/src/rust`. Do not edit those.
- `interop/`: a matrix-js-sdk device the Rust tests drive.
- `example/`: shows that the native library loads.

## Build

Rust 1.96 or later (`rustup`), the Android NDK for Android, Xcode for iOS. Building the app builds the crate.

After changing `rust/src/api.rs`: `flutter_rust_bridge_codegen generate` (2.13.0).

## Test

The tests run a real [tuwunel](https://github.com/matrix-construct/tuwunel) homeserver:

```bash
export TUWUNEL_BIN=/path/to/tuwunel
(cd interop && pnpm install)
(cd rust && cargo test && cargo build --release)
flutter test
```

## Things to know

- **Trust of senders.** The SDK is asked to decrypt everything, and `message` refuses what an unsigned device sent. Code that reads events through `sdk()` must check this itself. The stricter SDK setting loses the history shared with an invitation when the inviter was not met before.
- **Changing the identity.** It runs with no sync beside it: a sync already under way can make the SDK drop the new private keys. A recovery key is returned only after it has been shown to open the identity.

## Not checked yet

- iOS has not been built.
- On Android the library builds, but has not been run on a device. HTTPS there goes through `rustls-platform-verifier`, which may need the app's context before the first request.

## Licence

Apache-2.0. `cargokit/` has its own licence.
