import 'package:code_assets/code_assets.dart';
import 'package:flutter_rust_bridge_hooks/flutter_rust_bridge_hooks.dart';

/// Builds the Rust library when Flutter builds an Android or iOS app, and bundles it: `libmatrix_bridge.so` in the
/// APK, `matrix_bridge.framework` in the iOS app.
///
/// Other targets are skipped, so `flutter test` of an app that depends on this package needs no Rust. Tests on the
/// host load a library built with `cargo build --release` (see README).
void main(List<String> args) async {
  await build(args, (input, output) async {
    if (!input.config.buildCodeAssets) return;
    final code = input.config.code;
    if (code.targetOS != OS.android && code.targetOS != OS.iOS) return;
    await FlutterRustBridgeNativeAssetsBuilder(
      extraCargoEnvironmentVariables: {
        // The C code of aws-lc and SQLite is compiled by the cc crate, which otherwise targets the iOS version of
        // the SDK, and the app (built for an older iOS) then fails to link it.
        if (code.targetOS == OS.iOS)
          'IPHONEOS_DEPLOYMENT_TARGET': '${code.iOS.targetVersion}.0',
      },
    ).run(input: input, output: output);
  });
}
