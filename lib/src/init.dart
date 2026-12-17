import 'dart:io';

import 'package:flutter/services.dart';
import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';

import 'rust/frb_generated.dart';

const _channel = MethodChannel('matrix_bridge');

/// Loads and starts the native library; call it once before anything else. Until then nothing native runs, on
/// Android the library is not even loaded. [externalLibrary] is for tests on the host, with the library built for it.
///
/// On Android it asks the plugin through a platform channel, so an isolate without one (from `Isolate.run`) calls
/// `BackgroundIsolateBinaryMessenger.ensureInitialized` first.
Future<void> initMatrixBridge({ExternalLibrary? externalLibrary}) async {
  if (externalLibrary == null && Platform.isAndroid) {
    // Java loads the library first, to hand it the context for Android's trust store.
    await _channel.invokeMethod<void>('load');
  }
  await RustLib.init(externalLibrary: externalLibrary);
}
