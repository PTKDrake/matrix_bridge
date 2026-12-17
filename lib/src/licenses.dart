import 'dart:convert';

import 'package:flutter/foundation.dart';
import 'package:flutter/services.dart';

const _asset = 'packages/matrix_bridge/assets/rust_licenses.json';

/// Adds the licences of the Rust crates built into the app to Flutter's licence page. Call it once at start-up,
/// whether or not the app uses the library yet: the native code ships either way.
void registerMatrixBridgeLicenses() {
  LicenseRegistry.addLicense(() async* {
    final entries = jsonDecode(await rootBundle.loadString(_asset)) as List;
    for (final entry in entries.cast<Map<String, dynamic>>()) {
      yield LicenseEntryWithLineBreaks(
        (entry['packages'] as List).cast<String>(),
        entry['text'] as String,
      );
    }
  });
}
