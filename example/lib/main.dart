import 'package:flutter/widgets.dart';
import 'package:matrix_bridge/matrix_bridge.dart';

/// Shows that the native library loads on the device.
Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await initMatrixBridge();
  runApp(
    const Center(
      child: Text('matrix_bridge loaded', textDirection: TextDirection.ltr),
    ),
  );
}
