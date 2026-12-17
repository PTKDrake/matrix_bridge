import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';
import 'package:matrix_bridge/matrix_bridge.dart';

/// Runs on a phone against a homeserver behind HTTPS. SESSIONS is a JSON list of two devices of one account that
/// has no chat identity yet, each `{url, user_id, device_id, access_token}`.
const _sessions = String.fromEnvironment('SESSIONS');

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();

  setUpAll(initMatrixBridge);

  testWidgets('two devices of an account over HTTPS', (tester) async {
    final store = await Directory.systemTemp.createTemp('matrix_bridge');
    final sessions = (jsonDecode(utf8.decode(base64.decode(_sessions))) as List)
        .cast<Map<String, dynamic>>();

    Future<MatrixDevice> open(Map<String, dynamic> session) async {
      final device = await MatrixDevice.open(
        homeserverUrl: session['url'] as String,
        storePath: '${store.path}/${session['device_id']}',
        storeKey: 'store key',
      );
      await device.restore(
        userId: session['user_id'] as String,
        deviceId: session['device_id'] as String,
        accessToken: session['access_token'] as String,
      );
      await device.startSync();
      return device;
    }

    // ignore: avoid_print
    print('RSS before opening ${ProcessInfo.currentRss ~/ 1048576} MB');
    final clock = Stopwatch()..start();
    void lap(String what) {
      // ignore: avoid_print
      print('LAP $what ${clock.elapsedMilliseconds} ms');
      clock.reset();
    }

    final old = await open(sessions[0]);
    expect(await old.trust(), MatrixTrust.noIdentity);
    lap('open and first request');
    await old.createIdentity();
    expect(await old.trust(), MatrixTrust.verified);
    lap('identity');

    final incoming = old.incomingVerifications().first;
    final fresh = await open(sessions[1]);
    expect(await fresh.trust(), MatrixTrust.unverified);
    final shownBy = await fresh.requestVerification();
    final request = await incoming.timeout(const Duration(seconds: 30));
    final scannedBy = await request.accept();
    await Future.wait([shownBy.ready(), scannedBy.ready()]);
    final shown = await shownBy.showQr();
    final scanned = await scannedBy.scanQr(bytes: shown.bytes);
    await shown.scanned();
    await shown.confirm();
    await Future.wait([shown.done(), scanned.done()]);
    for (
      var i = 0;
      i < 40 && await fresh.trust() != MatrixTrust.verified;
      i++
    ) {
      await Future<void>.delayed(const Duration(milliseconds: 250));
    }
    expect(await fresh.trust(), MatrixTrust.verified);
    lap('QR verification');

    await old.stopSync();
    old.dispose();
    lap('stop sync');
    final reopened = await open(sessions[0]);
    lap('open again');
    expect(await reopened.trust(), MatrixTrust.verified);
    lap('trust after opening');
    // ignore: avoid_print
    print(
      'RSS after ${ProcessInfo.currentRss ~/ 1048576} MB, '
      'peak ${ProcessInfo.maxRss ~/ 1048576} MB',
    );
  }, timeout: const Timeout(Duration(minutes: 3)));

  testWidgets('a server with an expired certificate is refused', (
    tester,
  ) async {
    final store = await Directory.systemTemp.createTemp('matrix_bridge');
    final device = await MatrixDevice.open(
      homeserverUrl: 'https://expired.badssl.com',
      storePath: store.path,
      storeKey: 'store key',
    );
    await device.restore(
      userId: '@nobody:example.org',
      deviceId: 'NOBODY',
      accessToken: 'none',
    );
    await expectLater(
      device.trust(),
      throwsA(
        isA<MatrixException>().having(
          (error) {
            // ignore: avoid_print
            print('REFUSED ${error.message}');
            return error.kind;
          },
          'kind',
          MatrixErrorKind.other,
        ),
      ),
    );
  }, timeout: const Timeout(Duration(minutes: 3)));
}
