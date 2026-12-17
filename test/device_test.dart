import 'dart:convert';
import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:matrix_bridge/matrix_bridge.dart';

/// Runs on this machine: `cargo build --release` in `rust` first, and TUWUNEL_BIN as for the Rust tests.
const _secret = 'matrix-bridge-test-secret-that-is-long-enough';
const _loginType = 'org.matrix.login.jwt';

String _token(String user) {
  String encode(List<int> bytes) =>
      base64Url.encode(bytes).replaceAll('=', '');
  final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
  final unsigned = [
    {'alg': 'HS256', 'typ': 'JWT'},
    {'sub': user, 'iat': now, 'exp': now + 60},
  ].map((part) => encode(utf8.encode(jsonEncode(part)))).join('.');
  final mac = Hmac(sha256, utf8.encode(_secret)).convert(utf8.encode(unsigned));
  return '$unsigned.${encode(mac.bytes)}';
}

void main() {
  late Directory data;
  late Process homeserver;
  late String url;

  Future<MatrixDevice> device(String user, String deviceId) async {
    final request = await HttpClient().postUrl(
      Uri.parse('$url/_matrix/client/v3/login'),
    );
    request.headers.contentType = ContentType.json;
    request.write(
      jsonEncode({
        'type': _loginType,
        'token': _token(user),
        'device_id': deviceId,
      }),
    );
    final response = await request.close();
    final session =
        jsonDecode(await utf8.decodeStream(response)) as Map<String, dynamic>;
    final device = await MatrixDevice.open(
      homeserverUrl: url,
      storePath: '${data.path}/$deviceId',
      storeKey: 'store key',
    );
    await device.restore(
      userId: session['user_id'] as String,
      deviceId: deviceId,
      accessToken: session['access_token'] as String,
    );
    await device.startSync();
    return device;
  }

  setUpAll(() async {
    await RustLib.init(
      externalLibrary: ExternalLibrary.open(
        'rust/target/release/libmatrix_bridge.so',
      ),
    );
    data = await Directory.systemTemp.createTemp('matrix_bridge');
    final socket = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final port = socket.port;
    await socket.close();
    url = 'http://127.0.0.1:$port';
    final config = File('${data.path}/tuwunel.toml');
    await config.writeAsString('''
[global]
server_name = "bridge.test"
database_path = "${data.path}/db"
address = ["127.0.0.1"]
port = $port
allow_federation = false
allow_encryption = true
trusted_servers = []
log = "error"

[global.jwt]
enable = true
key = "$_secret"
algorithm = "HS256"
require_exp = true
''');
    homeserver = await Process.start(
      Platform.environment['TUWUNEL_BIN']!,
      [],
      environment: {'TUWUNEL_CONFIG': config.path},
    );
    for (var attempt = 0; attempt < 100; attempt++) {
      try {
        (await Socket.connect('127.0.0.1', port)).destroy();
        return;
      } on SocketException {
        await Future<void>.delayed(const Duration(milliseconds: 100));
      }
    }
    fail('the homeserver does not answer');
  });

  tearDownAll(() async {
    homeserver.kill();
    await homeserver.exitCode;
    await data.delete(recursive: true);
  });

  test('a second device opens with the recovery key', () async {
    final first = await device('an', 'AN1');
    expect(await first.trust(), MatrixTrust.noIdentity);
    final recoveryKey = await first.createIdentity();
    expect(await first.trust(), MatrixTrust.verified);

    final second = await device('an', 'AN2');
    expect(await second.trust(), MatrixTrust.unverified);
    await expectLater(
      second.createIdentity(),
      throwsA(
        isA<MatrixException>().having(
          (error) => error.kind,
          'kind',
          MatrixErrorKind.identityExists,
        ),
      ),
    );
    await second.recover(recoveryKey: recoveryKey);
    expect(await second.trust(), MatrixTrust.verified);
    first.dispose();
    second.dispose();
  });

  test('a verified device scans the code of a new one', () async {
    final old = await device('binh', 'BINH1');
    await old.createIdentity();
    final incoming = old.incomingVerifications().first;
    final fresh = await device('binh', 'BINH2');
    final shownBy = await fresh.requestVerification();
    final request = await incoming.timeout(const Duration(seconds: 20));
    expect(request.deviceId, 'BINH2');
    final scannedBy = await request.accept();
    await Future.wait([shownBy.ready(), scannedBy.ready()]);

    final shown = await shownBy.showQr();
    final scanned = await scannedBy.scanQr(bytes: shown.bytes);
    await shown.scanned();
    await shown.confirm();
    await Future.wait([shown.done(), scanned.done()]);
    for (var i = 0; i < 40 && await fresh.trust() != MatrixTrust.verified; i++) {
      await Future<void>.delayed(const Duration(milliseconds: 250));
    }
    expect(await fresh.trust(), MatrixTrust.verified);
  });
}
