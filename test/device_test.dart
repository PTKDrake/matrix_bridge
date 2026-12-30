import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:isolate';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:matrix_bridge/matrix_bridge.dart';

/// Runs on this machine: `cargo build --release` in `rust` first, and TUWUNEL_BIN as for the Rust tests.
const _secret = 'matrix-bridge-test-secret-that-is-long-enough';
const _loginType = 'org.matrix.login.jwt';

String _token(String user) {
  String encode(List<int> bytes) => base64Url.encode(bytes).replaceAll('=', '');
  final now = DateTime.now().millisecondsSinceEpoch ~/ 1000;
  final unsigned = [
    {'alg': 'HS256', 'typ': 'JWT'},
    {'sub': user, 'iat': now, 'exp': now + 60},
  ].map((part) => encode(utf8.encode(jsonEncode(part)))).join('.');
  final mac = Hmac(sha256, utf8.encode(_secret)).convert(utf8.encode(unsigned));
  return '$unsigned.${encode(mac.bytes)}';
}

/// What an isolate of its own sees of a store open in the main one. Top-level, so the closure carries
/// nothing of the test but its arguments.
Future<List<String>> Function() _inBackground(
  String library,
  String url,
  String store,
) => () async {
  await initMatrixBridge(externalLibrary: ExternalLibrary.open(library));
  final results = <String>[];
  try {
    await MatrixDevice.open(
      homeserverUrl: url,
      storePath: store,
      storeKey: 'another key',
    );
  } on MatrixException catch (error) {
    results.add(error.message);
  }
  final background = await MatrixDevice.open(
    homeserverUrl: url,
    storePath: store,
    storeKey: 'store key',
  );
  await background.restore(
    userId: '@em:bridge.test',
    deviceId: 'EM1',
    accessToken: 'not used again',
  );
  results.add((await background.trust()).name);
  try {
    await background.restore(
      userId: '@em:bridge.test',
      deviceId: 'EM2',
      accessToken: 'not used again',
    );
  } on MatrixException catch (error) {
    results.add(error.kind.name);
  }
  background.dispose();
  return results;
};

void main() {
  late Directory data;
  late Process homeserver;
  late String url;

  Future<Map<String, dynamic>> login(String user, String deviceId) async {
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
    return jsonDecode(await utf8.decodeStream(response))
        as Map<String, dynamic>;
  }

  Future<Map<String, dynamic>> send(
    String method,
    String path,
    String accessToken, [
    Object? body,
  ]) async {
    final request = await HttpClient().openUrl(
      method,
      Uri.parse('$url/_matrix/client/v3/$path'),
    );
    request.headers
      ..contentType = ContentType.json
      ..set('Authorization', 'Bearer $accessToken');
    if (body != null) request.write(jsonEncode(body));
    return jsonDecode(await utf8.decodeStream(await request.close()))
        as Map<String, dynamic>;
  }

  Future<MatrixDevice> device(String user, String deviceId) async {
    final session = await login(user, deviceId);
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
    await initMatrixBridge(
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
    await expectLater(
      second.recover(recoveryKey: 'not a key'),
      throwsA(
        isA<MatrixException>().having(
          (error) => error.kind,
          'kind',
          MatrixErrorKind.malformedRecoveryKey,
        ),
      ),
    );
    await second.recover(recoveryKey: recoveryKey);
    expect(await second.trust(), MatrixTrust.verified);
    first.dispose();
    second.dispose();
  });

  test('changes of the devices end with an error without a session', () async {
    final unused = await MatrixDevice.open(
      homeserverUrl: url,
      storePath: '${data.path}/UNUSED',
      storeKey: 'store key',
    );
    await expectLater(
      unused.deviceChanges(),
      emitsInOrder([
        emitsError(
          isA<AnyhowException>().having(
            (error) => error.message,
            'message',
            contains('not verified'),
          ),
        ),
        emitsDone,
      ]),
    );
    unused.dispose();
  });

  test('a verified device scans the code of a new one', () async {
    final old = await device('binh', 'BINH1');
    await old.createIdentity();
    final incoming = StreamIterator(old.incomingVerifications());
    final next = incoming.moveNext();
    final fresh = await device('binh', 'BINH2');
    // The verified device ignores a request that comes with the same sync as the news of the device asking.
    late MatrixVerification shownBy;
    MatrixVerification? accepted;
    for (var attempt = 0; attempt < 5 && accepted == null; attempt++) {
      shownBy = await fresh.requestVerification();
      if (!await next.timeout(
        const Duration(seconds: 4),
        onTimeout: () => false,
      )) {
        continue;
      }
      expect(incoming.current.deviceId, 'BINH2');
      accepted = await incoming.current.accept();
    }
    final scannedBy = accepted!;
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
  });

  test('keys of no room, or of another room, are refused', () async {
    final an = await device('chi', 'CHI1');
    for (final keys in [
      '[]',
      '[{"algorithm": "m.megolm.v1.aes-sha2", "room_id": "!other:bridge.test"}]',
    ]) {
      await expectLater(
        an.importRoomKeys(roomId: '!x:bridge.test', keys: keys),
        throwsA(
          isA<MatrixException>().having(
            (error) => error.kind,
            'kind',
            MatrixErrorKind.invalidRoomKeys,
          ),
        ),
      );
    }
  });

  test('the timeline of a room follows what is said in it', () async {
    final ngoc = await device('ngoc', 'NGOC1');
    final other = await login('ngoc', 'NGOC2');
    final token = other['access_token'] as String;
    final created = await send('POST', 'createRoom', token, {'name': 'Dự án'});
    final roomId = created['room_id'] as String;
    for (var tries = 0; ; tries++) {
      try {
        await ngoc.loadOlder(roomId: roomId, count: 20);
        break;
      } on MatrixException {
        // The first sync has not brought the room yet.
        if (tries == 100) rethrow;
        await Future<void>.delayed(const Duration(milliseconds: 100));
      }
    }

    final items = <MatrixTimelineItem>[];
    final changes = StreamController<void>.broadcast();
    final timeline = ngoc.timeline(roomId: roomId).listen((update) {
      items.replaceRange(
        update.index,
        update.index + update.removed,
        update.items,
      );
      changes.add(null);
    });
    await changes.stream.first;
    expect(
      items.map((item) => jsonDecode(item.message!.event!)['type']),
      containsAllInOrder(['m.room.create', 'm.room.name']),
    );

    final said = changes.stream.firstWhere(
      (_) => items.last.message?.event?.contains('Chào') ?? false,
    );
    final sent = await send(
      'PUT',
      'rooms/$roomId/send/m.room.message/1',
      token,
      {'msgtype': 'm.text', 'body': 'Chào'},
    );
    await said.timeout(const Duration(seconds: 20));
    expect(items.last.eventId, sent['event_id']);
    expect(items.last.isEncrypted, false);
    expect(items.last.readers.single.userId, '@ngoc:bridge.test');
    await ngoc.markReadTo(
      roomId: roomId,
      eventId: items.last.eventId,
      private: true,
    );

    // It ends only with the next change of the room.
    unawaited(timeline.cancel());
    expect(
      await ngoc
          .timeline(roomId: '!unknown:bridge.test')
          .toList()
          .timeout(const Duration(seconds: 5)),
      isEmpty,
    );
    ngoc.dispose();
  });

  test('a queued message shows as pending until the room has it', () async {
    final khanh = await device('khanh', 'KHANH1');
    await khanh.createIdentity();
    final token = (await login('khanh', 'KHANH2'))['access_token'] as String;
    Future<String> room(List<Object> state) async {
      final created = await send('POST', 'createRoom', token, {
        'initial_state': state,
      });
      final roomId = created['room_id'] as String;
      await khanh
          .rooms(
            request: const MatrixRoomsRequest(
              state: [],
              roomAccountData: [],
              accountData: [],
              removedMessages: '',
            ),
          )
          .firstWhere(
            (update) => update.rooms.any((room) => room.roomId == roomId),
          )
          .timeout(const Duration(seconds: 20));
      return roomId;
    }

    final content = jsonEncode({'msgtype': 'm.text', 'body': 'Chào'});
    final clear = await room([]);
    await expectLater(
      khanh.send(roomId: clear, eventType: 'm.room.message', content: content),
      throwsA(
        isA<MatrixException>().having(
          (error) => error.kind,
          'kind',
          MatrixErrorKind.roomNotEncrypted,
        ),
      ),
    );

    final roomId = await room([
      {
        'type': 'm.room.encryption',
        'state_key': '',
        'content': {'algorithm': 'm.megolm.v1.aes-sha2'},
      },
    ]);
    final updates = <MatrixTimelineUpdate>[];
    final isOpen = Completer<void>();
    final isSent = Completer<void>();
    final timeline = khanh.timeline(roomId: roomId).listen((update) {
      updates.add(update);
      if (!isOpen.isCompleted) isOpen.complete();
      final hasMessage = update.items.any(
        (item) => item.message?.event?.contains('Chào') ?? false,
      );
      if (hasMessage && !isSent.isCompleted) isSent.complete();
    });
    // What is sent before that has no transaction to tell of.
    await isOpen.future.timeout(const Duration(seconds: 20));
    final id = await khanh.send(
      roomId: roomId,
      eventType: 'm.room.message',
      content: content,
    );
    await isSent.future.timeout(const Duration(seconds: 20));
    expect(updates.last.pending, isEmpty);
    expect(updates.last.items.last.transactionId, id);
    for (final message in updates.expand((update) => update.pending)) {
      expect(message.transactionId, id);
      expect(message.state, MatrixPendingState.sending);
      expect(jsonDecode(message.event), {
        'type': 'm.room.message',
        'content': jsonDecode(content),
      });
    }
    expect(await khanh.cancel(roomId: roomId, transactionId: id), false);
    const draft = MatrixDraft(text: 'Đang viết');
    await khanh.saveDraft(roomId: roomId, draft: draft);
    expect(await khanh.draft(roomId: roomId), draft);
    unawaited(timeline.cancel());
    khanh.dispose();
  });

  test('a file is written to a path that is free, unless given up', () async {
    final ann = await device('fa', 'FA1');
    addTearDown(ann.dispose);
    final folder = await Directory('${data.path}/files').create();
    final target = File('${folder.path}/a file');
    final content = Uint8List.fromList(List.filled(3 << 20, 7));
    final file = await ann.uploadEncrypted(data: content);
    Stream<MatrixDownload> download() =>
        ann.downloadFile(file: file, size: content.length, path: target.path);

    final last = await download().last;
    expect(last.state, MatrixDownloadState.done);
    expect(last.received, greaterThan(0));
    expect(await target.readAsBytes(), content);

    await target.writeAsString('before');
    final refused = await download().last;
    expect(refused.state, MatrixDownloadState.failed);
    expect(refused.error!.kind, MatrixErrorKind.other);
    // `first` stops listening, while the store has the file at once.
    for (var turn = 0; turn < 5; turn++) {
      expect((await download().first).state, MatrixDownloadState.loading);
    }
    await Future<void>.delayed(const Duration(seconds: 1));
    expect(await target.readAsString(), 'before');
    expect(folder.listSync(), hasLength(1));

    await target.delete();
    for (var turn = 0; turn < 5; turn++) {
      await download().first;
      await Future<void>.delayed(const Duration(milliseconds: 400));
      expect(folder.listSync(), isEmpty);
    }

    final broken = await ann.downloadFile(file: '{}', path: target.path).last;
    expect(broken.error!.kind, MatrixErrorKind.brokenFile);
  });

  test('the list of rooms starts with an invitation and follows it', () async {
    final giang = await device('giang', 'GIANG1');
    final states = StreamIterator(giang.syncState());
    while (await states.moveNext() &&
        states.current != MatrixSyncState.online) {}
    final rooms = <String, MatrixRoomSummary>{};
    final changes = StreamController<MatrixRoomsUpdate>.broadcast();
    final updates = changes.stream;
    final firstUpdate = updates.first;
    final list = giang
        .rooms(
          request: const MatrixRoomsRequest(
            state: ['test.nickname'],
            roomAccountData: ['test.removed'],
            accountData: ['m.push_rules'],
            removedMessages: 'test.removed',
          ),
        )
        .listen((update) {
          for (final room in update.rooms) {
            rooms[room.roomId] = room;
          }
          update.removed.forEach(rooms.remove);
          changes.add(update);
        });
    final first = await firstUpdate;
    expect(first.rooms, isEmpty);

    // The homeserver has push rules for a user, and syncs them, once a client asked for them, as a web client does.
    final ruled = updates.firstWhere(
      (update) => update.accountData.containsKey('m.push_rules'),
    );
    final other = await login('giang', 'GIANG2');
    await send('GET', 'pushrules/', other['access_token'] as String);
    await send(
      'PUT',
      'pushrules/global/override/test.rule',
      other['access_token'] as String,
      {'actions': <String>[], 'conditions': <Object>[]},
    );
    expect(
      (await ruled.timeout(
        const Duration(seconds: 20),
      )).accountData['m.push_rules'],
      contains('test.rule'),
    );

    final invited = updates.firstWhere((_) => rooms.isNotEmpty);
    final hoa = await login('hoa', 'HOA1');
    final created = await send(
      'POST',
      'createRoom',
      hoa['access_token'] as String,
      {
        'name': 'Dự án',
        'invite': ['@giang:bridge.test'],
        'initial_state': [
          {
            'type': 'test.nickname',
            'state_key': '_@hoa:bridge.test',
            'content': {'nickname': 'Bông'},
          },
        ],
      },
    );
    await invited.timeout(const Duration(seconds: 20));
    final roomId = created['room_id'] as String;
    expect(rooms[roomId]!.isInvitation, true);
    expect(rooms[roomId]!.name, 'Dự án');

    final joined = updates.firstWhere(
      (_) =>
          rooms[roomId]?.isInvitation == false &&
          rooms[roomId]!.state.isNotEmpty,
    );
    await giang.join(roomId: roomId);
    await joined.timeout(const Duration(seconds: 20));
    final room = rooms[roomId]!;
    expect(room.members.map((member) => member.userId), [
      '@giang:bridge.test',
      '@hoa:bridge.test',
    ]);
    expect(room.lastMessage, isNull);
    expect(jsonDecode(room.state.single.content), {'nickname': 'Bông'});

    final marked = updates.firstWhere((_) => rooms[roomId]!.isMarkedUnread);
    await giang.markUnread(roomId: roomId);
    await marked.timeout(const Duration(seconds: 20));
    final read = updates.firstWhere((_) => !rooms[roomId]!.isMarkedUnread);
    await giang.markRead(roomId: roomId, private: true);
    await read.timeout(const Duration(seconds: 20));
    await list.cancel();
    await states.cancel();
  });

  test('another isolate opening the store gets the same device', () async {
    final main = await device('em', 'EM1');
    await main.createIdentity();
    final store = '${data.path}/EM1';
    final library = File(
      'rust/target/release/libmatrix_bridge.so',
    ).absolute.path;

    // As the isolate Firebase starts for a push while the app runs in the background.
    final seen = await Isolate.run(_inBackground(library, url, store));
    expect(seen, [
      'the store is open with another key',
      'verified',
      'otherSession',
    ]);
    expect(await main.trust(), MatrixTrust.verified);
  });
}
