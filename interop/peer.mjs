// A chat device on matrix-js-sdk, the SDK web apps use, driven by the Rust tests with one JSON command per line.
import { createHmac } from 'node:crypto';
import { createInterface } from 'node:readline';

import { createClient } from 'matrix-js-sdk';
import {
  decodeRecoveryKey,
  OnlySignedDevicesIsolationMode,
  VerificationPhase,
  VerificationRequestEvent,
  VerifierEvent,
} from 'matrix-js-sdk/lib/crypto-api/index.js';

const log = (...args) => console.error('[web]', ...args);
for (const level of ['log', 'info', 'debug', 'warn']) {
  console[level] = () => {};
}

let client;
let crypto;
let secret = null;
let request = null;
let qr = null;
let verifying = null;
const histories = [];

const wait = async (what, check) => {
  for (let i = 0; i < 120; i++) {
    const value = await check();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`did not happen: ${what}`);
};

/** Follows a request until the code of this device has been scanned and the user may confirm it. */
async function showCode() {
  await wait('the verification is ready', () => request.phase === VerificationPhase.Ready);
  const bytes = await request.generateQRCode();
  if (!bytes) throw new Error('no QR code');
  request.on(VerificationRequestEvent.Change, () => {
    const { verifier } = request;
    if (!verifier || verifying) return;
    const shown = (callbacks) => (qr = callbacks);
    qr = verifier.getReciprocateQrCodeCallbacks();
    verifier.on(VerifierEvent.ShowReciprocateQr, shown);
    verifying = verifier.verify();
    verifying.catch((error) => log('verify', error.message));
  });
  return Buffer.from(bytes).toString('base64');
}

// --- The latest messages, shared as a web app can do on top of matrix-js-sdk

const ROOM_HISTORY = 'org.example.room_history';

/** The index of a Megolm message in its session: version 3, then field 1 as a varint. */
function megolmIndex(ciphertext) {
  const bytes = Buffer.from(ciphertext, 'base64');
  if (bytes[0] !== 3 || bytes[1] !== 0x08) throw new Error('not a Megolm message');
  let index = 0;
  for (let position = 2; position < 7; position++) {
    index += (bytes[position] & 127) * 2 ** (7 * (position - 2));
    if (bytes[position] < 128) return index;
  }
  throw new Error('malformed index');
}

const rehash = (parts, from, to) => {
  parts[to] = createHmac('sha256', parts[from]).update(Buffer.of(to)).digest();
};

/** An exported session key moved on to `target`, as Olm's megolm_advance_to. */
function keyAt(sessionKey, target) {
  const bytes = Buffer.from(sessionKey, 'base64');
  let current = bytes.readUInt32BE(1);
  const parts = [0, 1, 2, 3].map((part) => bytes.subarray(5 + part * 32, 5 + (part + 1) * 32));
  for (let part = 0; part < 4; part++) {
    const shift = (3 - part) * 8;
    let steps = ((target >>> shift) - (current >>> shift) + 256) % 256;
    if (steps === 0) continue;
    for (; steps > 1; steps--) rehash(parts, part, part);
    for (let later = 3; later >= part; later--) rehash(parts, part, later);
    current = target - (target % 2 ** shift);
  }
  const advanced = Buffer.from(bytes);
  advanced.writeUInt32BE(target, 1);
  parts.forEach((value, part) => value.copy(advanced, 5 + part * 32));
  return advanced.toString('base64').replace(/=+$/u, '');
}

async function sendEncrypted(type, userId, content) {
  // Only devices their owner signed get the message, and the signature can come after the device itself.
  const batch = await wait(`a signed device of ${userId}`, async () => {
    const found = (await crypto.getUserDeviceInfo([userId], true)).get(userId);
    if (!found?.size) return null;
    const devices = [...found.keys()].map((deviceId) => ({ deviceId, userId }));
    const encrypted = await crypto.encryptToDeviceMessages(type, devices, content);
    return encrypted.batch.length ? encrypted : null;
  });
  await client.sendToDevice(
    batch.eventType,
    new Map([[userId, new Map(batch.batch.map((message) => [message.deviceId, message.payload]))]]),
  );
}

const commands = {
  async login({ accessToken, deviceId, url, userId }) {
    client = createClient({
      accessToken,
      baseUrl: url,
      cryptoCallbacks: {
        cacheSecretStorageKey: (keyId, _info, key) => (secret = { key, keyId }),
        getSecretStorageKey: async ({ keys }) => (secret && secret.keyId in keys ? [secret.keyId, secret.key] : null),
      },
      deviceId,
      disableVoip: true,
      userId,
      verificationMethods: ['m.qr_code.show.v1', 'm.reciprocate.v1'],
    });
    await client.initRustCrypto({ useIndexedDB: false });
    crypto = client.getCrypto();
    crypto.setDeviceIsolationMode(new OnlySignedDevicesIsolationMode());
    crypto.globalBlacklistUnverifiedDevices = false;
    client.on('crypto.verificationRequestReceived', (received) => (request = received));
    client.on('receivedToDeviceMessage', ({ encryptionInfo, message }) => {
      if (message.type === ROOM_HISTORY && encryptionInfo?.sender === message.sender) histories.push(message.content);
    });
    client.on('RoomMember.membership', async (event, member) => {
      if (member.userId !== userId || member.membership !== 'invite') return;
      // The client reads who invited from the room, which it keeps only after this event, to take the history from them.
      await wait('the invitation', () => client.getRoom(member.roomId)?.getMember(userId));
      await client.joinRoom(member.roomId);
    });
    await client.startClient({ initialSyncLimit: 50 });
    await wait('the first sync', () => client.isInitialSyncComplete());
  },
  async createIdentity() {
    await crypto.bootstrapCrossSigning({ authUploadDeviceSigningKeys: async (send) => void (await send(null)) });
    let recoveryKey;
    await crypto.bootstrapSecretStorage({
      createSecretStorageKey: async () => {
        const key = await crypto.createRecoveryKeyFromPassphrase();
        recoveryKey = key.encodedPrivateKey;
        return key;
      },
      setupNewKeyBackup: true,
    });
    return recoveryKey;
  },
  async recover({ recoveryKey }) {
    const key = decodeRecoveryKey(recoveryKey);
    const [keyId, info] = await client.secretStorage.getKey();
    if (!(await client.secretStorage.checkKey(key, info))) throw new Error('wrong recovery key');
    secret = { key, keyId };
    await crypto.getUserDeviceInfo([client.getUserId()], true);
    await crypto.bootstrapCrossSigning({});
    await crypto.loadSessionBackupPrivateKeyFromSecretStorage();
    await crypto.checkKeyBackupAndEnable();
    await crypto.restoreKeyBackup();
  },
  async verified() {
    const status = await crypto.getDeviceVerificationStatus(client.getUserId(), client.getDeviceId());
    return status?.signedByOwner === true && (await crypto.isCrossSigningReady());
  },
  async send({ body, roomId }) {
    await wait('the room', () => client.getRoom(roomId)?.getMyMembership() === 'join');
    return (await client.sendTextMessage(roomId, body)).event_id;
  },
  async read({ eventId, roomId }) {
    const room = client.getRoom(roomId);
    let event = room?.findEventById(eventId);
    if (!event && room) {
      await client.scrollback(room, 50);
      event = room.findEventById(eventId);
    }
    if (!event) return null;
    await client.decryptEventIfNeeded(event);
    if (event.isDecryptionFailure()) {
      await crypto.restoreKeyBackup().catch(() => {});
      await event.attemptDecryption(client.getCrypto(), { isRetry: true }).catch(() => {});
    }
    return event.isDecryptionFailure() || event.isEncrypted() === false ? null : (event.getContent().body ?? null);
  },
  async createRoom({ historySharing }) {
    const initial_state = [
      { content: { algorithm: 'm.megolm.v1.aes-sha2' }, state_key: '', type: 'm.room.encryption' },
      { content: { history_visibility: 'shared' }, state_key: '', type: 'm.room.history_visibility' },
    ];
    if (historySharing !== undefined) {
      initial_state.push({ content: { allowed: historySharing }, state_key: '', type: 'org.example.history_sharing' });
    }
    const { room_id } = await client.createRoom({ initial_state, preset: 'private_chat' });
    await wait('the room', () => client.getRoom(room_id)?.getMyMembership() === 'join');
    return room_id;
  },
  /** Shares the whole history (MSC4268), as the web does when the member chooses "all". */
  async invite({ roomId, userId }) {
    await client.invite(roomId, userId);
  },
  async inviteWithoutHistory({ roomId, userId }) {
    await client.http.authedRequest('POST', `/rooms/${encodeURIComponent(roomId)}/invite`, undefined, { user_id: userId });
  },
  /** Sends the keys of the room's messages from `fromEventId` on, and nothing before it. */
  async shareFrom({ fromEventId, roomId, userId }) {
    const room = client.getRoom(roomId);
    const from = room.findEventById(fromEventId).getWireContent();
    const index = megolmIndex(from.ciphertext);
    const keys = (await crypto.exportRoomKeys())
      .filter((key) => key.room_id === roomId && key.session_id === from.session_id)
      .map((key) => ({
        algorithm: 'm.megolm.v1.aes-sha2',
        forwarding_curve25519_key_chain: key.forwarding_curve25519_key_chain,
        room_id: key.room_id,
        sender_claimed_keys: key.sender_claimed_keys,
        sender_key: key.sender_key,
        session_id: key.session_id,
        session_key: keyAt(key.session_key, index),
      }));
    if (keys.length === 0) throw new Error('no key to share');
    await sendEncrypted(ROOM_HISTORY, userId, { keys, room_id: roomId });
  },
  /** Imports the keys someone shared of a room this device is in, and returns how many there were. */
  async takeHistory({ roomId }) {
    const { keys } = await wait('the history', () => histories.find((history) => history.room_id === roomId));
    await wait('the room', () => client.getRoom(roomId)?.getMyMembership() === 'join');
    await crypto.importRoomKeys(keys);
    return keys.length;
  },
  async sendToDevice({ content, type, userId }) {
    await sendEncrypted(type, userId, content);
  },
  async knows({ deviceId }) {
    const userId = client.getUserId();
    return (await crypto.getUserDeviceInfo([userId])).get(userId)?.has(deviceId) ?? false;
  },
  async requestVerification() {
    request = await crypto.requestOwnUserVerification();
    return showCode();
  },
  async acceptVerification() {
    await wait('a verification request', () => request);
    await request.accept();
    return showCode();
  },
  async confirmScan() {
    (await wait('the scan', () => qr)).confirm();
    await verifying;
  },
};

for await (const line of createInterface({ input: process.stdin })) {
  const { command, ...args } = JSON.parse(line);
  let answer;
  try {
    answer = { ok: (await commands[command](args)) ?? null };
  } catch (error) {
    answer = { error: String(error?.stack ?? error) };
  }
  process.stdout.write(`${JSON.stringify(answer)}\n`);
}
process.exit(0);
