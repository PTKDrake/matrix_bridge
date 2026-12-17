// A chat device on matrix-js-sdk, the SDK web apps use, driven by the Rust tests with one JSON command per line.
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
    client.on('RoomMember.membership', (event, member) => {
      if (member.userId === userId && member.membership === 'invite') void client.joinRoom(member.roomId);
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
    const event = client.getRoom(roomId)?.findEventById(eventId);
    if (!event) return null;
    await client.decryptEventIfNeeded(event);
    if (event.isDecryptionFailure()) {
      await crypto.restoreKeyBackup().catch(() => {});
      await event.attemptDecryption(client.getCrypto(), { isRetry: true }).catch(() => {});
    }
    return event.isDecryptionFailure() || event.isEncrypted() === false ? null : (event.getContent().body ?? null);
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
