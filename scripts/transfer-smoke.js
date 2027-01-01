// Isolated integration test: starts/restarts a relay process and removes only its unique test database.
const assert = require('node:assert/strict');
const { createHmac, randomBytes, randomUUID } = require('node:crypto');
const { spawn } = require('node:child_process');
const { MongoClient } = require('mongodb');
const WebSocket = require('ws');
const databaseName = `stargate_transfer_test_${randomUUID().replaceAll('-', '')}`;
const mongoUri = process.env.MONGODB_URI;
if (!mongoUri) throw new Error('MONGODB_URI is required for the isolated transfer test');
const port = 47017;
const profile = { World_GameMode: 'Survival', World_OreAmount: 'Normal', Settings_BlueprintsRequireResources: 'True',
  Settings_GameMode: 'Survival', Settings_OreSmeltingDurationFactor: '1' };
const data = { inventory: 'AQID', clothes: 'BAUG', health: 90, hunger: 80, thirst: 70, stamina: 60 };
const secureSourceId = randomUUID(), secureTargetId = randomUUID();
const serverKeys = { [secureSourceId]: randomBytes(32).toString('hex'), [secureTargetId]: randomBytes(32).toString('hex') };
const credentialKey = randomBytes(32).toString('hex');
let relay;
let clients = [];

function startRelay() {
  return new Promise((resolve, reject) => {
    relay = spawn(process.execPath, ['dist/main.js'], { env: { ...process.env, PORT: String(port), DIAL_STEP_MS: "10", GATE_OPEN_MS: "1000", MONGODB_DATABASE: databaseName,
      STARGATE_SERVER_KEYS_JSON: JSON.stringify(serverKeys), STARGATE_CREDENTIAL_KEY: credentialKey },
      stdio: ['ignore', 'pipe', 'pipe'] });
    const timeout = setTimeout(() => reject(new Error('relay startup timeout')), 10000);
    relay.once('exit', code => { clearTimeout(timeout); if (code) reject(new Error(`relay exited ${code}`)); });
    relay.stderr.on('data', chunk => process.stderr.write(chunk));
    relay.stdout.on('data', chunk => { if (chunk.toString().includes('Stargate relay listening')) { clearTimeout(timeout); resolve(); } });
  });
}

async function stopRelay() {
  for (const client of clients) client.socket.terminate();
  clients = [];
  if (relay && relay.exitCode === null) await new Promise(resolve => { relay.once('exit', resolve); relay.kill('SIGKILL'); });
}

async function connect(serverId, override = 'transfer-smoke', travelEnabled = true, options = {}) {
  const socket = new WebSocket(`ws://127.0.0.1:${port}/ws`);
  const queue = [], waiters = [];
  socket.on('message', raw => {
    const value = JSON.parse(raw.toString());
    const index = waiters.findIndex(waiter => waiter.predicate(value));
    if (index < 0) queue.push(value);
    else { const [waiter] = waiters.splice(index, 1); clearTimeout(waiter.timeout); waiter.resolve(value); }
  });
  await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
  const client = { socket, code: undefined, send(type, requestId, payload) {
    socket.send(JSON.stringify({ v: 1, type, requestId, networkCode: this.code, payload }));
  }, wait(predicate) {
    const index = queue.findIndex(predicate);
    if (index >= 0) return Promise.resolve(queue.splice(index, 1)[0]);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve, timeout: setTimeout(() => {
        waiters.splice(waiters.indexOf(waiter), 1); reject(new Error('transfer response timeout'));
      }, 15000) };
      waiters.push(waiter);
    });
  }, async request(type, payload) {
    const id = randomUUID(); this.send(type, id, payload); return this.wait(value => value.requestId === id);
  } };
  clients.push(client);
  let serverProof;
  if (options.key) {
    const challenge = await client.request('getServerChallenge', {});
    assert.equal(challenge.type, 'serverChallenge');
    serverProof = createHmac('sha256', Buffer.from(options.key, 'hex'))
      .update(['stargate-server-init', serverId, challenge.payload.challenge].join('\n')).digest('hex');
  }
  const ready = await client.request('initNetwork', { serverId, name: serverId, host: '127.0.0.1', port: 30001,
    dialSequenceVersion: 1, travelEnabled, world: profile, plugins: ['transfer-test'], forbiddenActions: { ChangeGameMode: true }, override,
    serverProof, passwordProtected: options.protected, transferEndpoint: options.endpoint, serverCredentials: !!options.key, ...options.fields });
  if (options.denied || options.deniedCode) {
    assert.equal(ready.payload.code, options.deniedCode ?? 'server_unauthorized');
    return client;
  }
  assert.equal(ready.type, 'networkReady'); client.code = ready.payload.networkCode;
  if (options.fields?.gateMetadata) assert.equal(ready.payload.gateMetadata, true);
  if (options.key) assert.equal(ready.payload.serverCredentials, true);
  return client;
}

async function open(a, b, gateA, gateB) {
  await new Promise(resolve => setTimeout(resolve, 1200));
  const request = randomUUID();
  a.send('dialGate', request, { gateId: gateB, originGateId: gateA });
  const incoming = await b.wait(value => value.type === 'dialIn');
  b.send('gateFree', randomUUID(), { gateId: gateB, dialId: incoming.payload.dialId });
  await a.wait(value => value.type === 'gateState' && value.payload.gateId === gateA
    && value.payload.connectionId === incoming.payload.dialId && value.payload.state === 'OPEN');
  const early = await a.request('transferStart', { transferId: randomUUID(), uid: 'too-early',
    sourceGateId: gateA, targetGateId: gateB, data });
  assert.equal(early.payload.code, 'gate_not_open');
  assert.equal((await a.wait(value => value.requestId === request && value.type !== 'dialProgress')).type, 'gateFree');
}

async function prepare(a, b, gateA, gateB, uid) {
  await open(a, b, gateA, gateB);
  const id = randomUUID();
  const queued = await a.request('transferStart', { transferId: id, uid, sourceGateId: gateA, targetGateId: gateB, data });
  assert.equal(queued.type, 'transferQueued');
  assert.equal((await b.wait(value => value.type === 'incomingTransfer' && value.payload.transferId === id)).payload.data.inventory, data.inventory);
  return id;
}

async function acceptAndRelease(a, b, id) {
  assert.equal((await b.request('transferAccepted', { transferId: id })).type, 'transferAcceptedAck');
  await a.wait(value => value.type === 'transferAccepted' && value.payload.transferId === id);
  a.send('transferReleased', randomUUID(), { transferId: id });
  assert.equal((await a.wait(value => value.type === 'transferReleased' && value.payload.transferId === id)).payload.state, 'RELEASED');
}

async function credentialsAndEntries(db) {
  const network = 'secure-smoke';
  const source = () => connect(secureSourceId, network, true, { key: serverKeys[secureSourceId], endpoint: true });
  const target = () => connect(secureTargetId, network, true, { key: serverKeys[secureTargetId], endpoint: true, protected: true });
  const password = randomBytes(12).toString('hex');
  const changed = randomBytes(12).toString('hex');
  const update = async (client, value) =>
    assert.equal((await client.request('updateServerPassword', { password: value })).type, 'serverPasswordUpdated');
  let a = await source(), b = await target();
  await update(a, '');
  const legacy = await connect('legacy-secure', network);
  const gateA = (await a.request('registerGate', {})).payload.gateId;
  const gateB = (await b.request('registerGate', {})).payload.gateId;
  const alternate = (await b.request('registerGate', {})).payload.gateId;
  assert.equal((await legacy.request('setEntryGate', { gateId: gateB })).payload.code, 'gate_not_owned_or_missing');
  assert.equal((await b.request('setEntryGate', { gateId: gateB })).type, 'entryGateSet');
  await a.wait(value => value.type === 'entryGatesChanged');
  assert.deepEqual((await a.request('getEntryGates', {})).payload.gates.map(g => g.gateId), [gateB]);
  assert.deepEqual((await a.request('syncAddressBook', { uid: 'undiscovered', pending: [] })).payload.gates, []);
  await a.request('syncAddressBook', { uid: 'discovered', pending: [gateB, gateB] });
  assert.equal((await b.request('setEntryGate', { gateId: alternate })).type, 'entryGateSet');
  assert.deepEqual((await a.request('getEntryGates', {})).payload.gates.map(g => g.gateId), [alternate]);
  assert.deepEqual((await a.request('syncAddressBook', { uid: 'discovered', pending: [] })).payload.gates, [gateB]);
  const attempt = { uid: 'secure-traveller', sourceGateId: gateA, targetGateId: gateB, data };
  await open(a, b, gateA, gateB);
  assert.equal((await a.request('transferStart', { ...attempt, transferId: randomUUID() })).payload.code, 'credentials_unavailable');
  await update(b, password);
  const legacyGate = (await legacy.request('registerGate', {})).payload.gateId;
  await open(legacy, b, legacyGate, gateB);
  assert.equal((await legacy.request('transferStart', { ...attempt, sourceGateId: legacyGate, transferId: randomUUID() })).payload.code,
    'credentials_unavailable');
  const id = await prepare(a, b, gateA, gateB, attempt.uid);
  assert.equal((await a.request('getTransferEndpoint', { transferId: id })).payload.code, 'transfer_not_found');
  assert.equal((await b.request('transferAccepted', { transferId: id })).type, 'transferAcceptedAck');
  const accepted = await a.wait(value => value.type === 'transferAccepted' && value.payload.transferId === id);
  assert.equal(accepted.payload.password, undefined);
  assert.equal((await b.request('getTransferEndpoint', { transferId: id })).payload.code, 'transfer_not_found');
  assert.ok((await a.request('getTransferEndpoint', { transferId: id })).payload.password === password);
  const servers = db.collection('servers');
  const sealed = (await servers.findOne({ serverId: secureTargetId })).encryptedPassword;
  assert.ok(sealed && !JSON.stringify(sealed).includes(password));
  await stopRelay(); await startRelay();
  assert.deepEqual((await servers.findOne({ serverId: secureTargetId })).encryptedPassword, sealed);
  await connect(secureTargetId, network, true, { denied: true });
  a = await source(); b = await target();
  await update(a, '');
  assert.equal((await a.request('getTransferEndpoint', { transferId: id })).payload.code, 'credentials_unavailable');
  await update(b, changed);
  assert.ok((await a.request('getTransferEndpoint', { transferId: id })).payload.password === changed);
  assert.equal((await a.request('transferStatus', { transferId: id })).payload.password, undefined);
  assert.deepEqual((await a.request('getEntryGates', {})).payload.gates.map(g => g.gateId), [alternate]);
  a.send('transferReleased', randomUUID(), { transferId: id });
  await a.wait(value => value.type === 'transferReleased' && value.payload.transferId === id);
  assert.equal((await a.request('getTransferEndpoint', { transferId: id })).payload.code, 'credentials_unavailable');
  assert.equal((await a.request('transferAbort', { transferId: id })).payload.state, 'ABORTED');
  await update(b, '');
  assert.equal((await servers.findOne({ serverId: secureTargetId })).encryptedPassword, undefined);
  assert.equal((await b.request('unregisterGate', { gateId: alternate })).type, 'gateUnregistered');
  assert.deepEqual((await a.request('getEntryGates', {})).payload.gates, []);
  console.log('Verified protected endpoints, legacy denial, encrypted persistence and Entry Gate visibility');
}

async function compatibilityMigrations(db) {
  const network = 'compat-migration-smoke';
  const id = `compat-owner-${randomUUID()}`;
  const v2Profile = { version: 2, gameMode: 'survival', restrictGameModeChange: true,
    blueprintsRequireResources: true, oreAvailability: 'default', craftingProgression: true };
  const expected = 'v2:b1708d59912005de15d6229c28245a85';
  const v2Fields = { override: '', automaticNetworkVersion: 2, compatibilityProtocol: 2, compatibilityProfile: v2Profile };
  let owner = await connect(id, network);
  const peer = await connect(`compat-legacy-${randomUUID()}`, network);
  const capability = await owner.request('getNetworkCompatibility', {});
  assert.deepEqual(capability.payload.versions, [2]);
  const gate = (await owner.request('registerGate', {})).payload.gateId;
  assert.equal((await owner.request('setEntryGate', { gateId: gate })).type, 'entryGateSet');
  assert.deepEqual((await peer.request('syncAddressBook', { uid: 'compat-discovered', pending: [gate] })).payload.gates, [gate]);
  const transferId = randomUUID();
  await db.collection('transfers').insertOne({ transferId, uid: 'compat-player', networkCode: network,
    sourceServerId: id, targetServerId: 'other', sourceGateId: gate, targetGateId: 'other', state: 'CLAIMED',
    payload: {}, createdAt: new Date(), updatedAt: new Date(), expiresAt: new Date(Date.now() + 60000) });
  await connect(id, network, true, { fields: v2Fields, deniedCode: 'network_custody_pending' });
  assert.equal((await owner.request('getEntryGates', {})).type, 'entryGates');
  await db.collection('transfers').updateOne({ transferId }, { $set: { state: 'DONE' } });
  owner = await connect(id, network, true, { fields: v2Fields });
  assert.equal(owner.code, expected);
  assert.equal(peer.code, network);
  const peerV2 = await connect(`compat-v2-${randomUUID()}`, network, true, { fields: v2Fields });
  assert.equal(peerV2.code, expected);
  assert.deepEqual((await peerV2.request('getEntryGates', {})).payload.gates.map(row => row.gateId), [gate]);
  assert.deepEqual((await peerV2.request('syncAddressBook', { uid: 'compat-discovered', pending: [] })).payload.gates, [gate]);
  await connect(id, network, true, { deniedCode: 'compatibility_protocol_required' });
  owner = await connect(id, network, true, { fields: { compatibilityProtocol: 2 } });
  assert.equal(owner.code, network);
  assert.equal((await db.collection('servers').findOne({ serverId: id })).entryGateId, gate);
  assert(await db.collection('address_books').findOne({ networkCode: network, uid: 'compat-discovered', gateId: gate }));
  await stopRelay();
  await db.collection('servers').updateOne({ serverId: id }, { $set: { migration: { from: network, to: expected } } });
  await db.collection('address_books').updateOne({ networkCode: expected, uid: 'compat-discovered', gateId: gate },
    { $setOnInsert: { learnedAt: new Date() } }, { upsert: true });
  await db.collection('gates').updateOne({ gateId: gate }, { $set: { networkCode: expected } });
  await startRelay();
  const recovered = await db.collection('servers').findOne({ serverId: id });
  assert.equal(recovered.networkCode, expected);
  assert.equal(recovered.entryGateId, gate);
  assert.equal(recovered.migration, undefined);
  assert(await db.collection('address_books').findOne({ networkCode: expected, uid: 'compat-discovered', gateId: gate }));
  assert.equal(await db.collection('address_books').findOne({ networkCode: network, uid: 'compat-discovered', gateId: gate }), null);
  console.log('Verified V2 mixed peers, custody guard, rollback and Mongo migration recovery');
}

async function checkMapRegistry(db) {
  const map = { fields: { gateMetadata: true } };
  const viewer = await connect('map-viewer', 'map-test', true, map);
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  const owner = await connect('map-owner', 'map-test', true, map);
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  const legacy = await connect('map-legacy', 'map-test');
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  const disabled = await connect('map-disabled', 'map-test', false, map);
  const other = await connect('map-other', 'other-network', true, map);
  const gateId = 'LOCAL00000000001';
  const location = { sectorX: -1, sectorZ: 0, region: 'Temperate', biome: 'Forest' };
  const registration = await owner.request('registerGate', { gateId, ...location, personal: 'Private' });
  assert.equal(registration.type, 'gateRegistered');
  const stored = await db.collection('gates').findOne({ gateId });
  assert.equal(stored.personal, undefined);
  assert.equal(stored.sectorZ, 0);
  const update = { gateId, biome: 'Desert', region: null };
  assert.equal((await viewer.request('setGateMetadata', update)).payload.code, 'gate_not_owned_or_missing');
  assert.equal((await other.request('setGateMetadata', update)).payload.code, 'gate_not_owned_or_missing');
  assert.equal((await owner.request('setGateMetadata', { gateId, sectorX: 1 })).payload.code, 'invalid_gate_sector');
  assert.equal((await owner.request('setGateMetadata', update)).type, 'gateMetadataSet');
  await viewer.wait(msg => msg.type === 'entryGatesChanged' && msg.payload.metadataChanged);
  const snapshot = await viewer.request('getEntryGates', {});
  assert.deepEqual(snapshot.payload.gates, []);
  assert.deepEqual(snapshot.payload.worlds.map(w => w.serverId).sort(), ['map-legacy', 'map-owner', 'map-viewer']);
  assert.ok(snapshot.payload.worlds.every(w => w.online));
  assert.equal((await disabled.request('getEntryGates', {})).payload.worlds, undefined);
  assert.deepEqual((await other.request('getEntryGates', {})).payload.gates, []);
  assert.deepEqual((await viewer.request('syncAddressBook', { uid: 'unknown', pending: [] })).payload.details, []);
  const known = await viewer.request('syncAddressBook', { uid: 'known', pending: [gateId] });
  const detail = { gateId, address: registration.payload.address, localAddress: gateId, alias: '',
    ...location, biome: 'Desert', serverId: 'map-owner', entry: false };
  assert.deepEqual(known.payload.details, [detail]);
  const learned = await db.collection('address_books').findOne({ uid: 'known', gateId });
  assert.equal(learned.sectorX, undefined);
  assert.equal(learned.biome, undefined);
  assert.equal((await owner.request('setEntryGate', { gateId })).type, 'entryGateSet');
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  assert.deepEqual((await viewer.request('getEntryGates', {})).payload.gates, [{ ...detail, entry: true }]);
  assert.deepEqual((await legacy.request('getEntryGates', {})).payload, {
    gates: [{ gateId, address: registration.payload.address, localAddress: gateId, alias: '' }]
  });
  legacy.socket.terminate();
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  const remaining = await viewer.request('getEntryGates', {});
  assert.deepEqual(remaining.payload.worlds.map(w => w.serverId).sort(), ['map-owner', 'map-viewer']);
  owner.socket.terminate();
  await viewer.wait(msg => msg.type === 'entryGatesChanged');
  const disconnected = await viewer.request('getEntryGates', {});
  assert.equal(disconnected.payload.worlds.find(w => w.serverId === 'map-owner').online, false);
  const oldOwner = await connect('map-owner', 'map-test');
  assert.equal((await oldOwner.request('registerGate', { gateId })).payload.address, detail.address);
  assert.deepEqual((await viewer.request('getEntryGates', {})).payload.gates, [{ ...detail, entry: true }]);
  assert.deepEqual((await viewer.request('syncAddressBook', { uid: 'known', pending: [] })).payload.details,
    [{ ...detail, entry: true }]);
  console.log('Stargate map registry passed: ownership, discovery, offline worlds and legacy registration');
}

async function run() {
  const mongo = new MongoClient(mongoUri);
  await mongo.connect();
  try {
    await startRelay();
    await checkMapRegistry(mongo.db(databaseName));
    let a = await connect('source'), b = await connect('target');
    const gateA = (await a.request('registerGate', {})).payload.gateId;
    const gateB = (await b.request('registerGate', {})).payload.gateId;
    assert.match(gateA, /^[0-9A-F]{16}$/);
    const localGateId = `LOCAL${randomUUID().replaceAll('-', '').slice(0, 11).toUpperCase()}`;
    const localRegistration = await a.request('registerGate', { gateId: localGateId });
    assert.equal(localRegistration.type, 'gateRegistered');
    assert.equal(localRegistration.payload.gateId, localGateId);
    assert.match(localRegistration.payload.address, /^[0-9A-F]{16}$/);
    assert.notEqual(localRegistration.payload.address, localGateId);
    assert.equal((await a.request('registerGate', { gateId: localGateId })).payload.address,
      localRegistration.payload.address);
    const legacyLocalAddress = `LOCAL${randomUUID().replaceAll('-', '').slice(0, 11).toUpperCase()}`;
    assert.equal((await a.request('setGateLocalAddress', { gateId: gateA,
      localAddress: legacyLocalAddress })).type, 'gateLocalAddressSet');
    assert.equal((await b.request('setGateLocalAddress', { gateId: gateA,
      localAddress: legacyLocalAddress })).payload.code, 'gate_not_owned_or_missing');
    const legacyBook = await b.request('syncAddressBook', { uid: 'legacy-gate-player', pending: [gateA] });
    assert.equal(legacyBook.payload.details[0].localAddress, legacyLocalAddress);
    await mongo.db(databaseName).collection('gates').updateOne({ gateId: localGateId }, { $unset: { address: '' } });
    const migratedAddress = (await a.request('registerGate', { gateId: localGateId })).payload.address;
    assert.match(migratedAddress, /^[0-9A-F]{16}$/);
    assert.notEqual(migratedAddress, localGateId);
    assert.equal((await a.request('setGateAlias', { gateId: localGateId, alias: 'Alpha Gate' })).type, 'gateAliasSet');
    assert.equal((await b.request('setGateAlias', { gateId: localGateId, alias: 'Wrong Owner' })).payload.code,
      'gate_not_owned_or_missing');
    const localBook = await b.request('syncAddressBook', { uid: 'local-gate-player', pending: [localGateId] });
    assert.deepEqual(localBook.payload.gates, [localGateId]);
    assert.deepEqual(localBook.payload.details, [{ gateId: localGateId,
      address: migratedAddress, localAddress: localGateId, alias: 'Alpha Gate' }]);
    const globalDialId = randomUUID();
    b.send('dialGate', globalDialId, { gateId: migratedAddress, originGateId: gateB });
    const localIncoming = await a.wait(value => value.type === 'dialIn' && value.payload.gateId === localGateId);
    a.send('gateFree', randomUUID(), { gateId: localGateId, dialId: localIncoming.payload.dialId });
    const globalDial = await b.wait(value => value.requestId === globalDialId && value.type === 'gateFree');
    assert.equal(globalDial.payload.gateId, localGateId);
    const localTransferId = randomUUID();
    assert.equal((await b.request('transferStart', { transferId: localTransferId, uid: 'local-gate-player',
      sourceGateId: gateB, targetGateId: localGateId, data })).type, 'transferQueued');
    assert.equal((await a.wait(value => value.type === 'incomingTransfer'
      && value.payload.transferId === localTransferId)).payload.targetGateId, localGateId);
    assert.equal((await b.request('transferAbort', { transferId: localTransferId })).payload.state, 'ABORTED');
    await new Promise(resolve => setTimeout(resolve, 1200));
    assert.equal((await a.request('unregisterGate', { gateId: localGateId })).type, 'gateUnregistered');
    await b.wait(value => value.type === 'addressRemoved' && value.payload.gateId === localGateId);
    assert.deepEqual((await b.request('syncAddressBook', { uid: 'local-gate-player', pending: [] })).payload.gates, []);
    assert.deepEqual((await a.request('syncAddressBook', { uid: 'book-player', pending: [] })).payload.gates, []);
    assert.deepEqual((await a.request('syncAddressBook', { uid: 'book-player', pending: [gateB, gateB] })).payload.gates, [gateB]);
    assert.deepEqual((await b.request('syncAddressBook', { uid: 'book-player', pending: [] })).payload.gates, [gateB]);
    assert.deepEqual((await b.request('syncAddressBook', { uid: 'other-player', pending: [] })).payload.gates, []);
    const disposableGate = (await b.request('registerGate', {})).payload.gateId;
    assert.deepEqual((await a.request('syncAddressBook', { uid: 'book-player', pending: [disposableGate] })).payload.gates.sort(),
      [gateB, disposableGate].sort());
    assert.equal((await b.request('unregisterGate', { gateId: disposableGate })).type, 'gateUnregistered');
    assert.equal((await a.wait(value => value.type === 'addressRemoved' && value.payload.gateId === disposableGate)).type, 'addressRemoved');
    assert.deepEqual((await a.request('syncAddressBook', { uid: 'book-player', pending: [disposableGate] })).payload.gates, [gateB]);
    const localOnly = await connect('local-only', 'transfer-smoke', false);
    const localGate = (await localOnly.request('registerGate', {})).payload.gateId;
    assert.match(localGate, /^[0-9A-F]{16}$/);
    assert.equal((await localOnly.request('getAddressList', {})).payload.code, 'network_disabled');
    assert.equal((await localOnly.request('dialGate', { gateId: gateB, originGateId: localGate })).payload.code, 'network_disabled');
    const visible = await a.request('getAddressList', {});
    assert.equal(visible.payload.gates.some(gate => gate.gateId === localGate), false);
    const disabledRequest = randomUUID();
    a.send('dialGate', disabledRequest, { gateId: localGate, originGateId: gateA });
    const disabledDial = await a.wait(value => value.requestId === disabledRequest && value.type === 'dialFail');
    assert.equal(disabledDial.payload.reason, 'gate_offline');
    // Wire-level priority: start the reverse dial after two source chevrons.
    a.send('dialGate', 'priority-a', { gateId: gateB, originGateId: gateA });
    await a.wait(value => value.requestId === 'priority-a' && value.type === 'dialProgress' && value.payload.chevron === 2);
    const early = await a.request('transferStart', { transferId: randomUUID(), uid: 'too-early', sourceGateId: gateA, targetGateId: gateB, data });
    assert.equal(early.payload.code, 'gate_not_open');
    b.send('dialGate', 'priority-b', { gateId: gateA, originGateId: gateB });
    assert.equal((await b.wait(value => value.requestId === 'priority-b' && value.type === 'dialFail')).payload.reason, 'incoming_priority');
    const priorityIncoming = await b.wait(value => value.type === 'dialIn');
    b.send('gateFree', randomUUID(), { gateId: gateB, dialId: priorityIncoming.payload.dialId });
    assert.equal((await a.wait(value => value.requestId === 'priority-a' && value.type === 'gateFree')).type, 'gateFree');
    const first = await prepare(a, b, gateA, gateB, 'traveller-1');
    assert.equal((await b.request('transferClaim', { transferId: first })).payload.code, 'transfer_not_claimable');
    assert.equal((await a.request('transferClaim', { transferId: first })).payload.code, 'transfer_not_found');
    await acceptAndRelease(a, b, first);
    assert.equal((await b.request('transferClaim', { transferId: first })).payload.state, 'CLAIMED');
    // A crash after claim cannot permit the origin to restore its inventory.
    await stopRelay(); await startRelay();
    a = await connect('source'); b = await connect('target');
    assert.equal((await b.request('transferStatus', { transferId: first })).payload.state, 'CLAIMED');
    assert.equal((await a.request('transferAbort', { transferId: first })).payload.code, 'transfer_already_claimed');
    assert.equal((await b.request('transferDone', { transferId: first })).type, 'transferDoneAck');
    assert.equal((await a.wait(value => value.type === 'transferDone' && value.payload.transferId === first)).payload.state, 'DONE');
    assert.equal((await b.request('transferDone', { transferId: first })).payload.state, 'DONE');
    assert.equal((await a.request('transferStart', { transferId: first, uid: 'traveller-1', sourceGateId: gateA, targetGateId: gateB, data })).payload.state, 'DONE');

    const returning = await prepare(b, a, gateB, gateA, 'traveller-1');
    await acceptAndRelease(b, a, returning);
    assert.equal((await a.request('transferClaim', { transferId: returning })).payload.state, 'CLAIMED');
    assert.equal((await a.request('transferDone', { transferId: returning })).payload.state, 'DONE');
    await b.wait(value => value.type === 'transferDone' && value.payload.transferId === returning);

    const second = await prepare(a, b, gateA, gateB, 'traveller-1');
    await acceptAndRelease(a, b, second);
    assert.equal((await a.request('transferAbort', { transferId: second })).payload.state, 'ABORTED');
    assert.equal((await b.request('transferClaim', { transferId: second })).payload.code, 'transfer_not_claimable');
    assert.equal((await a.request('transferAbort', { transferId: second })).payload.state, 'ABORTED');

    // Declining a native confirmation must allow the same player to retry the
    // SAME open wormhole, without another dial and without extending its expiry.
    const retry = randomUUID();
    const retryPayload = { transferId: retry, uid: 'traveller-1', sourceGateId: gateA, targetGateId: gateB, data };
    assert.equal((await a.request('transferStart', retryPayload)).type, 'transferQueued');
    await b.wait(value => value.type === 'incomingTransfer' && value.payload.transferId === retry);
    assert.equal((await a.request('transferStart', { ...retryPayload, transferId: randomUUID() })).payload.code, 'player_transfer_active');
    await acceptAndRelease(a, b, retry);
    assert.equal((await a.request('transferAbort', { transferId: retry })).payload.state, 'ABORTED');
    await new Promise(resolve => setTimeout(resolve, 1200));
    assert.equal((await a.request('transferStart', { ...retryPayload, transferId: randomUUID() })).payload.code, 'gate_not_open');

    const third = await prepare(a, b, gateA, gateB, 'traveller-1');
    await stopRelay(); await startRelay();
    a = await connect('source'); b = await connect('target');
    assert.equal((await b.wait(value => value.type === 'incomingTransfer' && value.payload.transferId === third)).payload.state, 'PENDING');
    await open(a, b, gateA, gateB);
    assert.equal((await a.request('transferStart', { transferId: randomUUID(), uid: 'traveller-1', sourceGateId: gateA, targetGateId: gateB, data })).payload.code, 'player_transfer_active');
    await mongo.db(databaseName).collection('transfers').updateOne({ transferId: third }, { $set: { expiresAt: new Date(0) } });
    assert.equal((await a.wait(value => value.type === 'transferFailed' && value.payload.transferId === third)).payload.state, 'ABORTED');
    assert.equal((await b.request('transferClaim', { transferId: third })).payload.code, 'transfer_not_claimable');
    const foreign = await connect('foreign', 'other-network');
    assert.equal((await foreign.request('transferStatus', { transferId: first })).payload.code, 'transfer_not_found');
    console.log('Stargate transfer integration passed: dial priority, early warp denial, claim, crash/restart, pending replay, duplicate completion, return, abort/retry through same window, window expiry, ownership and single active transfer');
    await credentialsAndEntries(mongo.db(databaseName));
    await compatibilityMigrations(mongo.db(databaseName));
  } finally {
    await stopRelay();
    await mongo.db(databaseName).dropDatabase();
    await mongo.close();
  }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
