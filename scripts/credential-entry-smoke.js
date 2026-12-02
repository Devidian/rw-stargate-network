const assert = require('node:assert/strict');
const { randomUUID, createHmac } = require('node:crypto');
const { StargateRelay } = require('../dist/main.js');

const sourceId = randomUUID(), targetId = randomUUID();
const token = 'aa'.repeat(32), key = Buffer.alloc(32, 7);
const servers = new Map([[targetId, { serverId: targetId, networkCode: 'test', host: 'example.org', port: 4255, passwordProtected: true }]]);
const transfer = { transferId: randomUUID(), sourceServerId: sourceId, targetServerId: targetId,
  networkCode: 'test', state: 'ACCEPTED', expiresAt: new Date(Date.now() + 30000) };
const serverCollection = {
  async findOne(query) { const row = servers.get(query.serverId); return row && (!query.networkCode || row.networkCode === query.networkCode) ? row : null; },
  async updateOne(query, update) { const row = servers.get(query.serverId); if (update.$set) Object.assign(row, update.$set); if (update.$unset) for (const key of Object.keys(update.$unset)) delete row[key]; return { modifiedCount: 1 }; }
};
const transfers = {
  async findOne(query) {
    return Object.entries(query).every(([name, value]) => name === 'expiresAt' ? transfer.expiresAt > value.$gt
      : value.$in ? value.$in.includes(transfer[name]) : transfer[name] === value) ? transfer : null;
  },
  find() { return { limit() { return { async toArray() { return []; } }; } }; },
};
const gateId = 'LOCAL00000000001';
const gates = { async findOne(query) { return query.gateId === gateId && query.serverId === targetId && query.networkCode === 'test' ? { gateId } : null; } };
const relay = new StargateRelay(serverCollection, gates, {}, transfers, {}, new Map(), new Map([[targetId, token]]), key);
function socket() { return { readyState: 1, sent: [], send(raw) { this.sent.push(JSON.parse(raw)); } }; }
const source = { serverId: sourceId, networkCode: 'test', socket: socket(), authenticated: true, endpointClient: true };
const target = { serverId: targetId, networkCode: 'test', socket: socket(), authenticated: true, travelEnabled: true, passwordSynced: false, passwordRevision: 0 };
relay.sessions.set(sourceId, source); relay.sessions.set(targetId, target);
const message = payload => ({ payload, requestId: randomUUID() });

async function run() {
  const spoof = socket();
  await relay.receive(spoof, JSON.stringify({ v: 1, type: 'initNetwork', requestId: 'spoof', payload: { serverId: targetId } }));
  assert.equal(spoof.sent.pop().payload.code, 'server_unauthorized');
  await relay.receive(spoof, JSON.stringify({ v: 1, type: 'getServerChallenge', requestId: 'challenge', payload: {} }));
  const challenge = spoof.sent.pop().payload.challenge;
  const proof = createHmac('sha256', Buffer.from(token, 'hex')).update(`stargate-server-init\n${targetId}\n${challenge}`).digest('hex');
  await relay.receive(spoof, JSON.stringify({ v: 1, type: 'initNetwork', requestId: 'proof', payload: { serverId: targetId, serverProof: proof } }));
  assert.notEqual(spoof.sent.pop().payload.code, 'server_unauthorized');
  await relay.receive(spoof, JSON.stringify({ v: 1, type: 'initNetwork', requestId: 'replay', payload: { serverId: targetId, serverProof: proof } }));
  assert.equal(spoof.sent.pop().payload.code, 'server_unauthorized');
  await assert.rejects(relay.getTransferEndpoint(source, message({ transferId: transfer.transferId })), /credentials_unavailable/);
  await assert.rejects(relay.setEntryGate(source, message({ gateId })), /gate_not_owned_or_missing/);
  await relay.setEntryGate(target, message({ gateId }));
  assert.equal(servers.get(targetId).entryGateId, gateId);
  assert.equal(source.socket.sent.pop().type, 'entryGatesChanged');
  await relay.setEntryGate(target, message({ gateId: null }));
  assert.equal(servers.get(targetId).entryGateId, undefined);
  await relay.updateServerPassword(target, message({ password: 'secret example' }));
  const stored = JSON.stringify(servers.get(targetId));
  assert(!stored.includes('secret example'));
  await relay.getTransferEndpoint(source, message({ transferId: transfer.transferId }));
  assert.equal(source.socket.sent.pop().payload.password, 'secret example');
  source.authenticated = false;
  await assert.rejects(relay.getTransferEndpoint(source, message({ transferId: transfer.transferId })), /credentials_unavailable/);
  source.authenticated = true;
  transfer.state = 'RELEASED';
  await assert.rejects(relay.getTransferEndpoint(source, message({ transferId: transfer.transferId })), /credentials_unavailable/);
  transfer.state = 'ACCEPTED';
  await relay.updateServerPassword(target, message({ password: '' }));
  assert.equal(servers.get(targetId).encryptedPassword, undefined);
  await assert.rejects(relay.getTransferEndpoint(source, message({ transferId: transfer.transferId })), /credentials_unavailable/);
  servers.get(targetId).passwordProtected = false;
  transfer.state = 'RELEASED';
  await relay.getTransferEndpoint(source, message({ transferId: transfer.transferId }));
  const resumed = source.socket.sent.pop().payload;
  assert.equal(resumed.state, 'RELEASED');
  assert.equal(resumed.password, undefined);
  console.log('Credential authorization and encrypted storage checks passed');
}
run().catch(error => { console.error(error); process.exitCode = 1; });
