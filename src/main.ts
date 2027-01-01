import { TransferStateStore, type TransferRecord, type TransferState } from './transfer-state.js';
import { DialCoordinator, type DialPeer } from './dial-coordinator.js';
import { observedGameHost } from './observed-host.js';
import { createServer } from 'node:http';
import { createCipheriv, createDecipheriv, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { MongoClient, MongoServerError, type Collection } from 'mongodb';
import WebSocket, { WebSocketServer } from 'ws';
import { canonicalCode, canonicalCodeV2, gateMetadata, MAX_PAYLOAD, parseMessage, stringValue, TRANSFER_WINDOW_MS,
  type GateMetadata, type Message, type WorldProfile, WORLD_KEYS } from './protocol.js';

type ServerRecord = { serverId: string; name: string; host: string; port: number; networkCode: string; computedCode: string; world: WorldProfile; plugins: string[]; forbiddenActions: Record<string, boolean>; travelEnabled: boolean; online: boolean; updatedAt: Date; passwordProtected?: boolean; encryptedPassword?: { iv: string; tag: string; ciphertext: string }; entryGateId?: string; migration?: { from: string; to: string } };
type GateRecord = GateMetadata & { gateId: string; serverId: string; networkCode: string; address?: string; localAddress?: string; alias?: string; createdAt: Date };
type MapWorld = Pick<ServerRecord, 'serverId' | 'name' | 'entryGateId' | 'travelEnabled'>;
type AddressBookRecord = { networkCode: string; uid: string; gateId: string; learnedAt: Date };
type PlayerRecord = { uid: string; serverId: string; networkCode: string; name: string; playTimeSeconds: number; permissionGroup: string | null; updatedAt: Date };
type Session = DialPeer & { socket: WebSocket; travelEnabled: boolean; authenticated: boolean; passwordSynced: boolean; passwordRevision: number; credentialClient: boolean; endpointClient: boolean; gateMetadata?: boolean };
type Window = { sourceServerId: string; targetServerId: string; sourceGateId: string; targetGateId: string; expiresAt: number; connectionId: string };

export class StargateRelay {
  private readonly sessions = new Map<string, Session>();
  private readonly observedHosts = new WeakMap<WebSocket, string>();
  private readonly challenges = new WeakMap<WebSocket, { value: string; expiresAt: number }>();
  private readonly dialing: DialCoordinator<Session>;
  private readonly windows = new Map<string, Window>();
  private readonly membershipWrites = new Map<string, Promise<void>>();
  private readonly playerWrites = new Map<string, Promise<void>>();
  private readonly credentialWrites = new Map<string, Promise<void>>();
  private readonly entryWrites = new Map<string, Promise<void>>();
  private readonly transferStates: TransferStateStore;
  constructor(private readonly servers: Collection<ServerRecord>, private readonly gates: Collection<GateRecord>,
    private readonly players: Collection<PlayerRecord>, private readonly transfers: Collection<TransferRecord>,
    private readonly addressBooks: Collection<AddressBookRecord>,
    private readonly erasureKeys: ReadonlyMap<string, string> = new Map(),
    private readonly serverKeys: ReadonlyMap<string, string> = new Map(),
    private readonly credentialKey?: Buffer) {
    this.transferStates = new TransferStateStore(transfers);
    const duration = (key: string, fallback: number, max: number) => {
      const value = Number(process.env[key] ?? fallback);
      if (!Number.isInteger(value) || value < 10 || value > max) throw new Error(`invalid_${key}`);
      return value;
    };
    this.dialing = new DialCoordinator(async (source, gateId) => {
      if (!source.travelEnabled) return { reason: 'network_disabled' };
      const gate = await this.gates.findOne({ gateId, networkCode: source.networkCode });
      if (this.sessions.get(source.serverId) !== source) return { reason: 'disconnected' };
      if (!gate) return { reason: 'gate_unavailable' };
      if (gate.serverId === source.serverId) return { reason: 'same_server' };
      const peer = this.sessions.get(gate.serverId);
      if (!peer || peer.networkCode !== source.networkCode || !peer.travelEnabled) return { reason: 'gate_offline' };
      if (peer.dialSequenceVersion !== 1) return { reason: 'dial_sequence_required' };
      return { peer };
    }, (peer, type, id, payload) => this.send(peer.socket, type, id, payload), connection => {
      this.windows.set(`${connection.source.serverId}:${connection.targetGate}`, {
        sourceServerId: connection.source.serverId, targetServerId: connection.target.serverId,
        sourceGateId: connection.sourceGate, targetGateId: connection.targetGate,
        expiresAt: connection.expiresAt, connectionId: connection.id });
    }, connection => {
      const key = `${connection.source.serverId}:${connection.targetGate}`;
      if (this.windows.get(key)?.connectionId === connection.id) this.windows.delete(key);
    }, duration('DIAL_STEP_MS', 7000, 7000), duration('GATE_OPEN_MS', 60000, 60000));
  }

  async tickDialing(): Promise<void> { await this.dialing.tick(); }

  async initialize(): Promise<void> {
    await Promise.all([
      this.servers.createIndex({ serverId: 1 }, { unique: true }),
      this.servers.createIndex({ networkCode: 1, online: 1 }),
      this.gates.createIndex({ gateId: 1 }, { unique: true }),
      this.gates.createIndex({ networkCode: 1, address: 1 }, { unique: true,
        partialFilterExpression: { address: { $type: 'string' } } }),
      this.gates.createIndex({ networkCode: 1, localAddress: 1 }, { unique: true,
        partialFilterExpression: { localAddress: { $type: 'string' } } }),
      this.gates.createIndex({ networkCode: 1, serverId: 1 }),
      this.addressBooks.createIndex({ networkCode: 1, uid: 1, gateId: 1 }, { unique: true }),
      this.addressBooks.createIndex({ networkCode: 1, gateId: 1 }),
      this.players.createIndex({ uid: 1, serverId: 1 }, { unique: true }),
      this.players.createIndex({ networkCode: 1, uid: 1 }),
      this.transfers.createIndex({ transferId: 1 }, { unique: true }),
      this.transfers.createIndex({ networkCode: 1, uid: 1 }, { unique: true,
        partialFilterExpression: { state: { $in: ['PENDING', 'ACCEPTED', 'RELEASED', 'CLAIMED'] } } }),
      this.transfers.createIndex({ targetServerId: 1, state: 1 }),
      this.transfers.createIndex({ sourceServerId: 1, state: 1 })
    ]);
    await this.servers.updateMany({}, { $set: { online: false } });
    const interrupted = await this.servers.find({ migration: { $exists: true } }).toArray();
    for (const server of interrupted) if (server.migration)
      await this.migrateMembership(server.serverId, server.migration.from, server.migration.to);
  }

  async disconnect(socket: WebSocket): Promise<void> {
    await this.withMembershipLocks(['\0registry'], () => this.disconnectLocked(socket));
  }

  private async disconnectLocked(socket: WebSocket): Promise<void> {
    const disconnected = [...this.sessions.values()].find(s => s.socket === socket)?.serverId;
    for (const [id, session] of this.sessions) {
      if (session.socket !== socket) continue;
      this.dialing.disconnect(session);
      this.sessions.delete(id);
      await this.servers.updateOne({ serverId: id }, { $set: { online: false, updatedAt: new Date() } });
      if (session.travelEnabled) this.broadcastMapChange(session.networkCode);
    }
    for (const [key, window] of this.windows) if (window.sourceServerId === disconnected
        || window.targetServerId === disconnected) this.windows.delete(key);
  }

  async receive(socket: WebSocket, raw: string): Promise<void> {
    let message: Message;
    try { message = parseMessage(raw); }
    catch (error) { this.send(socket, 'error', 'invalid', { code: error instanceof Error && !(error instanceof SyntaxError) ? error.message : 'invalid_message' }); return; }
    try {
      if (message.type === 'getNetworkCompatibility') {
        this.send(socket, 'networkCompatibility', message.requestId, { versions: [2] });
        return;
      }
      if (message.type === 'getServerChallenge') {
        const value = randomBytes(32).toString('hex');
        this.challenges.set(socket, { value, expiresAt: Date.now() + 30_000 });
        this.send(socket, 'serverChallenge', message.requestId, { challenge: value });
        return;
      }
      if (message.type === 'resolveHost') {
        const host = this.observedHosts.get(socket);
        if (!host) throw new Error('host_detection_unavailable');
        this.send(socket, 'hostResolved', message.requestId, { host });
        return;
      }
      if (message.type === 'initNetwork') { await this.initNetwork(socket, message); return; }
      const session = [...this.sessions.values()].find(candidate => candidate.socket === socket);
      if (!session || session.networkCode !== message.networkCode) throw new Error('network_not_initialized');
      switch (message.type) {
        case 'registerGate': await this.withRegistrySession(session, () => this.registerGate(session, message)); break;
        case 'setEntryGate': await this.withRegistrySession(session, () => this.setEntryGate(session, message)); break;
        case 'getEntryGates': await this.withRegistrySession(session, () => this.getEntryGates(session, message)); break;
        case 'updateServerPassword': await this.updateServerPassword(session, message); break;
        case 'getTransferEndpoint': await this.getTransferEndpoint(session, message); break;
        case 'setGateLocalAddress': await this.withRegistrySession(session, () => this.setGateLocalAddress(session, message)); break;
        case 'setGateAlias': await this.withRegistrySession(session, () => this.setGateAlias(session, message)); break;
        case 'setGateMetadata': await this.withRegistrySession(session, () => this.setGateMetadata(session, message)); break;
        case 'unregisterGate': await this.withRegistrySession(session, () => this.unregisterGate(session, message)); break;
        case 'getAddressList': await this.addressList(session, message); break;
        case 'syncAddressBook': await this.withPlayerWrite(session, message, () => this.withRegistrySession(session, () => this.syncAddressBook(session, message))); break;
        case 'dialGate': await this.dialGate(session, message); break;
        case 'gateFree': case 'gateBlocked': await this.dialReply(session, message); break;
        case 'updatePlayer': await this.withPlayerWrite(session, message, () => this.withRegistrySession(session, () => this.updatePlayer(session, message))); break;
        case 'erasureProbe': await this.erasePlayer(session, message, true); break;
        case 'erasePlayer': await this.withPlayerWrite(session, message, () => this.withRegistrySession(session, () => this.erasePlayer(session, message, false))); break;
        case 'playerTrust': await this.playerTrust(session, message); break;
        case 'transferStart': await this.withPlayerWrite(session, message, () => this.transferStart(session, message)); break;
        case 'transferAccepted': await this.transferAccepted(session, message); break;
        case 'transferReleased': await this.transferReleased(session, message); break;
        case 'transferClaim': await this.transferClaim(session, message); break;
        case 'transferDone': await this.transferDone(session, message); break;
        case 'transferAbort': case 'transferInterrupted': await this.transferAbort(session, message); break;
        case 'transferStatus': await this.transferStatus(session, message); break;
        default: throw new Error('unknown_event');
      }
    } catch (error) {
      const code = error instanceof Error && /^[a-z][a-z0-9_]*$/.test(error.message) ? error.message : 'internal_error';
      this.send(socket, 'error', message.requestId, { code });
    }
  }

  private async withMembershipLocks<T>(ids: string[], action: () => Promise<T>): Promise<T> {
    const ordered = [...new Set(ids)].sort();
    const previous = ordered.map(id => this.membershipWrites.get(id) ?? Promise.resolve());
    let release!: () => void;
    const barrier = new Promise<void>(resolve => { release = resolve; });
    for (const id of ordered) this.membershipWrites.set(id, barrier);
    try {
      await Promise.all(previous.map(pending => pending.catch(() => {})));
      return await action();
    } finally {
      release();
      for (const id of ordered) if (this.membershipWrites.get(id) === barrier) this.membershipWrites.delete(id);
    }
  }

  private async withRegistrySession<T>(session: Session, action: () => Promise<T>): Promise<T> {
    return this.withMembershipLocks(['\0registry'], () => {
      if (this.sessions.get(session.serverId) !== session || session.socket.readyState !== WebSocket.OPEN)
        throw new Error('network_not_initialized');
      return action();
    });
  }

  private async withPlayerWrite(session: Session, message: Message, action: () => Promise<void>): Promise<void> {
    const uid = stringValue(message.payload.uid, 128);
    const key = JSON.stringify([session.networkCode, uid]);
    const previous = this.playerWrites.get(key) ?? Promise.resolve();
    const pending = previous.catch(() => {}).then(() => {
      if (this.sessions.get(session.serverId) !== session) throw new Error('network_not_initialized');
      return action();
    });
    this.playerWrites.set(key, pending);
    try {
      await pending;
    } finally {
      if (this.playerWrites.get(key) === pending) this.playerWrites.delete(key);
    }
  }

  private async erasePlayer(session: Session, msg: Message, probe: boolean): Promise<void> {
    const uid = stringValue(msg.payload.uid, 128);
    const issuedAt = msg.payload.issuedAt;
    const signature = msg.payload.signature;
    const key = this.erasureKeys.get(session.serverId);
    if (!key || typeof issuedAt !== 'number' || !Number.isSafeInteger(issuedAt)
        || Math.abs(Date.now() - issuedAt) > 30_000
        || typeof signature !== 'string' || !/^[a-f0-9]{64}$/.test(signature)
        || !/^[a-f0-9-]{36}$/.test(msg.requestId)) throw new Error('erasure_unauthorized');
    const signed = [probe ? 'stargate-erasure-probe' : 'stargate-player-erasure',
      session.serverId, session.networkCode, msg.requestId, uid, issuedAt].join('\n');
    const expected = createHmac('sha256', key).update(signed).digest();
    if (!timingSafeEqual(expected, Buffer.from(signature, 'hex'))) throw new Error('erasure_unauthorized');
    if (probe) {
      this.send(session.socket, 'erasureAvailable', msg.requestId, {});
      return;
    }

    const player = { networkCode: session.networkCode, uid };
    const ownTransfers = { ...player, $or: [{ sourceServerId: session.serverId }, { targetServerId: session.serverId }] };
    const settled = { $or: [{ state: 'DONE' as const }, { state: 'ABORTED' as const, sourceServerId: session.serverId }] };
    const activeStates: TransferState[] = ['PENDING', 'ACCEPTED', 'RELEASED', 'CLAIMED'];
    if (await this.transfers.findOne({ ...ownTransfers, state: { $in: activeStates } })) {
      this.send(session.socket, 'playerErasurePending', msg.requestId, {});
      return;
    }
    const ownObservation = { ...player, serverId: session.serverId };
    const existing = await this.players.findOne(ownObservation);
    if (existing && !await this.players.findOne({ ...player, serverId: { $ne: session.serverId } })) {
      await this.addressBooks.deleteMany(player);
    }
    await this.transfers.deleteMany({ $and: [ownTransfers, settled] });
    await this.players.deleteOne(ownObservation);
    this.send(session.socket, 'playerErased', msg.requestId, {});
  }

  setObservedHost(socket: WebSocket, host: string | null): void {
    if (host) this.observedHosts.set(socket, host);
  }

  private async initNetwork(socket: WebSocket, msg: Message): Promise<void> {
    const serverId = stringValue(msg.payload.serverId, 128);
    await this.withMembershipLocks(['\0registry', serverId], () => this.initNetworkLocked(socket, msg));
  }

  private async initNetworkLocked(socket: WebSocket, msg: Message): Promise<void> {
    const p = msg.payload;
    const serverId = stringValue(p.serverId, 128);
    const expectedKey = this.serverKeys.get(serverId);
    const proof = p.serverProof;
    const challenge = this.challenges.get(socket);
    this.challenges.delete(socket);
    let authenticated = false;
    if (expectedKey && challenge && challenge.expiresAt > Date.now() && typeof proof === 'string'
        && /^[a-f0-9]{64}$/.test(proof)) {
      const expected = createHmac('sha256', Buffer.from(expectedKey, 'hex'))
        .update(['stargate-server-init', serverId, challenge.value].join('\n')).digest();
      authenticated = timingSafeEqual(expected, Buffer.from(proof, 'hex'));
    }
    if ((expectedKey && !authenticated) || (!expectedKey && proof !== undefined)) throw new Error('server_unauthorized');
    const name = stringValue(p.name, 128);
    const host = stringValue(p.host, 255);
    const port = p.port;
    if (!Number.isInteger(port) || (port as number) < 1 || (port as number) > 65535) throw new Error('invalid_port');
    if (!p.world || typeof p.world !== 'object' || Array.isArray(p.world)) throw new Error('invalid_world');
    if (!Array.isArray(p.plugins) || p.plugins.length > 256) throw new Error('invalid_plugins');
    const world = p.world as WorldProfile;
    for (const key of WORLD_KEYS) stringValue(world[key], 256);
    const plugins = p.plugins.map(value => stringValue(value, 256));
    if (p.forbiddenActions !== undefined && (typeof p.forbiddenActions !== 'object'
        || p.forbiddenActions === null || Array.isArray(p.forbiddenActions))) {
      throw new Error('invalid_forbidden_actions');
    }
    const forbiddenActions = (p.forbiddenActions || {}) as Record<string, boolean>;
    if (p.travelEnabled !== undefined && typeof p.travelEnabled !== 'boolean') throw new Error('invalid_travel_enabled');
    // Legacy plugin clients did not send this field and retain their existing routing.
    const travelEnabled = p.travelEnabled !== false;
    if (p.passwordProtected !== undefined && typeof p.passwordProtected !== 'boolean') throw new Error('invalid_password_protected');
    const legacyCode = canonicalCode(world, plugins, forbiddenActions);
    if (p.automaticNetworkVersion !== undefined && p.automaticNetworkVersion !== 2)
      throw new Error('unsupported_network_version');
    const custodyCode = p.custodyNetworkCode === undefined ? undefined : stringValue(p.custodyNetworkCode, 128);
    const override = typeof p.override === 'string' && p.override.trim() ? stringValue(p.override, 128) : '';
    if (override && !/^[a-zA-Z0-9_-]+$/.test(override)) throw new Error('invalid_override');
    const computedCode = p.automaticNetworkVersion === 2 && !custodyCode && !override
      ? canonicalCodeV2(p.compatibilityProfile) : legacyCode;
    let networkCode = override || computedCode;
    const active = this.sessions.get(serverId);
    let previousClosed = false;
    const closePreviousSession = () => {
      if (!previousClosed && active && active.socket !== socket && active.socket.readyState === WebSocket.OPEN) {
        previousClosed = true;
        this.dialing.disconnect(active);
        active.socket.close(4001, 'replaced by server reconnect');
      }
    };
    let prior = await this.servers.findOne({ serverId });
    if (custodyCode && (!prior || prior.networkCode !== custodyCode || prior.migration))
      throw new Error('custody_network_mismatch');
    if (custodyCode) networkCode = custodyCode;
    if (prior?.migration) {
      await this.migrateMembership(serverId, prior.migration.from, prior.migration.to);
      prior = await this.servers.findOne({ serverId });
    }
    if (prior?.networkCode.startsWith('v2:') && networkCode !== prior.networkCode && p.compatibilityProtocol !== 2)
      throw new Error('compatibility_protocol_required');
    const passwordProtected = (p.passwordProtected ?? prior?.passwordProtected) === true;
    if (prior && prior.networkCode !== networkCode) {
      const activeTransfer = await this.transfers.findOne({
        $or: [{ sourceServerId: serverId }, { targetServerId: serverId }],
        state: { $in: ['PENDING', 'ACCEPTED', 'RELEASED', 'CLAIMED'] }
      });
      if (activeTransfer) throw new Error('network_custody_pending');
      await this.migrateMembership(serverId, prior.networkCode, networkCode, true);
      closePreviousSession();
      if (active?.socket === socket) {
        this.dialing.disconnect(active);
        this.sessions.delete(serverId);
      }
      await this.servers.updateOne({ serverId, networkCode: prior.networkCode },
        { $set: { migration: { from: prior.networkCode, to: networkCode } } });
      await this.migrateMembership(serverId, prior.networkCode, networkCode);
    }
    closePreviousSession();
    await this.servers.updateOne({ serverId }, { $set: { serverId, name, host, port: port as number,
      networkCode, computedCode, world, plugins, forbiddenActions, travelEnabled, passwordProtected, online: true, updatedAt: new Date() } }, { upsert: true });
    const session: Session = { socket, serverId, networkCode, host, port: port as number, travelEnabled,
      dialSequenceVersion: p.dialSequenceVersion === 1 ? 1 : 0, authenticated, passwordSynced: false, passwordRevision: 0,
      credentialClient: p.serverCredentials === true, endpointClient: p.transferEndpoint === true,
      gateMetadata: p.gateMetadata === true };
    if (socket.readyState !== WebSocket.OPEN) return;
    this.sessions.set(serverId, session);
    this.send(socket, 'networkReady', msg.requestId, { networkCode, computedCode, dialSequenceVersion: 1,
      ...(this.erasureKeys.has(serverId) ? { playerErasure: true } : {}),
      ...(authenticated && this.credentialKey ? { serverCredentials: true } : {}), entryGates: true, gateMetadata: true,
      transferEndpoint: true, changed: !!prior && prior.networkCode !== networkCode });
    if (prior && prior.networkCode !== networkCode) {
      this.broadcastEntryChange(prior.networkCode);
      this.broadcastEntryChange(networkCode);
    } else if (travelEnabled || prior?.travelEnabled) {
      this.broadcastMapChange(networkCode, !!prior && prior.travelEnabled !== travelEnabled);
    }
    await this.replayTransfers(session);
  }

  private async migrateMembership(serverId: string, from: string, to: string, validateOnly = false): Promise<void> {
    const owned = await this.gates.find({ serverId }).toArray();
    if (owned.some(gate => gate.networkCode !== from && gate.networkCode !== to))
      throw new Error('network_migration_inconsistent');
    const gateIds = owned.map(gate => gate.gateId);
    for (const gate of owned) {
      if (gate.address && await this.gates.findOne({ networkCode: to, address: gate.address, gateId: { $ne: gate.gateId } }))
        throw new Error('network_address_collision');
      if (gate.localAddress && await this.gates.findOne({ networkCode: to, localAddress: gate.localAddress, gateId: { $ne: gate.gateId } }))
        throw new Error('local_address_collision');
    }
    if (validateOnly) return;
    if (gateIds.length) {
      const learned = await this.addressBooks.find({ networkCode: from, gateId: { $in: gateIds } }).toArray();
      for (const row of learned) await this.addressBooks.updateOne({ networkCode: to, uid: row.uid, gateId: row.gateId },
        { $setOnInsert: { networkCode: to, uid: row.uid, gateId: row.gateId, learnedAt: row.learnedAt } }, { upsert: true });
    }
    await this.gates.updateMany({ serverId, networkCode: from }, { $set: { networkCode: to } });
    await this.players.updateMany({ serverId, networkCode: from }, { $set: { networkCode: to } });
    if (gateIds.length) await this.addressBooks.deleteMany({ networkCode: from, gateId: { $in: gateIds } });
    await this.servers.updateOne({ serverId, 'migration.from': from, 'migration.to': to },
      { $set: { networkCode: to }, $unset: { migration: '' } });
  }

  private broadcastEntryChange(networkCode: string): void {
    for (const peer of this.sessions.values()) if (peer.networkCode === networkCode)
      this.send(peer.socket, 'entryGatesChanged', randomUUID(), {});
  }

  private broadcastMapChange(networkCode: string, metadataChanged = false): void {
    for (const peer of this.sessions.values()) {
      if (peer.networkCode === networkCode && peer.gateMetadata && peer.travelEnabled) {
        this.send(peer.socket, 'entryGatesChanged', randomUUID(), metadataChanged ? { metadataChanged: true } : {});
      }
    }
  }

  private async setEntryGate(session: Session, msg: Message): Promise<void> {
    const { serverId, networkCode } = session;
    const previous = this.entryWrites.get(serverId) ?? Promise.resolve();
    const pending = previous.catch(() => {}).then(async () => {
      const gateId = msg.payload.gateId;
      if (gateId !== null && (typeof gateId !== 'string' || !await this.gates.findOne({
        gateId, serverId, networkCode }))) throw new Error('gate_not_owned_or_missing');
      if (this.sessions.get(serverId) !== session) throw new Error('network_not_initialized');
      await this.servers.updateOne({ serverId, networkCode }, gateId === null
        ? { $unset: { entryGateId: '' } } : { $set: { entryGateId: gateId as string } });
      this.send(session.socket, 'entryGateSet', msg.requestId, { gateId });
      this.broadcastEntryChange(networkCode);
    });
    this.entryWrites.set(serverId, pending);
    try { await pending; }
    finally { if (this.entryWrites.get(serverId) === pending) this.entryWrites.delete(serverId); }
  }

  private async getEntryGates(session: Session, msg: Message): Promise<void> {
    const extended = session.gateMetadata && session.travelEnabled;
    const servers = await this.servers.find({ networkCode: session.networkCode,
      ...(extended ? {} : { entryGateId: { $exists: true } }) })
      .project<MapWorld>({ _id: 0, serverId: 1, entryGateId: 1, name: 1, travelEnabled: 1 }).toArray();
    const owners = new Map(servers.map(server => [server.serverId, server]));
    const gates = await this.gates.find({ networkCode: session.networkCode,
      gateId: { $in: servers.flatMap(server => server.entryGateId ? [server.entryGateId] : []) } }).toArray();
    const owned = gates.filter(gate => owners.get(gate.serverId)?.entryGateId === gate.gateId);
    const gateOwners = new Set(extended
      ? await this.gates.distinct('serverId', { networkCode: session.networkCode })
      : []);
    const worlds = servers.filter(server => server.travelEnabled).map(({ serverId, name }) => {
      const peer = this.sessions.get(serverId);
      return { serverId, name, online: !!peer && peer.travelEnabled && peer.networkCode === session.networkCode
        && peer.socket.readyState === WebSocket.OPEN };
    }).filter(world => world.online || gateOwners.has(world.serverId));
    this.send(session.socket, 'entryGates', msg.requestId, {
      ...(extended ? { worlds } : {}),
      gates: owned.map(gate => ({ gateId: gate.gateId, address: gate.address ?? gate.gateId,
        localAddress: gate.localAddress ?? null, alias: gate.alias ?? '',
        ...(extended ? this.mapFields(gate, owners.get(gate.serverId)) : {}) }))
    });
  }

  private mapFields(gate: GateRecord, owner: MapWorld | undefined) {
    if (!owner?.travelEnabled) return {};
    const { sectorX, sectorZ, region, biome, serverId } = gate;
    return { serverId, entry: owner.entryGateId === gate.gateId, sectorX, sectorZ, region, biome };
  }

  private async updateServerPassword(session: Session, msg: Message): Promise<void> {
    if (!session.authenticated || !this.credentialKey) throw new Error('credentials_unavailable');
    const revision = ++session.passwordRevision;
    session.passwordSynced = false;
    const password = msg.payload.password;
    if (typeof password !== 'string' || Buffer.byteLength(password, 'utf8') > 1024) throw new Error('invalid_password');
    const protection = msg.payload.passwordProtected;
    if (protection !== undefined && typeof protection !== 'boolean') throw new Error('invalid_password_protected');
    const serverId = session.serverId;
    const flags = typeof protection === 'boolean' ? { passwordProtected: protection } : {};
    let update: { $set: Partial<ServerRecord>; $unset?: { encryptedPassword: '' } };
    if (password === '') update = { $set: flags, $unset: { encryptedPassword: '' } };
    else {
      const iv = randomBytes(12);
      const cipher = createCipheriv('aes-256-gcm', this.credentialKey, iv);
      cipher.setAAD(Buffer.from(serverId));
      const ciphertext = Buffer.concat([cipher.update(password, 'utf8'), cipher.final()]);
      update = { $set: { ...flags, encryptedPassword: {
        iv: iv.toString('base64'), tag: cipher.getAuthTag().toString('base64'), ciphertext: ciphertext.toString('base64') } } };
    }
    const previous = this.credentialWrites.get(serverId) ?? Promise.resolve();
    const pending = previous.catch(() => {}).then(async () => {
      if (this.sessions.get(serverId) !== session) throw new Error('network_not_initialized');
      await this.servers.updateOne({ serverId }, update);
    });
    this.credentialWrites.set(serverId, pending);
    try {
      await pending;
      if (this.sessions.get(serverId) !== session) throw new Error('network_not_initialized');
      if (this.credentialWrites.get(serverId) === pending && session.passwordRevision === revision) {
        session.passwordSynced = true;
        this.send(session.socket, 'serverPasswordUpdated', msg.requestId, {});
      }
    } finally {
      if (this.credentialWrites.get(serverId) === pending) this.credentialWrites.delete(serverId);
    }
    if (session.passwordSynced) await this.replayPending(session);
  }

  private protectedDestination(server: ServerRecord): boolean {
    return !!(server.passwordProtected || server.encryptedPassword);
  }

  private checkDestination(source: Session, target: Session, server: ServerRecord): void {
    if (this.sessions.get(source.serverId) !== source || this.sessions.get(target.serverId) !== target
        || target.networkCode !== source.networkCode || !target.travelEnabled) throw new Error('gate_offline');
    if ((target.authenticated && target.credentialClient && this.credentialKey && !target.passwordSynced)
        || (this.protectedDestination(server) && (!source.authenticated || !source.endpointClient
        || !target.authenticated || !target.passwordSynced || !this.credentialKey || !server.encryptedPassword)))
      throw new Error('credentials_unavailable');
  }

  private async getTransferEndpoint(session: Session, msg: Message): Promise<void> {
    if (!session.endpointClient) throw new Error('credentials_unavailable');
    const transfer = await this.transfers.findOne({ transferId: this.transferId(msg), sourceServerId: session.serverId,
      networkCode: session.networkCode, state: { $in: ['ACCEPTED', 'RELEASED'] }, expiresAt: { $gt: new Date() } });
    if (!transfer) throw new Error('transfer_not_found');
    const target = this.sessions.get(transfer.targetServerId);
    const revision = target?.passwordRevision;
    const server = await this.servers.findOne({ serverId: transfer.targetServerId, networkCode: session.networkCode });
    if (!server || !target) throw new Error('gate_offline');
    if (target.passwordRevision !== revision) throw new Error('credentials_unavailable');
    this.checkDestination(session, target, server);
    let password: string | undefined;
    if (server.encryptedPassword) {
      if (transfer.state !== 'ACCEPTED' || !this.credentialKey) throw new Error('credentials_unavailable');
      try {
        const encrypted = server.encryptedPassword;
        const decipher = createDecipheriv('aes-256-gcm', this.credentialKey, Buffer.from(encrypted.iv, 'base64'));
        decipher.setAAD(Buffer.from(server.serverId));
        decipher.setAuthTag(Buffer.from(encrypted.tag, 'base64'));
        password = Buffer.concat([decipher.update(Buffer.from(encrypted.ciphertext, 'base64')), decipher.final()]).toString('utf8');
      } catch { throw new Error('credentials_unavailable'); }
    }
    if (this.sessions.get(session.serverId) !== session || this.sessions.get(target.serverId) !== target)
      throw new Error('network_not_initialized');
    this.send(session.socket, 'transferEndpoint', msg.requestId, { transferId: transfer.transferId,
      state: transfer.state, host: server.host, port: server.port, ...(password !== undefined ? { password } : {}) });
  }

  private async registerGate(session: Session, msg: Message): Promise<void> {
    const requested = msg.payload.gateId;
    const metadata = gateMetadata(msg.payload);
    if (requested !== undefined && (typeof requested !== 'string' || !/^LOCAL[0-9A-F]{11}$/.test(requested))) {
      throw new Error('invalid_gate_address');
    }
    if (typeof requested === 'string') {
      const existing = await this.gates.findOne({ gateId: requested });
      if (existing) {
        if (existing.serverId !== session.serverId || existing.networkCode !== session.networkCode) throw new Error('gate_not_owned_or_missing');
        if (!existing.localAddress) await this.gates.updateOne({ gateId: requested, serverId: session.serverId },
          { $set: { localAddress: requested } });
        let address = existing.address;
        if (!address) {
          for (let attempt = 0; attempt < 5 && !address; attempt++) {
            const candidate = randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase();
            if (await this.gates.findOne({ networkCode: session.networkCode,
              $or: [{ gateId: candidate }, { address: candidate }] })) continue;
            try {
              await this.gates.updateOne({ gateId: requested, serverId: session.serverId, address: { $exists: false } },
                { $set: { address: candidate } });
              address = (await this.gates.findOne({ gateId: requested }))?.address;
            } catch (error) {
              if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
            }
          }
          if (!address) throw new Error('gate_address_exhausted');
        }
        await this.updateGateMetadata(session, existing, metadata);
        this.send(session.socket, 'gateRegistered', msg.requestId, { gateId: requested, address });
        return;
      }
    }
    for (let attempt = 0; attempt < 5; attempt++) {
      const gateId = typeof requested === 'string' ? requested : randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase();
      const address = typeof requested === 'string' ? randomUUID().replace(/-/g, '').slice(0, 16).toUpperCase() : gateId;
      if (await this.gates.findOne({ networkCode: session.networkCode,
        $or: [{ gateId: address }, { address }] })) continue;
      try {
        await this.gates.insertOne({ ...metadata, gateId, address, localAddress: typeof requested === 'string' ? requested : undefined,
          serverId: session.serverId, networkCode: session.networkCode, createdAt: new Date() });
        this.send(session.socket, 'gateRegistered', msg.requestId, { gateId, address });
        return;
      } catch (error) {
        if (!(error instanceof MongoServerError) || error.code !== 11000) throw error;
      }
    }
    throw new Error('gate_address_exhausted');
  }

  private async setGateMetadata(session: Session, msg: Message): Promise<void> {
    const gateId = stringValue(msg.payload.gateId, 80);
    const gate = await this.gates.findOne({ gateId, serverId: session.serverId, networkCode: session.networkCode });
    if (!gate) throw new Error('gate_not_owned_or_missing');
    await this.updateGateMetadata(session, gate, gateMetadata(msg.payload));
    this.send(session.socket, 'gateMetadataSet', msg.requestId, { gateId });
  }

  private async updateGateMetadata(session: Session, gate: GateRecord, metadata: GateMetadata): Promise<void> {
    const fields = Object.keys(metadata) as (keyof GateMetadata)[];
    if (!fields.some(key => metadata[key] !== gate[key])) return;
    const result = await this.gates.updateOne({ gateId: gate.gateId, serverId: session.serverId,
      networkCode: session.networkCode }, { $set: metadata });
    if (!result.matchedCount) throw new Error('gate_not_owned_or_missing');
    if (session.travelEnabled) this.broadcastMapChange(session.networkCode, true);
  }

  private async setGateLocalAddress(session: Session, msg: Message): Promise<void> {
    const gateId = stringValue(msg.payload.gateId, 80);
    const localAddress = stringValue(msg.payload.localAddress, 16);
    if (!/^LOCAL[0-9A-F]{11}$/.test(localAddress)) throw new Error('invalid_gate_address');
    const gate = await this.gates.findOne({ gateId, serverId: session.serverId, networkCode: session.networkCode });
    if (!gate) throw new Error('gate_not_owned_or_missing');
    const collision = await this.gates.findOne({ networkCode: session.networkCode,
      $or: [{ gateId: localAddress }, { localAddress }] });
    if (collision && collision.gateId !== gateId) throw new Error('gate_address_conflict');
    await this.gates.updateOne({ gateId, serverId: session.serverId, networkCode: session.networkCode },
      { $set: { localAddress } });
    this.send(session.socket, 'gateLocalAddressSet', msg.requestId, { gateId, localAddress });
    this.broadcastEntryChange(session.networkCode);
  }

  private async unregisterGate(session: Session, msg: Message): Promise<void> {
    const gateId = stringValue(msg.payload.gateId, 80);
    if (!await this.gates.findOne({ gateId, serverId: session.serverId, networkCode: session.networkCode })) {
      throw new Error('gate_not_owned_or_missing');
    }
    if (this.dialing.busy(gateId)) throw new Error('gate_busy');
    const result = await this.gates.deleteOne({ gateId, serverId: session.serverId, networkCode: session.networkCode });
    if (!result.deletedCount) throw new Error('gate_not_owned_or_missing');
    await this.addressBooks.deleteMany({ networkCode: session.networkCode, gateId });
    const entry = await this.servers.updateOne({ serverId: session.serverId, entryGateId: gateId }, { $unset: { entryGateId: '' } });
    if (entry.modifiedCount) this.broadcastEntryChange(session.networkCode);
    this.send(session.socket, 'gateUnregistered', msg.requestId, { gateId });
    for (const peer of this.sessions.values()) if (peer.networkCode === session.networkCode)
      this.send(peer.socket, 'addressRemoved', randomUUID(), { gateId });
  }

  private async setGateAlias(session: Session, msg: Message): Promise<void> {
    const gateId = stringValue(msg.payload.gateId, 16);
    if (!/^[A-Z0-9]{16}$/.test(gateId)) throw new Error('invalid_gate_address');
    const alias = msg.payload.alias;
    if (typeof alias !== 'string' || (alias !== '' && !/^[\p{L}\p{N} _.'-]{1,40}$/u.test(alias))) {
      throw new Error('invalid_gate_alias');
    }
    const result = await this.gates.updateOne({ gateId, serverId: session.serverId, networkCode: session.networkCode },
      alias === '' ? { $unset: { alias: '' } } : { $set: { alias } });
    if (!result.matchedCount) throw new Error('gate_not_owned_or_missing');
    this.send(session.socket, 'gateAliasSet', msg.requestId, { gateId, alias });
    this.broadcastEntryChange(session.networkCode);
  }

  private async syncAddressBook(session: Session, msg: Message): Promise<void> {
    const uid = stringValue(msg.payload.uid, 128);
    if (!/^[A-Za-z0-9_-]+$/.test(uid)) throw new Error('invalid_uid');
    const pending = msg.payload.pending;
    if (!Array.isArray(pending) || pending.length > 256) throw new Error('invalid_pending_addresses');
    for (const raw of new Set(pending)) {
      const gateId = stringValue(raw, 16);
      if (!/^[A-Z0-9]{16}$/.test(gateId)) throw new Error('invalid_gate_address');
      if (!await this.gates.findOne({ networkCode: session.networkCode, gateId })) continue;
      await this.addressBooks.updateOne({ networkCode: session.networkCode, uid, gateId },
        { $setOnInsert: { networkCode: session.networkCode, uid, gateId, learnedAt: new Date() } }, { upsert: true });
    }
    const rows = await this.addressBooks.find({ networkCode: session.networkCode, uid })
      .project({ _id: 0, gateId: 1 }).sort({ gateId: 1 }).toArray();
    const existing = new Set((await this.gates.find({ networkCode: session.networkCode,
      gateId: { $in: rows.map(row => row.gateId) } }).project({ _id: 0, gateId: 1 }).toArray()).map(row => row.gateId));
    const stale = rows.filter(row => !existing.has(row.gateId)).map(row => row.gateId);
    if (stale.length) await this.addressBooks.deleteMany({ networkCode: session.networkCode, uid, gateId: { $in: stale } });
    const extended = session.gateMetadata && session.travelEnabled;
    const details = await this.gates.find({ networkCode: session.networkCode,
      gateId: { $in: rows.map(row => row.gateId).filter(id => existing.has(id)) } })
      .project<GateRecord>({ _id: 0, gateId: 1, address: 1, localAddress: 1, alias: 1,
        ...(extended ? { serverId: 1, sectorX: 1, sectorZ: 1, region: 1, biome: 1 } : {}) }).toArray();
    const owners = new Map<string, MapWorld>();
    if (extended && details.length) {
      const servers = await this.servers.find({ networkCode: session.networkCode, travelEnabled: true,
        serverId: { $in: [...new Set(details.map(gate => gate.serverId))] } })
        .project<MapWorld>({ _id: 0, serverId: 1, travelEnabled: 1, entryGateId: 1 }).toArray();
      for (const server of servers) owners.set(server.serverId, server);
    }
    this.send(session.socket, 'addressBook', msg.requestId, { uid,
      gates: rows.map(row => row.gateId).filter(id => existing.has(id)),
      details: details.map(gate => ({ gateId: gate.gateId, address: gate.address ?? gate.gateId,
        localAddress: gate.localAddress ?? (gate.gateId.startsWith('LOCAL') ? gate.gateId : null),
        alias: gate.alias ?? '', ...this.mapFields(gate, owners.get(gate.serverId)) })) });
  }

  private async addressList(session: Session, msg: Message): Promise<void> {
    if (!session.travelEnabled) throw new Error('network_disabled');
    const online = [...this.sessions.values()].filter(value => value.travelEnabled && value.networkCode === session.networkCode).map(value => value.serverId);
    const rows = await this.gates.find({ networkCode: session.networkCode, serverId: { $in: online } }).project({ _id: 0, gateId: 1, serverId: 1 }).limit(256).toArray();
    this.send(session.socket, 'addressList', msg.requestId, { gates: rows });
  }

  private async dialGate(session: Session, msg: Message): Promise<void> {
    if (!session.travelEnabled) throw new Error('network_disabled');
    const address = stringValue(msg.payload.gateId, 80);
    const originGateId = stringValue(msg.payload.originGateId, 80);
    const originGate = await this.gates.findOne({ gateId: originGateId, serverId: session.serverId, networkCode: session.networkCode });
    if (!originGate) throw new Error('origin_gate_not_owned');
    if (this.sessions.get(session.serverId) !== session) throw new Error('network_not_initialized');
    if (session.dialSequenceVersion !== 1) throw new Error('dial_sequence_required');
    const target = await this.gates.findOne({ networkCode: session.networkCode,
      $or: [{ gateId: address }, { address }] });
    this.dialing.start(session, originGateId, target?.gateId ?? address, msg.requestId);
  }

  private async dialReply(session: Session, msg: Message): Promise<void> {
    const dialId = stringValue(msg.payload.dialId, 80);
    const gateId = stringValue(msg.payload.gateId, 80);
    if (!this.dialing.reply(session, dialId, gateId, msg.type === 'gateFree')) throw new Error('unknown_dial');
  }

  private async updatePlayer(session: Session, msg: Message): Promise<void> {
    const p = msg.payload;
    const uid = stringValue(p.uid, 128);
    const name = stringValue(p.name, 128);
    if (!Number.isInteger(p.playTimeSeconds) || (p.playTimeSeconds as number) < 0) throw new Error('invalid_play_time');
    const permissionGroup = p.permissionGroup == null ? null : stringValue(p.permissionGroup, 128);
    await this.players.updateOne({ uid, serverId: session.serverId }, { $set: {
      uid, serverId: session.serverId, networkCode: session.networkCode, name,
      playTimeSeconds: p.playTimeSeconds as number, permissionGroup, updatedAt: new Date()
    } }, { upsert: true });
    this.send(session.socket, 'playerUpdated', msg.requestId, { uid });
  }

  private async playerTrust(session: Session, msg: Message): Promise<void> {
    const uid = stringValue(msg.payload.uid, 128);
    const observations = await this.players.find({ networkCode: session.networkCode, uid })
      .project({ _id: 0, serverId: 1, name: 1, playTimeSeconds: 1, permissionGroup: 1, updatedAt: 1 })
      .limit(256).toArray();
    this.send(session.socket, 'playerTrust', msg.requestId, { uid, observations });
  }

  private transferId(msg: Message): string {
    const id = stringValue(msg.payload.transferId, 80);
    if (!/^[a-f0-9-]{36}$/i.test(id)) throw new Error('invalid_transfer_id');
    return id;
  }

  private async transferStart(session: Session, msg: Message): Promise<void> {
    const targetGateId = stringValue(msg.payload.targetGateId, 80);
    const window = this.windows.get(`${session.serverId}:${targetGateId}`);
    const ids = window ? ['\0registry', session.serverId, window.targetServerId] : ['\0registry', session.serverId];
    await this.withMembershipLocks(ids, () => {
      if (this.windows.get(`${session.serverId}:${targetGateId}`) !== window) throw new Error('gate_not_open');
      return this.transferStartLocked(session, msg);
    });
  }

  private async transferStartLocked(session: Session, msg: Message): Promise<void> {
    if (this.sessions.get(session.serverId) !== session) throw new Error('network_not_initialized');
    const transferId = this.transferId(msg);
    const uid = stringValue(msg.payload.uid, 128);
    const sourceGateId = stringValue(msg.payload.sourceGateId, 80);
    const targetGateId = stringValue(msg.payload.targetGateId, 80);
    const existing = await this.transfers.findOne({ transferId });
    if (existing) {
      if (existing.sourceServerId !== session.serverId || existing.uid !== uid || existing.networkCode !== session.networkCode
          || existing.sourceGateId !== sourceGateId || existing.targetGateId !== targetGateId) throw new Error('transfer_id_conflict');
      this.send(session.socket, 'transferStatus', msg.requestId, this.statusPayload(existing));
      return;
    }
    const window = this.windows.get(`${session.serverId}:${targetGateId}`);
    if (!window || window.expiresAt <= Date.now() || window.sourceGateId !== sourceGateId) throw new Error('gate_not_open');
    const target = this.sessions.get(window.targetServerId);
    if (!target || target.networkCode !== session.networkCode) throw new Error('gate_offline');
    if (!await this.gates.findOne({ gateId: sourceGateId, serverId: session.serverId, networkCode: session.networkCode })
        || !await this.gates.findOne({ gateId: targetGateId, serverId: target.serverId, networkCode: session.networkCode })) {
      throw new Error('gate_unavailable');
    }
    const destination = await this.servers.findOne({ serverId: target.serverId, networkCode: session.networkCode });
    if (!destination) throw new Error('gate_offline');
    this.checkDestination(session, target, destination);
    const data = msg.payload.data;
    if (!data || typeof data !== 'object' || Array.isArray(data)) throw new Error('invalid_transfer_data');
    const payload = data as Record<string, unknown>;
    for (const key of ['inventory', 'clothes']) {
      const value = payload[key];
      if (typeof value !== 'string' || value.length > 650_000 || !/^[A-Za-z0-9+/]*={0,2}$/.test(value)) {
        throw new Error('invalid_transfer_data');
      }
    }
    for (const key of ['health', 'hunger', 'thirst', 'stamina']) {
      if (!Number.isInteger(payload[key]) || (payload[key] as number) < 0 || (payload[key] as number) > 100_000) {
        throw new Error('invalid_transfer_data');
      }
    }
    const now = new Date();
    const transfer: TransferRecord = { transferId, uid, networkCode: session.networkCode,
      sourceServerId: session.serverId, targetServerId: target.serverId, sourceGateId, targetGateId,
      state: 'PENDING', payload, createdAt: now, updatedAt: now,
      expiresAt: new Date(now.getTime() + TRANSFER_WINDOW_MS) };
    try { await this.transfers.insertOne(transfer); }
    catch (error) {
      if (error instanceof Error && /E11000/.test(error.message)) {
        const duplicate = await this.transfers.findOne({ transferId, uid, sourceServerId: session.serverId,
          networkCode: session.networkCode, sourceGateId, targetGateId });
        if (duplicate) { this.send(session.socket, 'transferStatus', msg.requestId, this.statusPayload(duplicate)); return; }
        throw new Error('player_transfer_active');
      }
      throw error;
    }
    // A trip does not consume the wormhole. Its coordinator closes the window on
    // expiry/disconnect; the durable per-player active-transfer index prevents duplicates.
    this.send(session.socket, 'transferQueued', msg.requestId, this.statusPayload(transfer));
    this.deliverIncoming(transfer);
  }

  private async transferAccepted(session: Session, msg: Message): Promise<void> {
    const latest = await this.transferStates.accept(this.transferId(msg), session.serverId, session.networkCode);
    this.send(session.socket, 'transferAcceptedAck', msg.requestId, this.statusPayload(latest));
    this.notifySource(latest, 'transferAccepted');
  }

  private async transferReleased(session: Session, msg: Message): Promise<void> {
    const id = this.transferId(msg);
    const transfer = await this.transfers.findOne({ transferId: id, sourceServerId: session.serverId,
      networkCode: session.networkCode, state: 'ACCEPTED' });
    if (transfer) {
      const target = this.sessions.get(transfer.targetServerId);
      const server = await this.servers.findOne({ serverId: transfer.targetServerId, networkCode: session.networkCode });
      if (server && this.protectedDestination(server)) {
        if (!target) throw new Error('gate_offline');
        this.checkDestination(session, target, server);
      }
    }
    const latest = await this.transferStates.release(id, session.serverId, session.networkCode);
    this.notifySource(latest, 'transferReleased');
  }

  private async transferClaim(session: Session, msg: Message): Promise<void> {
    const latest = await this.transferStates.claim(this.transferId(msg), session.serverId, session.networkCode);
    this.send(session.socket, 'transferClaimed', msg.requestId, this.statusPayload(latest));
  }

  private async transferDone(session: Session, msg: Message): Promise<void> {
    const latest = await this.transferStates.complete(this.transferId(msg), session.serverId, session.networkCode);
    this.send(session.socket, 'transferDoneAck', msg.requestId, this.statusPayload(latest));
    this.notifySource(latest, 'transferDone');
  }

  private async transferAbort(session: Session, msg: Message): Promise<void> {
    const latest = await this.transferStates.abort(this.transferId(msg), session.serverId, session.networkCode,
      msg.type === 'transferInterrupted');
    this.send(session.socket, 'transferAborted', msg.requestId, this.statusPayload(latest));
    this.notifySource(latest, 'transferFailed');
    this.notifyTarget(latest, 'transferCancelled');
  }

  private async transferStatus(session: Session, msg: Message): Promise<void> {
    const transferId = this.transferId(msg);
    const transfer = await this.transfers.findOne({ transferId, networkCode: session.networkCode,
      $or: [{ sourceServerId: session.serverId }, { targetServerId: session.serverId }] });
    if (!transfer) throw new Error('transfer_not_found');
    const target = transfer.sourceServerId === session.serverId
      ? await this.servers.findOne({ serverId: transfer.targetServerId }) : null;
    this.send(session.socket, 'transferStatus', msg.requestId,
      { ...this.statusPayload(transfer), ...(target && !this.protectedDestination(target)
        ? { host: target.host, port: target.port } : {}) });
  }

  private statusPayload(transfer: TransferRecord): Record<string, unknown> {
    return { transferId: transfer.transferId, uid: transfer.uid, state: transfer.state,
      sourceGateId: transfer.sourceGateId, targetGateId: transfer.targetGateId,
      expiresAt: transfer.expiresAt.getTime() };
  }

  private deliverIncoming(transfer: TransferRecord): void {
    const target = this.sessions.get(transfer.targetServerId);
    if (target?.networkCode === transfer.networkCode) this.send(target.socket, 'incomingTransfer', transfer.transferId,
      { ...this.statusPayload(transfer), data: transfer.payload });
  }

  private notifySource(transfer: TransferRecord, type: string): void {
    const source = this.sessions.get(transfer.sourceServerId);
    if (!source || source.networkCode !== transfer.networkCode) return;
    const target = this.sessions.get(transfer.targetServerId);
    void this.servers.findOne({ serverId: transfer.targetServerId }).then(server => {
      this.send(source.socket, type, transfer.transferId,
        { ...this.statusPayload(transfer), ...(server && target && !this.protectedDestination(server)
          ? { host: server.host, port: server.port } : {}) });
    }).catch(error => console.error('transfer_notify_error', error));
  }

  private notifyTarget(transfer: TransferRecord, type: string): void {
    const target = this.sessions.get(transfer.targetServerId);
    if (target?.networkCode === transfer.networkCode) this.send(target.socket, type, transfer.transferId,
      this.statusPayload(transfer));
  }

  private async replayPending(session: Session): Promise<void> {
    const targetPending = await this.transfers.find({ targetServerId: session.serverId,
      networkCode: session.networkCode, state: 'PENDING' }).limit(256).toArray();
    if (this.sessions.get(session.serverId) !== session) return;
    for (const transfer of targetPending) if (transfer.expiresAt.getTime() > Date.now()) this.deliverIncoming(transfer);
  }

  private async replayTransfers(session: Session): Promise<void> {
    if (!(session.authenticated && session.credentialClient && this.credentialKey)) await this.replayPending(session);
    const sourceAccepted = await this.transfers.find({ sourceServerId: session.serverId,
      networkCode: session.networkCode, state: { $in: ['ACCEPTED', 'RELEASED', 'CLAIMED', 'DONE', 'ABORTED'] } })
      .sort({ updatedAt: -1 }).limit(256).toArray();
    for (const transfer of sourceAccepted) this.notifySource(transfer,
      transfer.state === 'DONE' ? 'transferDone' : transfer.state === 'ABORTED' ? 'transferFailed' : transfer.state === 'RELEASED' ? 'transferReleased' : 'transferAccepted');
  }

  async expireTransfers(): Promise<void> {
    for await (const aborted of this.transferStates.expire()) {
      this.notifySource(aborted, 'transferFailed');
      this.notifyTarget(aborted, 'transferCancelled');
    }
  }

  private send(socket: WebSocket, type: string, requestId: string, payload: Record<string, unknown>): void {
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ v: 1, type, requestId, payload }));
  }
}

async function main(): Promise<void> {
  const mongoUri = process.env.MONGODB_URI;
  if (!mongoUri) throw new Error('MONGODB_URI is required');
  const client = new MongoClient(mongoUri);
  await client.connect();
  const db = client.db(process.env.MONGODB_DATABASE || 'rw_stargate_network');
  const configuredKeys: unknown = JSON.parse(process.env.STARGATE_ERASURE_KEYS_JSON ?? '{}');
  if (!configuredKeys || typeof configuredKeys !== 'object' || Array.isArray(configuredKeys)
      || Object.entries(configuredKeys).some(([id, key]) =>
        !/^[a-f0-9-]{36}$/.test(id) || typeof key !== 'string' || !/^[a-f0-9]{64}$/.test(key))) {
    throw new Error('invalid_stargate_erasure_keys');
  }
  const erasureKeys = new Map(Object.entries(configuredKeys as Record<string, string>));
  let configuredServerKeys: unknown;
  try { configuredServerKeys = JSON.parse(process.env.STARGATE_SERVER_KEYS_JSON ?? '{}'); }
  catch { throw new Error('invalid_stargate_server_keys'); }
  if (!configuredServerKeys || typeof configuredServerKeys !== 'object' || Array.isArray(configuredServerKeys)
      || Object.entries(configuredServerKeys).some(([id, key]) => !/^[a-f0-9-]{36}$/.test(id)
        || typeof key !== 'string' || !/^[a-f0-9]{64}$/.test(key))
      || new Set(Object.values(configuredServerKeys)).size !== Object.values(configuredServerKeys).length)
    throw new Error('invalid_stargate_server_keys');
  const serverKeys = new Map(Object.entries(configuredServerKeys as Record<string, string>));
  const credentialKeyHex = process.env.STARGATE_CREDENTIAL_KEY;
  if (credentialKeyHex && !/^[a-f0-9]{64}$/.test(credentialKeyHex)) throw new Error('invalid_stargate_credential_key');
  const credentialKey = credentialKeyHex ? Buffer.from(credentialKeyHex, 'hex') : undefined;
  const relay = new StargateRelay(db.collection<ServerRecord>('servers'), db.collection<GateRecord>('gates'),
    db.collection<PlayerRecord>('players'), db.collection<TransferRecord>('transfers'),
    db.collection<AddressBookRecord>('address_books'), erasureKeys, serverKeys, credentialKey);
  await relay.initialize();
  const server = createServer((req, res) => {
    if (req.url === '/health') { res.writeHead(200); res.end('ok'); return; }
    res.writeHead(404); res.end();
  });
  const ws = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_PAYLOAD, perMessageDeflate: false });
  // Keep the reverse proxy and clients active while no gate commands are sent.
  const heartbeat = setInterval(() => {
    for (const socket of ws.clients) if (socket.readyState === WebSocket.OPEN) socket.ping();
  }, 30_000);
  const dialing = setInterval(() => void relay.tickDialing().catch(error => console.error('dial_tick_error', error)), 100);
  const expiry = setInterval(() => void relay.expireTransfers().catch(error => console.error('transfer_expiry_error', error)), 5_000);
  ws.on('connection', (socket, request) => {
    const realIp = typeof request.headers['x-real-ip'] === 'string' ? request.headers['x-real-ip'] : undefined;
    relay.setObservedHost(socket, observedGameHost(realIp, process.env.LOCAL_GAME_PUBLIC_IP));
    socket.on('message', data => void relay.receive(socket, data.toString()).catch(error => console.error('relay_receive_error', error)));
    socket.on('close', () => void relay.disconnect(socket).catch(error => console.error('relay_disconnect_error', error)));
  });
  const port = Number(process.env.PORT || 47016);
  server.listen(port, '0.0.0.0', () => console.log(`Stargate relay listening on ${port}`));
  const shutdown = async () => { clearInterval(heartbeat); clearInterval(dialing); clearInterval(expiry); ws.close(); server.close(); await client.close(); };
  process.once('SIGINT', () => void shutdown());
  process.once('SIGTERM', () => void shutdown());
}

if (require.main === module) void main().catch(error => { console.error(error); process.exitCode = 1; });
