# OZ Stargate Network

WebSocket/MongoDB relay for OZ Stargate. Requires Node 24, Yarn 4.15, and MongoDB. Its HTTP `/health` endpoint and WebSocket `/ws` endpoint listen on port 47016 by default.

When a plugin has no configured advertised host, it sends `resolveHost` before
`initNetwork`. The relay replies with the public IPv4 from the proxy's
`X-Real-IP` header. The TLS proxy must overwrite this header with its actual
client address. For game servers on the relay's own Docker network, set
`LOCAL_GAME_PUBLIC_IP` to their shared public host IP; this fallback applies
only to clients seen on `172.20.0.0/16`. If neither yields a public IPv4, the
plugin asks the admin to enter a reachable host manually. The resolved address
is routing information, not proof that the game port is reachable.

Each server identifies itself by a stable UUID derived from its configured `relay.advertisedHost`, game port, and world name. `initNetwork` computes a deterministic 24-character SHA-256 prefix from five world settings, the sorted plugin name/version list, and sorted `forbiddenActions` boolean flags. An optional `networkCode.override` groups servers manually. The returned `networkCode.trusted` is recorded by the plugin. The computed or overridden code selects a routing group. The optional [server credential configuration](#server-credentials-and-entry-gates) authenticates enrolled IDs and limits password sharing. Unenrolled servers retain legacy, unauthenticated registration.

Protocol v1 uses JSON envelopes: `{ "v": 1, "type": "...", "requestId": "...", "networkCode": "...", "payload": {} }`. `initNetwork` omits `networkCode`; subsequent client events include the relay-returned code. Replies carry the same `requestId`, except `dialIn`, which uses a relay-generated `dialId`. Commands: `initNetwork` → `networkReady`; `registerGate` → `gateRegistered`; `unregisterGate` → `gateUnregistered`; `getAddressList` → `addressList`; `dialGate` → `dialFail` or a `dialIn` to the target; target `gateBlocked` or `gateFree` → origin response. Phase 3A adds `updatePlayer` → `playerUpdated` and `playerTrust` → `playerTrust`. Player records contain UID, name, world play time, permission group, server ID, and update time; they do not transfer player data or assign a trust score. The target has ten seconds to answer a dial. The relay sends WebSocket ping frames every 30 seconds to keep idle proxy connections alive. Gates are visible only while their owner server is connected. Server, gate, and player-observation data survive relay restarts in MongoDB; online state is reset on startup.

The discovery address book uses `syncAddressBook` with `{uid,pending:[gateId...]}`
and replies `addressBook` with the complete known ID list for that network and
UID. Learning is idempotent and only existing gates are accepted. The MongoDB
`address_books` collection has a unique `(networkCode,uid,gateId)` index.
Unregistering a gate deletes every matching book entry and sends
`addressRemoved` to connected servers. A reconnecting plugin submits pending
discoveries before replacing its local cache with the relay snapshot. The
legacy `getAddressList` command remains for older clients; new plugin UI and
player commands use only discovered addresses.

On a server network-code change, the relay moves only that server's gate records and their address-book entries to the new code. Entries belonging to other servers remain under the old code. The operation is retryable after an interruption; it checks destination-address collisions before moving records.

Run `yarn install && yarn test`, then set `MONGODB_URI` and `yarn start`. `docker-compose.example.yml` illustrates an isolated MongoDB and a loopback-only port for a TLS proxy. `examples/nginx-ws.conf` shows the public WebSocket location and the required proxy-owned `X-Real-IP` header. Expose only `/ws` through TLS. Limit credential sharing to enrolled servers whose operators are trusted.

Phase 3B uses `transferStart`, target `transferAccepted`, source `transferReleased`, target `transferClaim`, and `transferDone`. Persisted states are `PENDING → ACCEPTED → RELEASED → CLAIMED → DONE`; only the first three states may become `ABORTED`. A unique partial index prevents multiple active transfers for the same network/player. The relay accepts a transfer only through an unexpired dial window. Its one-minute transfer deadline can abort unclaimed transfers; a claimed transfer remains blocked until target completion. `transferStatus` and reconnect replay reconcile durable state. Terminal records retain metadata while their binary payload is removed. Messages are bounded at 1 MiB and inventory/clothes base64 fields at 650,000 characters each.

With a test MongoDB reachable through `MONGODB_URI`, run `node scripts/transfer-smoke.js`. It creates a unique temporary database, starts and force-restarts a child relay, validates transfer recovery, enrolls isolated test identities, checks credential and Entry Gate behavior, and drops only that test database afterward.

## Player erasure

Set `STARGATE_ERASURE_KEYS_JSON` on the relay to a JSON object mapping each participating server UUID to a separate, randomly generated 64-character lowercase hexadecimal key. Pass only that server's key to its game process through `STARGATE_ERASURE_KEY`. Keep these keys out of the repository.

An erasure request is signed and scoped to the registered server and network. The relay waits for open transfers. An aborted transfer remains in the source server's scope because that server owns any inventory recovery. The relay acknowledges after deleting the eligible records. Address-book entries are shared within a network and are retained when another server still has an observation for that player.

## Docker release

Use `devidian/rw-stargate-network:0.7.2` with the example Compose file. Copy the example to your own deployment directory and run `docker compose -f docker-compose.example.yml up -d`. Keep MongoDB on the private Compose network and persist its volume. An existing MongoDB can also be used through `MONGODB_URI` and a dedicated `MONGODB_DATABASE`; a second MongoDB container is unnecessary. Installing this image alone does not configure a public proxy.

Back up MongoDB and every participating plugin/player database before upgrades. Stop new travel and resolve active transfers before rollback. Upgrade the relay before OZ Stargate 0.6.0; do not downgrade one side while transfers are in flight. Protocol v1 remains in use. The relay adds optional gate address and alias fields and unique indexes; existing gate and transfer records remain readable.

## Development: phase 5A dialing

See [dialing design and validation](docs/active/phase-5-dialing.md). The relay owns IDLE/OUTGOING/INCOMING/OPEN state, seven-chevron progress, incoming priority and connection expiry. Protocol v1 adds dialSequenceVersion=1 negotiation, dialProgress and gateState. Legacy clients cannot initiate or receive a new dial; existing transfer reconciliation is unchanged. Default DIAL_STEP_MS=7000 and GATE_OPEN_MS=60000; shorter values are for isolated tests. The target reply deadline remains 10 seconds; a successful reply opens the source gate immediately, then opens the target and permits travel after seven incoming chevrons at 400 ms each (2800 ms total).

An open wormhole supports further trips until its original expiry or disconnect. Starting or declining one transfer does not consume that gate window. The unique active-transfer guard still allows only one outstanding trip per network/player; retries do not extend the wormhole lifetime.

Dial progress includes optional `stepMs` for cosmetic client synchronization; older clients ignore it. Default seven-step duration is nominally 49 seconds, allowing the DHD, ring and chevron reference clips to play in sequence.

## Server credentials and Entry Gates

The optional `STARGATE_SERVER_KEYS_JSON` maps each participating server UUID to a
unique 64-character lowercase hexadecimal random key. IDs in this map require
an HMAC challenge proof on every `initNetwork`. Provision the corresponding key
privately to that server via `STARGATE_SERVER_KEY`. A stolen key permits impersonation. Unconfigured IDs
retain legacy unauthenticated access and must not be trusted for credential
sharing. Use WSS with certificate validation and keep relay ingress private to
trusted infrastructure. The network code alone does not authenticate anyone.
Keep these keys separate from player-erasure keys.

`STARGATE_CREDENTIAL_KEY` is a distinct random 64-character lowercase hex key
for AES-256-GCM encryption of server passwords in MongoDB. Protect and back up
this key separately from the database. Losing or changing it makes stored
credentials unreadable until each server synchronizes its password again.
Empty password synchronization removes the encrypted field. Passwords are only
returned to an authenticated source for its unexpired ACCEPTED transfer and
never included in registry, discovery, ordinary status or transfer payloads.
A participating source operator can recover a destination password during an
authorized transfer and must therefore be trusted by the destination operator.
If a protected target or secure endpoint cannot be verified, travel is rejected.

Each server record has an optional `entryGateId`. `setEntryGate` accepts only
an owned registered gate or null. `getEntryGates` returns current network entry
gates independent of discovery. `entryGatesChanged` invalidates cached lists.
Deleting the selected gate clears the server pointer. The plugin chooses and
synchronizes any default gate. Entry visibility does not alter discovery data.

## DHD map metadata

The relay advertises `gateMetadata: true` in `networkReady`. Plugins opt in
with the same flag in `initNetwork`. Without the capability, plugins can use
the original registration and address-book messages. The protocol stays at v1.

An owning server can include optional `sectorX` and `sectorZ` (a pair of signed
32-bit integers), `region` and `biome` in `registerGate`. For an existing gate,
`setGateMetadata` takes the same fields and `gateId` and returns
`gateMetadataSet`. Region and biome names accept up to 64 letters, digits,
spaces, hyphens or underscores. The relay checks the current session, owning
server and network before updating the gate. Authentication of server IDs
depends on the server key configuration described above. Omitted or null
fields preserve existing values. Repeating an unchanged update avoids a write
and notification. Existing gate records need no migration. Only `gates` stores
these fields. A relay downgrade leaves the extra fields in MongoDB.

For opted-in servers with travel enabled, `entryGates.worlds` lists the same
network's travel-enabled servers with `serverId`, `name` and live `online`
status. Disconnected servers remain listed only while they own gates in this network. The existing `entryGates.gates`
and `addressBook.details` responses include `serverId`, `entry` and available
map fields for these owners. The relay keeps the existing entry and learned
address filters. The world list contains no gate information. Personal names
stay local to the plugin.

An `entryGatesChanged` event signals a change in presence or entry data.
The optional `metadataChanged: true` flag also invalidates cached metadata for
learned gates. Clients should refresh only authorized address books and
coalesce repeated invalidations. Players still need the plugin's consent and
visibility checks before display. The isolated transfer smoke exercises
metadata ownership, offline worlds and mixed client versions.

## Automatic compatibility profile V2

V2 clients request `getNetworkCompatibility` before initialization and require
version 2 in `networkCompatibility.versions`. `initNetwork` then sends
`automaticNetworkVersion: 2` and a strict `compatibilityProfile`. The profile
contains `version: 2`, `gameMode` (`survival` or `creative`), boolean
`restrictGameModeChange`, boolean `blueprintsRequireResources`,
`oreAvailability` (`off`, `low`, `default`, `high`, `very_high`), and boolean
`craftingProgression`. The SHA-256 input consists of the literal
`oz-stargate-compat/v2`, followed by those fields except `version` in the same
order, newline-separated and without a trailing newline. The routing code is
`v2:` followed by the first 32 lowercase hexadecimal characters of the digest.
Existing manual codes use their previous grammar and do not occupy that prefix.

A client moving an existing V2 membership sends `compatibilityProtocol: 2`.
Older clients cannot silently move a V2 server back to the legacy network.
An unresolved active relay transfer blocks membership changes at either end.
During local custody reconciliation, `custodyNetworkCode` pins initialization
to the existing recorded network and requires an exact match. A server-side
migration journal allows an interrupted move to resume before the relay accepts
connections. Moving a gate preserves its discovered address-book entries and
changes its network as one recoverable operation. Resolve any reported address
collision before restarting an interrupted migration. Back up MongoDB and both
server databases before changing network profiles. Keep compatible current
plugin and relay versions running during a rollback until outstanding transfers
and any journaled migration have completed.
