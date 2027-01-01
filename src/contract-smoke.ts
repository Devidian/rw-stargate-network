import assert from 'node:assert/strict';
import { canonicalCode, canonicalCodeV2, gateMetadata, parseMessage } from './protocol.js';
import { observedGameHost } from './observed-host.js';

const world = {
  World_GameMode: 'Survival', World_OreAmount: 'Normal', Settings_BlueprintsRequireResources: 'True',
  Settings_GameMode: 'Survival', Settings_OreSmeltingDurationFactor: '1'
};
const one = canonicalCode(world, ['OZ - Stargate:0.0.1', 'OZ - Tools:0.26.2']);
const two = canonicalCode({ ...world }, ['OZ - Tools:0.26.2', 'OZ - Stargate:0.0.1']);
assert.equal(one, two, 'plugin order must not affect the network code');
assert.notEqual(one, canonicalCode({ ...world, World_GameMode: 'Creative' }, ['OZ - Tools:0.26.2', 'OZ - Stargate:0.0.1']));
assert.notEqual(canonicalCode(world, ['OZ - Tools:0.26.2'], { ChangeGameMode: true }),
  canonicalCode(world, ['OZ - Tools:0.26.2'], { ChangeGameMode: false }));
assert.throws(() => canonicalCode(world, [], { ChangeGameMode: 'yes' } as unknown as Record<string, boolean>),
  /invalid_forbidden_action/);
assert.deepEqual(parseMessage(JSON.stringify({ v: 1, type: 'getAddressList', requestId: 'a1', payload: {} })),
  { v: 1, type: 'getAddressList', requestId: 'a1', networkCode: undefined, payload: {} });
assert.throws(() => parseMessage(JSON.stringify({ v: 2, type: 'getAddressList', requestId: 'a1', payload: {} })), /unsupported_version/);
assert.throws(() => parseMessage(JSON.stringify({ v: 1, type: 'getAddressList', requestId: 'a1', payload: [] })), /invalid_payload/);
assert.deepEqual(gateMetadata({ sectorX: null, sectorZ: null, biome: '', region: null }), {});
assert.deepEqual(gateMetadata({ sectorX: -4, sectorZ: 0, biome: 'Forest', personal: 'Private' }),
  { sectorX: -4, sectorZ: 0, biome: 'Forest' });
for (const sectorX of [3.5, '4', 2147483648, -2147483649, undefined]) {
  assert.throws(() => gateMetadata({ sectorX, sectorZ: 1 }), /invalid_gate_sector/);
}
assert.throws(() => gateMetadata({ region: 'invalid\nvalue' }), /invalid_gate_metadata/);
assert.throws(() => gateMetadata({ biome: 'a'.repeat(65) }), /invalid_gate_metadata/);
assert.equal(observedGameHost('82.165.51.138', undefined), '82.165.51.138');
assert.equal(observedGameHost('172.20.0.5', '82.165.51.138'), '82.165.51.138');
assert.equal(observedGameHost('172.20.0.5', undefined), null);
assert.equal(observedGameHost('172.20.0.5', '172.20.0.1'), null);
assert.equal(observedGameHost('10.0.0.5', '82.165.51.138'), null);
console.log('Stargate protocol smoke passed');

const compatibility = { version: 2, gameMode: 'survival', restrictGameModeChange: true,
  blueprintsRequireResources: true, oreAvailability: 'default', craftingProgression: true };
assert.equal(canonicalCodeV2(compatibility), 'v2:b1708d59912005de15d6229c28245a85');
assert.notEqual(canonicalCodeV2({ ...compatibility, gameMode: 'creative' }), canonicalCodeV2(compatibility));
assert.throws(() => canonicalCodeV2({ ...compatibility, craftingProgression: 'true' }), /invalid_compatibility_profile/);
assert.throws(() => canonicalCodeV2({ ...compatibility, extra: true }), /invalid_compatibility_profile/);
