import path from 'node:path'
import { beforeAll, describe, expect, test } from '@jest/globals'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { sameState } from '../../../../src/core/genesis/seed'
import { loadRegistry, type Registry } from '../../../../src/core/registry'
import { persistedFields } from '../../../../src/core/store/entity_table'
import type { EntityDef, SeedCtx } from '../../../../src/core/types'
import { nodeGenesis } from './node_genesis'

const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr']
// the xr rates read the store at the block before the genesis
const seedCtx = {
  trx: { raw: async () => ({ rows: [] }) },
  seeded: () => [],
  store: { get: async () => null, list: async () => [] },
  genesis: { initialHeight: 1, genesisTimeNs: 0n, vprId: 'vna-idx5-1' },
} as unknown as SeedCtx

let registry: Registry
let appState: unknown

beforeAll(async () => {
  registry = await loadRegistry()
  const file = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5', 'seg2.jsonl.gz')
  appState = nodeGenesis(((await new RecordingSource(file).header()).genesis as { app_state: unknown }).app_state)
})

describe('params seeders name every stored field (restart compare reads only the named fields)', () => {
  test.each(MODULES)('%s seed record lists every persisted field of its MODULE_PARAMS entity', async (name) => {
    const mod = registry.modules.find((m) => m.name === name)
    const records = ((await mod?.seed?.(appState, seedCtx)) ?? []).filter((r) => r.entityType === 'MODULE_PARAMS')
    expect(records).toHaveLength(1)
    const def = registry.defFor('MODULE_PARAMS', name) as EntityDef
    expect(Object.keys(records[0].fields).sort()).toEqual(
      persistedFields(def)
        .map((f) => f.name)
        .sort()
    )
  })

  test('the jsonb key order of max_gas_per_msg_type does not make the state differ', async () => {
    const mod = registry.modules.find((m) => m.name === 'td')
    const [record] = (await mod?.seed?.(appState, seedCtx)) ?? []
    const def = registry.defFor('MODULE_PARAMS', 'td') as EntityDef
    const reordered = (record.fields.max_gas_per_msg_type as Record<string, unknown>[]).map((e) => ({
      max_gas: e.max_gas,
      msg_type_url: e.msg_type_url,
    }))
    expect(sameState(def, { ...record.fields, max_gas_per_msg_type: reordered }, record.fields)).toBe(true)
    const changed = [{ ...reordered[0], max_gas: '1' }, ...reordered.slice(1)]
    expect(sameState(def, { ...record.fields, max_gas_per_msg_type: changed }, record.fields)).toBe(false)
  })

  test('a fractional epoch length in the genesis is served in whole seconds and kept exactly', async () => {
    const mod = registry.modules.find((m) => m.name === 'td')
    const td = (appState as { td: { params: Record<string, unknown> } }).td
    const state = { ...(appState as object), td: { ...td, params: { ...td.params, epoch_length: '60.500s' } } }
    const [record] = (await mod?.seed?.(state, seedCtx)) ?? []
    expect(record.fields).toMatchObject({ epoch_length: '60s', epoch_length_ns: '60500000000' })
  })
})
