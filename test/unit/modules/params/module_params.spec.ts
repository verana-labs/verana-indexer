import { describe, expect, test } from '@jest/globals'
import { CLOSES } from '../../../../src/core/batch/closes'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { loadRegistry } from '../../../../src/core/registry'
import type { ModuleDef, SeedCtx, SeedRecord } from '../../../../src/core/types'
import { AC_PARAMS } from '../../../../src/modules/ac/params'
import { CO_PARAMS } from '../../../../src/modules/co/params'
import { CS_PARAMS } from '../../../../src/modules/cs/params'
import { DE_PARAMS } from '../../../../src/modules/de/params'
import { DI_PARAMS } from '../../../../src/modules/di/params'
import { DS_PARAMS } from '../../../../src/modules/ds/params'
import { EC_PARAMS } from '../../../../src/modules/ec/params'
import { GF_PARAMS } from '../../../../src/modules/gf/params'
import { TD_PARAMS } from '../../../../src/modules/td/params'
import { VS_PARAMS } from '../../../../src/modules/vs/params'
import { XR_PARAMS } from '../../../../src/modules/xr/params'
import { nodeGenesis } from './node_genesis'

const fixtures = `${__dirname}/../../../fixtures/v5`
const MODULES = ['ac', 'co', 'cs', 'de', 'di', 'ds', 'ec', 'gf', 'td', 'vs', 'xr']
const PARAM_NAMES: Record<string, string[]> = {
  ac: ['accreditation_max_entries_per_participation'],
  co: ['corporation_creation_fee'],
  cs: [
    'credential_schema_creation_fee',
    'credential_schema_schema_max_size',
    'credential_schema_issuer_grantor_accreditation_validity_period_max_days',
    'credential_schema_verifier_grantor_accreditation_validity_period_max_days',
    'credential_schema_issuer_accreditation_validity_period_max_days',
    'credential_schema_verifier_accreditation_validity_period_max_days',
    'credential_schema_holder_accreditation_validity_period_max_days',
    'credential_schema_presentation_validity_period_max_days',
  ],
  de: ['vs_account_fee_period'],
  di: ['digest_creation_fee'],
  ds: [
    'validator_node_budget',
    'validator_target_uptime',
    'validator_min_uptime',
    'council_budget',
    'foundation_budget',
    'foundation_account',
    'vna_holder_max_yield_rate',
    'unbonding_period',
    'bonding_enabled',
  ],
  ec: ['ecosystem_creation_fee'],
  gf: ['gf_acceptance_grace_min', 'gf_document_creation_fee'],
  td: [
    'trust_deposit_rate',
    'main_fiat_currency',
    'tu_peg_value_genesis',
    'tu_decay_rate',
    'epoch_length',
    'vua_reward_rate',
    'vna_total_supply',
    'network_gas_price',
    'max_gas_per_msg_type',
  ],
  vs: ['vs_creation_fee', 'vid_rotation_max_transition', 'vs_max_published_credentials', 'vs_max_document_size'],
  xr: ['twap_window'],
}

// the xr rates read the store at the block before the genesis
const seedCtx = {
  trx: { raw: async () => ({ rows: [] }) },
  seeded: () => [],
  store: { get: async () => null, list: async () => [] },
  genesis: { initialHeight: 1, genesisTimeNs: 0n, vprId: 'vna-idx5-1' },
} as unknown as SeedCtx
// only the params seeders: the others read the store
const seedOf = async (mod: ModuleDef, appState: unknown): Promise<SeedRecord[]> =>
  mod.entities.some((e) => e.type === 'MODULE_PARAMS')
    ? ((await mod.seed?.(appState, seedCtx)) ?? []).filter((r) => r.entityType === 'MODULE_PARAMS')
    : []

async function headerState(file: string): Promise<unknown> {
  const header = await new RecordingSource(`${fixtures}/${file}`).header()
  return nodeGenesis((header.genesis as { app_state: unknown }).app_state)
}

describe('registry of the eleven params modules (L5678-L5695)', () => {
  test('the eleven modules register MODULE_PARAMS, one def per module keyed by its name', async () => {
    const registry = await loadRegistry()

    for (const name of MODULES) {
      const def = registry.defFor('MODULE_PARAMS', name)
      expect(def?.table).toBe(`module_params_${name}`)
      expect(def?.key).toEqual({ kind: 'singleton', parts: [], reusable: false, singleton: name })
      expect(def?.deletable).toBe(false)
    }
    expect(registry.entities.get('MODULE_PARAMS')).toHaveLength(11)
  })

  test('L1234 L1255 L1288 L1311 L1329 L1340 L1351 the update events and their messages', async () => {
    const registry = await loadRegistry()

    expect(registry.handler('ac/update_accreditation_module_parameters')).toBeDefined()
    expect(registry.handler('ac/update_module_parameters')).toBeUndefined()
    for (const name of MODULES.filter((m) => m !== 'ac')) {
      expect(registry.handler(`${name}/update_module_parameters`)).toBeDefined()
      expect(CLOSES[`/verana.${name}.v1.MsgUpdateParams`]?.event).toBe(`${name}/update_module_parameters`)
    }
    expect(CLOSES['/verana.ac.v1.MsgUpdateParams']?.event).toBe('ac/update_accreditation_module_parameters')
    expect(registry.handler('td/close_epoch')).toBeDefined()
  })

  test('network routing and the field list of every def', async () => {
    const registry = await loadRegistry()

    for (const name of MODULES) {
      const def = registry.defFor('MODULE_PARAMS', name)
      expect(def?.fields.map((f) => f.name)).toEqual(
        name === 'td' ? [...PARAM_NAMES.td, 'pending_tu_decay_rate', 'epoch_length_ns'] : PARAM_NAMES[name]
      )
      expect(def?.fields.every((f) => f.kind === 'stored')).toBe(true)
    }
    const lists = [AC_PARAMS, CO_PARAMS, CS_PARAMS, DE_PARAMS, DI_PARAMS, DS_PARAMS, EC_PARAMS, GF_PARAMS]
    expect([...lists, TD_PARAMS, VS_PARAMS, XR_PARAMS].map((p) => p.length)).toEqual([1, 1, 8, 1, 1, 9, 1, 2, 9, 4, 1])
  })

  test('L1723 only the vs_max parameters are nullable, and they are numbers', async () => {
    const registry = await loadRegistry()
    const vs = registry.defFor('MODULE_PARAMS', 'vs')

    expect(vs?.fields.filter((f) => f.nullable).map((f) => f.name)).toEqual([
      'vs_max_published_credentials',
      'vs_max_document_size',
    ])
    const size = vs?.fields.find((f) => f.name === 'vs_max_document_size')
    expect(size?.encode(1048576)).toBe(1048576)
    expect(size?.encode(null)).toBeNull()
  })

  test('the response encodings of the fields (R185)', async () => {
    const registry = await loadRegistry()
    const td = registry.defFor('MODULE_PARAMS', 'td')
    const enc = (name: string, v: unknown) => td?.fields.find((f) => f.name === name)?.encode(v)

    expect(enc('trust_deposit_rate', '0.05')).toBe('0.050000000000000000')
    expect(enc('epoch_length', '60s')).toBe('60s')
    expect(() => enc('epoch_length', '1m')).toThrow(/not a duration/)
    expect(enc('vna_total_supply', '1000002000031000000')).toBe('1000002000031000000')
    expect(enc('pending_tu_decay_rate', null)).toBeNull()
    expect(enc('max_gas_per_msg_type', [{ msg_type_url: '/a.B', max_gas: '1' }])).toEqual([
      { msg_type_url: '/a.B', max_gas: '1' },
    ])
    const cs = registry.defFor('MODULE_PARAMS', 'cs')
    expect(cs?.fields.find((f) => f.name === 'credential_schema_schema_max_size')?.encode('8192')).toBe('8192')
    expect(cs?.fields.find((f) => f.name.endsWith('holder_accreditation_validity_period_max_days'))?.encode(3650)).toBe(
      3650
    )
  })
})

describe('genesis seeders (L1180 R172, L2862, L3413, L2955)', () => {
  test('segment 1 genesis: one record per module, response encoding, durations in seconds', async () => {
    const registry = await loadRegistry()
    const state = await headerState('seg1-cut.jsonl.gz')
    const byKey = new Map<string, SeedRecord>()
    for (const mod of registry.seedOrder.filter((m) => MODULES.includes(m.name))) {
      for (const record of await seedOf(mod, state)) byKey.set(record.key, record)
    }

    expect([...byKey.keys()].sort()).toEqual(MODULES)
    expect(byKey.get('co')?.fields).toEqual({ corporation_creation_fee: '0' })
    expect(byKey.get('ec')?.fields).toEqual({ ecosystem_creation_fee: '0' })
    expect(byKey.get('de')?.fields).toEqual({ vs_account_fee_period: '86400s' })
    expect(byKey.get('di')?.fields).toEqual({ digest_creation_fee: '0' })
    for (const record of byKey.values()) expect(record.entityType).toBe('MODULE_PARAMS')
    expect(byKey.get('ac')?.fields).toEqual({ accreditation_max_entries_per_participation: 8 })
    expect(byKey.get('cs')?.fields).toEqual({
      credential_schema_creation_fee: '0',
      credential_schema_schema_max_size: '8192',
      credential_schema_issuer_grantor_accreditation_validity_period_max_days: 3650,
      credential_schema_verifier_grantor_accreditation_validity_period_max_days: 3650,
      credential_schema_issuer_accreditation_validity_period_max_days: 3650,
      credential_schema_verifier_accreditation_validity_period_max_days: 3650,
      credential_schema_holder_accreditation_validity_period_max_days: 3650,
      credential_schema_presentation_validity_period_max_days: 3650,
    })
    expect(byKey.get('ds')?.fields).toEqual({
      validator_node_budget: '0.000000000000000000',
      validator_target_uptime: '0.990000000000000000',
      validator_min_uptime: '0.900000000000000000',
      council_budget: '0.000000000000000000',
      foundation_budget: '0.000000000000000000',
      foundation_account: 'verana190vt0vxc8c8vj24a7mm3fjsenfu8f5yxr5kgma',
      vna_holder_max_yield_rate: '0.000000000000000000',
      unbonding_period: '2419200s',
      bonding_enabled: false,
    })
    expect(byKey.get('gf')?.fields).toEqual({ gf_acceptance_grace_min: '2592000s', gf_document_creation_fee: '0' })
    expect(byKey.get('vs')?.fields).toEqual({
      vs_creation_fee: '0',
      vid_rotation_max_transition: '15552000s',
      vs_max_published_credentials: 100,
      vs_max_document_size: 1048576,
    })
    expect(byKey.get('xr')?.fields).toEqual({ twap_window: '3600s' })
    const td = byKey.get('td')?.fields as Record<string, unknown>
    expect(td).toMatchObject({
      trust_deposit_rate: '0.050000000000000000',
      main_fiat_currency: 'USD',
      tu_peg_value_genesis: '100.000000000000000000',
      tu_decay_rate: '0.001000000000000000',
      epoch_length: '60s',
      vua_reward_rate: '0.050000000000000000',
      vna_total_supply: '1000002000031000000',
      network_gas_price: '0.000000250000000000',
      pending_tu_decay_rate: null,
    })
    expect(Array.isArray(td.max_gas_per_msg_type)).toBe(true)
    expect((td.max_gas_per_msg_type as unknown[])[0]).toEqual({
      msg_type_url: '/cosmos.group.v1.MsgExec',
      max_gas: '13370000',
    })
  })

  test('segment 2 genesis (the export) seeds the values in force at its first block', async () => {
    const registry = await loadRegistry()
    const state = await headerState('seg2.jsonl.gz')
    const ds = registry.modules.find((m) => m.name === 'ds') as ModuleDef
    const [record] = await seedOf(ds, state)

    expect(record.fields).toMatchObject({
      validator_node_budget: '1.000000000000000000',
      council_budget: '2.000000000000000000',
      foundation_budget: '3.000000000000000000',
      foundation_account: 'verana136gvnkujxqa06yyj99gereq6c99f3r7t5ezfny',
    })
  })

  test('td seeds a stored pending rate from the genesis', async () => {
    const registry = await loadRegistry()
    const td = registry.modules.find((m) => m.name === 'td') as ModuleDef
    const state = (await headerState('seg2.jsonl.gz')) as { td: Record<string, unknown> }
    const [record] = await seedOf(td, { td: { ...state.td, pending_tu_decay_rate: '0.002' } })

    expect(record.fields.pending_tu_decay_rate).toBe('0.002000000000000000')
  })

  test('a genesis without the module params fails', async () => {
    const registry = await loadRegistry()
    const xr = registry.modules.find((m) => m.name === 'xr') as ModuleDef

    await expect(seedOf(xr, {})).rejects.toThrow(/app_state\.xr\.params is missing/)
  })
})
