import { readFileSync } from 'node:fs'
import path from 'node:path'
import { afterEach, beforeAll, beforeEach, describe, expect, test } from '@jest/globals'
import { genesisSource } from '../../../../src/core/activity/item_writer'
import { RecordingSource } from '../../../../src/core/fetch/recording_source'
import { buildRegistry, loadRegistry, type Registry } from '../../../../src/core/registry'
import { columnOf } from '../../../../src/core/store/entity_table'
import type {
  ActivityItem,
  DecodedMsg,
  EntityDef,
  Fields,
  ModuleDef,
  SeedCtx,
  SeedRecord,
  Trx,
} from '../../../../src/core/types'
import { type ParamDef, type ParamType } from '../../../../src/modules/_params/param_values'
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
import { loadM1Registry } from '../../../helper/m1_registry'
import { nodeGenesis } from '../../../unit/modules/params/node_genesis'
import {
  applyMigrations,
  blockCtx,
  chainEvent,
  handlerCtx,
  openEmptyDb,
  openTestDb,
  type TestDb,
  txBatch,
} from '../../core/harness'

// the xr rates read the store at the block before the genesis
const seedCtx = {
  store: { get: async () => null },
  genesis: { initialHeight: 1, genesisTimeNs: 0n, vprId: 'vna-idx5-1' },
} as unknown as SeedCtx

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5')
const T0 = 1764597200n * 1000000000n
const PARAMS: Record<string, ParamDef[]> = {
  ac: AC_PARAMS,
  co: CO_PARAMS,
  cs: CS_PARAMS,
  de: DE_PARAMS,
  di: DI_PARAMS,
  ds: DS_PARAMS,
  ec: EC_PARAMS,
  gf: GF_PARAMS,
  td: TD_PARAMS,
  vs: VS_PARAMS,
  xr: XR_PARAMS,
}
const EVENT: Record<string, string> = { ac: 'update_accreditation_module_parameters' }
const eventType = (mod: string) => EVENT[mod] ?? 'update_module_parameters'

// a decoded value as the codec renders it, and the response encoding it must come out as
const SAMPLE: Record<ParamType, { wire: unknown; out: unknown }> = {
  dec: { wire: '123000000000000000', out: '0.123000000000000000' },
  uint64: { wire: '12345', out: '12345' },
  number: { wire: '2048', out: 2048 },
  uint32: { wire: 99, out: 99 },
  duration: { wire: '777s', out: '777s' },
  bool: { wire: true, out: true },
  string: { wire: 'sample-text', out: 'sample-text' },
  max_gas: {
    wire: [{ msgTypeUrl: '/sample.MsgA', maxGas: '5' }],
    out: [{ msg_type_url: '/sample.MsgA', max_gas: '5' }],
  },
}

const camelName = (name: string) => name.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase())

let registry: Registry
let t: TestDb
let appState1: unknown
let appState2: unknown

const header = async (file: string) =>
  nodeGenesis(
    ((await new RecordingSource(path.join(fixtures, file)).header()).genesis as { app_state: unknown }).app_state
  )

beforeAll(async () => {
  // the M1 registry switches the whole de module off but its slots, so de comes from the full one
  const [m1, full] = await Promise.all([loadM1Registry(), loadRegistry()])
  const de = full.modules.find((m) => m.name === 'de') as ModuleDef
  registry = buildRegistry(m1.modules.map((m) => (m.name === 'de' ? de : m)))
  appState1 = await header('seg1-cut.jsonl.gz')
  appState2 = await header('seg2.jsonl.gz')
})

const defOf = (mod: string): EntityDef => registry.defFor('MODULE_PARAMS', mod) as EntityDef

beforeEach(async () => {
  t = await openTestDb({}, registry.entities.get('MODULE_PARAMS') ?? [])
  await seed(appState1)
})

afterEach(async () => {
  await t?.close()
})

// the seeders of co and de also write rows of their own
async function paramRecords(mod: ModuleDef, state: unknown, trx: Trx): Promise<SeedRecord[]> {
  const ctx = { ...seedCtx, trx, seeded: () => [], store: { get: async () => null, list: async () => [] } }
  const records = (await mod.seed?.(state, ctx as unknown as SeedCtx)) ?? []
  return records.filter((r) => r.entityType === 'MODULE_PARAMS')
}

async function seed(state: unknown): Promise<void> {
  await t.db.transaction(async (trx) => {
    const base = blockCtx(t, trx, 1, T0)
    for (const mod of registry.seedOrder.filter((m) => m.entities.some((e) => e.type === 'MODULE_PARAMS'))) {
      for (const record of await paramRecords(mod, state, trx)) {
        const def = registry.defFor(record.entityType, record.key) as EntityDef
        const id = await t.store.newEntry(trx, def, record.key)
        await t.items.emit(genesisSource(base, 1, T0), def, id, record.key, record.fields)
        await t.store.write(trx, def, id, 1, record.fields)
      }
    }
    await t.items.flush(trx)
  })
}

interface Update {
  value: Record<string, unknown> | null
  height?: number
  attrs?: Record<string, string>
  event?: string
  noMsg?: boolean
}

// runs the module handler of a council proposal message in one transaction and returns its items
async function update(mod: string, u: Update): Promise<ActivityItem[]> {
  const height = u.height ?? 10
  const msg: DecodedMsg | null = u.noMsg
    ? null
    : { typeUrl: `/verana.${mod}.v1.MsgUpdateParams`, value: u.value, inner: null }
  const batch = txBatch(msg, {
    origin: 'PROPOSAL',
    txIndex: 0,
    txHash: 'AB12',
    proposalId: '4',
    signer: 'verana1council',
  })
  const type = u.event ?? eventType(mod)
  const event = chainEvent(type, { module: mod, msg_index: '0', ...(u.attrs ?? {}) }, { module: mod })
  const handler = registry.handler(`${mod}/${type}`)
  if (!handler) throw new Error(`no handler ${mod}/${type}`)
  return t.db.transaction(async (trx) => {
    await handler(handlerCtx(t, trx, height, T0 + BigInt(height), batch, event))
    return t.items.flush(trx)
  })
}

async function current(mod: string, height = 1000): Promise<Fields> {
  const def = defOf(mod)
  const id = (await t.store.liveKey(t.db, def, mod)) as number
  return ((await t.store.get(t.db, def, id, height)) as { fields: Fields }).fields
}

// every param of the module with a sample value, none of them equal to the seeded one
function allParams(mod: string, skip: string[] = []): Record<string, unknown> {
  const params: Record<string, unknown> = {}
  for (const p of PARAMS[mod]) if (!skip.includes(p.name)) params[camelName(p.name)] = SAMPLE[p.type].wire
  return params
}

describe('keys name the parameters that change (L1180 R172 R184)', () => {
  const cases = Object.entries(PARAMS).flatMap(([mod, list]) =>
    list.filter((p) => !(mod === 'td' && p.name === 'tu_decay_rate')).map((p) => [mod, p.name, p.type] as const)
  )

  test.each(cases)('%s %s: only the named parameter changes, the decoy params do not', async (mod, name, type) => {
    const before = await current(mod)
    const [item] = await update(mod, { value: { signer: 'verana1council', params: allParams(mod), keys: [name] } })

    expect(item.changes).toEqual({ [name]: SAMPLE[type].out })
    expect(item.previous).toEqual({ [name]: before[name] })
    const after = await current(mod)
    const exact = name === 'epoch_length' ? { epoch_length_ns: '777000000000' } : {}
    expect(after).toEqual({ ...before, [name]: SAMPLE[type].out, ...exact })
  })

  test.each(Object.keys(PARAMS))('%s: without keys every parameter is set from params (L1182)', async (mod) => {
    const names = PARAMS[mod].map((p) => p.name)
    const before = await current(mod)
    const [item] = await update(mod, { value: { signer: 'verana1council', params: allParams(mod) } })

    const expected = Object.fromEntries(PARAMS[mod].map((p) => [p.name, SAMPLE[p.type].out]))
    expect(Object.keys(item.changes)).toEqual(mod === 'td' ? [...names, 'pending_tu_decay_rate'] : names)
    expect(item.changes).toMatchObject(expected)
    expect(await current(mod)).toMatchObject(expected)
    for (const name of names) expect(item.previous[name]).toEqual(before[name])
  })

  test('an empty keys list is a message without keys', async () => {
    const [item] = await update('xr', { value: { params: { twapWindow: '5s' }, keys: [] } })

    expect(item.changes).toEqual({ twap_window: '5s' })
  })

  test('several keys change those parameters in declaration order, whatever the order of keys', async () => {
    const [item] = await update('cs', {
      value: {
        params: allParams('cs'),
        keys: ['credential_schema_presentation_validity_period_max_days', 'credential_schema_schema_max_size'],
      },
    })

    expect(Object.keys(item.changes)).toEqual([
      'credential_schema_schema_max_size',
      'credential_schema_presentation_validity_period_max_days',
    ])
  })

  test('a named parameter the message leaves out takes its zero value (zero values are not encoded)', async () => {
    const [item] = await update('vs', {
      value: {
        params: { vidRotationMaxTransition: '1s' },
        keys: ['vs_creation_fee', 'vs_max_document_size'],
      },
    })

    expect(item.changes).toEqual({ vs_creation_fee: '0', vs_max_document_size: 0 })
  })

  test('a key that is no parameter of the module fails the block', async () => {
    await expect(update('xr', { value: { params: {}, keys: ['twap_windows'] } })).rejects.toThrow(
      /unknown key twap_windows/
    )
    await expect(update('vs', { value: { params: {}, keys: ['twap_window'] } })).rejects.toThrow(/unknown key/)
  })

  test('a message that did not decode or is absent fails the block', async () => {
    await expect(update('xr', { value: null })).rejects.toThrow(/did not decode/)
    await expect(update('xr', { value: null, noMsg: true })).rejects.toThrow(/no decoded message/)
  })
})

describe('a fractional second in a duration parameter', () => {
  const cases: [string, string][] = [
    ['ds', 'unbonding_period'],
    ['gf', 'gf_acceptance_grace_min'],
    ['td', 'epoch_length'],
    ['de', 'vs_account_fee_period'],
    ['vs', 'vid_rotation_max_transition'],
    ['xr', 'twap_window'],
  ]

  test.each(cases)('%s %s is stored and served in whole seconds, cut toward zero', async (mod, name) => {
    const params = { [camelName(name)]: '3600.999s' }
    const [item] = await update(mod, { value: { signer: 'verana1council', params, keys: [name] } })

    expect(item.changes).toEqual({ [name]: '3600s' })
    expect((await current(mod))[name]).toBe('3600s')
  })

  test('td keeps the exact epoch length beside the served one, and the items do not carry it', async () => {
    const [item] = await update('td', {
      value: { signer: 'verana1council', params: { epochLength: '3600.500s' }, keys: ['epoch_length'] },
    })

    expect(item.changes).toEqual({ epoch_length: '3600s' })
    expect((await current('td')).epoch_length_ns).toBe('3600500000000')
  })

  test('a td update that leaves the epoch length alone leaves the exact one alone', async () => {
    const before = (await current('td')).epoch_length_ns
    await update('td', {
      value: { signer: 'verana1council', params: { networkGasPrice: '1' }, keys: ['network_gas_price'] },
    })

    expect((await current('td')).epoch_length_ns).toBe(before)
  })
})

describe('the item (L967 L1234 R173)', () => {
  test('a council update carries the PROPOSAL origin, the network routing and the entity key of the module', async () => {
    const [item] = await update('ds', {
      value: { signer: 'verana1council', params: { councilBudget: '2000000000000000000' }, keys: ['council_budget'] },
      height: 12,
    })

    expect(item).toMatchObject({
      height: 12,
      origin: 'PROPOSAL',
      proposalId: '4',
      txHash: 'AB12',
      msg: 'MsgUpdateParams',
      msgTypeUrl: '/verana.ds.v1.MsgUpdateParams',
      signer: 'verana1council',
      eventModule: 'ds',
      eventType: 'update_module_parameters',
      entityType: 'MODULE_PARAMS',
      entityKey: 'ds',
    })
    expect(item.routing).toMatchObject({ network: true, vsIds: [], corporationIds: [], corpAll: false })
    expect(item.changes).toEqual({ council_budget: '2.000000000000000000' })
    expect(item.previous).toEqual({ council_budget: '0.000000000000000000' })
  })

  test('L2862 ac uses update_accreditation_module_parameters', async () => {
    const [item] = await update('ac', {
      value: {
        params: { accreditationMaxEntriesPerParticipation: 12 },
        keys: ['accreditation_max_entries_per_participation'],
      },
    })

    expect(item).toMatchObject({ eventType: 'update_accreditation_module_parameters', entityKey: 'ac' })
    expect(item.changes).toEqual({ accreditation_max_entries_per_participation: 12 })
    expect(item.previous).toEqual({ accreditation_max_entries_per_participation: 8 })
  })

  test('the genesis item has an empty previous and the full seeded set', async () => {
    const rows = await t.db('activity_items').where({ entity_type: 'MODULE_PARAMS', origin: 'GENESIS' }).orderBy('id')

    expect(rows.map((r) => r.entity_key).sort()).toEqual(Object.keys(PARAMS).sort())
    const gf = rows.find((r) => r.entity_key === 'gf')
    expect(gf.changes).toEqual({ gf_acceptance_grace_min: '2592000s', gf_document_creation_fee: '0' })
    expect(gf.previous).toEqual({})
  })

  test('two updates in one block keep one version, the second item sees the first', async () => {
    const first = await update('xr', {
      value: { params: { twapWindow: '10s' }, keys: ['twap_window'] },
      height: 20,
    })
    const second = await update('xr', {
      value: { params: { twapWindow: '20s' }, keys: ['twap_window'] },
      height: 20,
    })

    expect(first[0].previous).toEqual({ twap_window: '3600s' })
    expect(second[0].previous).toEqual({ twap_window: '10s' })
    expect((await current('xr', 20)).twap_window).toBe('20s')
    expect((await current('xr', 19)).twap_window).toBe('3600s')
  })

  test('the history keeps the version of each height', async () => {
    await update('vs', { value: { params: { vsCreationFee: '5' }, keys: ['vs_creation_fee'] }, height: 30 })
    await update('vs', { value: { params: {}, keys: ['vs_creation_fee'] }, height: 40 })

    expect((await current('vs', 29)).vs_creation_fee).toBe('0')
    expect((await current('vs', 30)).vs_creation_fee).toBe('5')
    expect((await current('vs', 39)).vs_creation_fee).toBe('5')
    expect((await current('vs', 40)).vs_creation_fee).toBe('0')
  })

  test('L1723 the vs_max parameters are numbers, and null while the genesis does not carry them', async () => {
    const bare = nodeGenesis(appState1)
    const state = { ...bare, vs: { params: { vs_creation_fee: '0', vid_rotation_max_transition: '1s' } } }
    const seeded = (await registry.modules.find((m) => m.name === 'vs')?.seed?.(state, seedCtx)) ?? []
    expect(seeded[0].fields).toMatchObject({ vs_max_published_credentials: null, vs_max_document_size: null })

    const [item] = await update('vs', {
      value: { params: { vsMaxDocumentSize: '2097152' }, keys: ['vs_max_document_size'] },
    })
    expect(item.changes).toEqual({ vs_max_document_size: 2097152 })
    expect(item.previous).toEqual({ vs_max_document_size: 1048576 })
    expect((await current('vs')).vs_max_published_credentials).toBe(100)
  })
})

describe('x/td pending rate (L1329 L2955-2967 R178 R179 A18)', () => {
  const tdUpdate = (keys: string[] | undefined, rate: string, attrs: Record<string, string> = {}, height = 10) =>
    update('td', {
      value: { signer: 'verana1council', params: { ...allParams('td'), tuDecayRate: rate }, ...(keys ? { keys } : {}) },
      attrs,
      height,
    })

  test('a named tu_decay_rate is stored as the pending rate and the rate in force stays', async () => {
    const [item] = await tdUpdate(['tu_decay_rate'], '2000000000000000', {
      pending_tu_decay_rate: '0.002000000000000000',
    })

    expect(item.changes).toEqual({ pending_tu_decay_rate: '0.002000000000000000' })
    expect(item.previous).toEqual({ pending_tu_decay_rate: null })
    const after = await current('td')
    expect(after.tu_decay_rate).toBe('0.001000000000000000')
    expect(after.pending_tu_decay_rate).toBe('0.002000000000000000')
  })

  test('naming the rate in force clears the pending rate: no attribute, null', async () => {
    await tdUpdate(['tu_decay_rate'], '2000000000000000', { pending_tu_decay_rate: '0.002000000000000000' }, 10)
    const [item] = await tdUpdate(['tu_decay_rate'], '1000000000000000', {}, 11)

    expect(item.changes).toEqual({ pending_tu_decay_rate: null })
    expect(item.previous).toEqual({ pending_tu_decay_rate: '0.002000000000000000' })
    expect((await current('td')).pending_tu_decay_rate).toBeNull()
  })

  test('another key leaves a pending rate alone and does not list it in changes', async () => {
    await tdUpdate(['tu_decay_rate'], '2000000000000000', { pending_tu_decay_rate: '0.002000000000000000' }, 10)
    const [item] = await tdUpdate(['trust_deposit_rate'], '1', { pending_tu_decay_rate: '0.002000000000000000' }, 11)

    expect(Object.keys(item.changes)).toEqual(['trust_deposit_rate'])
    expect((await current('td')).pending_tu_decay_rate).toBe('0.002000000000000000')
  })

  test('keys naming the rate and others set the others and the pending rate', async () => {
    const [item] = await tdUpdate(['network_gas_price', 'tu_decay_rate'], '3000000000000000', {
      pending_tu_decay_rate: '0.003000000000000000',
    })

    expect(Object.keys(item.changes)).toEqual(['network_gas_price', 'pending_tu_decay_rate'])
    expect(item.changes.pending_tu_decay_rate).toBe('0.003000000000000000')
  })

  test('without keys the rate in force is carried and the pending rate comes from the attribute', async () => {
    const [item] = await tdUpdate(undefined, '1000000000000000', { pending_tu_decay_rate: '0.004000000000000000' })

    expect(item.changes.tu_decay_rate).toBe('0.001000000000000000')
    expect(item.changes.pending_tu_decay_rate).toBe('0.004000000000000000')
    expect(item.previous.pending_tu_decay_rate).toBeNull()
    expect((await current('td')).pending_tu_decay_rate).toBe('0.004000000000000000')
  })

  test('close_epoch with applied_tu_decay_rate sets the rate in force and clears the pending rate', async () => {
    await tdUpdate(['tu_decay_rate'], '2000000000000000', { pending_tu_decay_rate: '0.002000000000000000' }, 10)
    const endBlock = txBatch(null, { origin: 'END_BLOCK', txIndex: null, txHash: null, msgIndex: null })
    const event = chainEvent(
      'close_epoch',
      { module: 'td', epoch: '3', applied_tu_decay_rate: '0.002000000000000000' },
      { module: 'td', msgIndex: null, mode: 'EndBlock' }
    )
    const items = await t.db.transaction(async (trx) => {
      await (registry.handler('td/close_epoch') as NonNullable<ReturnType<Registry['handler']>>)(
        handlerCtx(t, trx, 50, T0 + 50n, endBlock, event)
      )
      return t.items.flush(trx)
    })

    expect(items).toHaveLength(1)
    expect(items[0]).toMatchObject({
      origin: 'END_BLOCK',
      entityType: 'MODULE_PARAMS',
      entityKey: 'td',
      msg: null,
      proposalId: null,
    })
    expect(items[0].changes).toEqual({ tu_decay_rate: '0.002000000000000000', pending_tu_decay_rate: null })
    expect(items[0].previous).toEqual({
      tu_decay_rate: '0.001000000000000000',
      pending_tu_decay_rate: '0.002000000000000000',
    })
    expect(items[0].routing.network).toBe(true)
    const after = await current('td')
    expect(after.tu_decay_rate).toBe('0.002000000000000000')
    expect(after.pending_tu_decay_rate).toBeNull()
    expect((await current('td', 49)).tu_decay_rate).toBe('0.001000000000000000')
  })

  test('close_epoch without applied_tu_decay_rate writes no params item', async () => {
    const endBlock = txBatch(null, { origin: 'END_BLOCK', txIndex: null, txHash: null, msgIndex: null })
    const event = chainEvent(
      'close_epoch',
      { module: 'td', epoch: '3', tu_decay_rate: '0.001000000000000000' },
      { module: 'td', msgIndex: null, mode: 'EndBlock' }
    )
    const items = await t.db.transaction(async (trx) => {
      await (registry.handler('td/close_epoch') as NonNullable<ReturnType<Registry['handler']>>)(
        handlerCtx(t, trx, 50, T0 + 50n, endBlock, event)
      )
      return t.items.flush(trx)
    })

    expect(items).toEqual([])
    expect((await current('td', 50)).tu_decay_rate).toBe('0.001000000000000000')
  })
})

describe('the real update events of the 918-block run (L1180, A8)', () => {
  interface Fixture {
    module: string
    height: number
    event_type: string
    attrs: Record<string, string>
    msg: { typeUrl: string; value: Record<string, unknown> }
  }
  const events = JSON.parse(
    readFileSync(path.join(fixtures, 'module_params_events.json'), 'utf8')
      .replaceAll('vs_registration_deposit', 'vs_creation_fee')
      .replaceAll('vsRegistrationDeposit', 'vsCreationFee')
  ) as Fixture[]

  test('five events: vs, td, td, ds, vs', () => {
    expect(events.map((e) => `${e.module}@${e.height}`)).toEqual(['vs@37', 'td@677', 'td@690', 'ds@703', 'vs@884'])
  })

  test('replaying them over the segment 1 genesis ends at the genesis of segment 2', async () => {
    const items: ActivityItem[] = []
    for (const e of events) {
      items.push(
        ...(await update(e.module, { value: e.msg.value, attrs: e.attrs, height: e.height, event: e.event_type }))
      )
    }

    expect(items.map((i) => `${i.entityKey}@${i.height}`)).toEqual(['vs@37', 'td@677', 'td@690', 'ds@703', 'vs@884'])
    // vs 0 -> 5 -> 0, named by keys; the second message leaves the value out
    expect(items[0].changes).toEqual({ vs_creation_fee: '5' })
    expect(items[0].previous).toEqual({ vs_creation_fee: '0' })
    expect(items[4].changes).toEqual({ vs_creation_fee: '0' })
    expect(items[4].previous).toEqual({ vs_creation_fee: '5' })
    // td names max_gas_per_msg_type only: the rate, the epoch length and the rest keep their values
    expect(Object.keys(items[1].changes)).toEqual(['max_gas_per_msg_type'])
    // ds names all nine
    expect(Object.keys(items[3].changes)).toHaveLength(9)
    expect(items[3].changes).toMatchObject({
      validator_node_budget: '1.000000000000000000',
      council_budget: '2.000000000000000000',
      foundation_budget: '3.000000000000000000',
      foundation_account: 'verana136gvnkujxqa06yyj99gereq6c99f3r7t5ezfny',
      unbonding_period: '2419200s',
      bonding_enabled: false,
    })
    expect(items[3].previous.foundation_account).toBe('verana190vt0vxc8c8vj24a7mm3fjsenfu8f5yxr5kgma')

    for (const mod of registry.seedOrder.filter((m) => m.entities.some((e) => e.type === 'MODULE_PARAMS'))) {
      for (const record of await t.db.transaction((trx) => paramRecords(mod, appState2, trx))) {
        expect({ module: record.key, fields: await current(record.key) }).toEqual({
          module: record.key,
          fields: record.fields,
        })
      }
    }
  })
})

describe('the baseline creates the tables of the defs', () => {
  test.each(Object.keys(PARAMS))('module_params_%s', async (mod) => {
    const bare = await openEmptyDb()
    try {
      await applyMigrations(bare.db)
      expect(await bare.db.schema.hasTable(`module_params_${mod}_v`)).toBe(true)
      expect(await bare.db.schema.hasTable(`module_params_${mod}_keys`)).toBe(true)
      const columns = Object.keys(await bare.db(`module_params_${mod}_v`).columnInfo()).sort()
      expect(columns).toEqual(['entry_id', 'valid_from', 'valid_to', ...defOf(mod).fields.map(columnOf)].sort())
    } finally {
      await bare.close()
    }
  })
})
