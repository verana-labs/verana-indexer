import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { EntityMetricWriter } from '../../../src/core/metrics/metric_writer'
import { buildRegistry } from '../../../src/core/registry'
import { persistedFields } from '../../../src/core/store/entity_table'
import { defineModule, type EntityDef, type Fields, type HandlerCtx } from '../../../src/core/types'
import { participationAcUnit } from '../../../src/modules/ac/participation'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import {
  knownParticipationKeyIds,
  PARTICIPATION_KEY_KIND,
  participationKeyIds,
} from '../../../src/modules/stats/participation_key'
import { ECOSYSTEM_BAR } from '../../../src/modules/td/bars'
import { applyEntryEvent } from '../../../src/modules/td/entries'
import { ledgerUnit } from '../../../src/modules/td/ledger'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { sanctionUnit } from '../../../src/modules/td/sanctions'
import { TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import {
  blk,
  emptyBlocks,
  exportDoc,
  genesisDoc,
  MemorySource,
  SEC,
  T0,
  tx,
  vev,
} from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { makeApplier, openApplierDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openApplierDb()
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const P = { vs_id: '7', schema_id: '3', role: 'ISSUER' }
const Q = { vs_id: '8', schema_id: '3', role: 'HOLDER' }
const ZERO = '0.000000000000000000'
const SCALE = BigInt(10) ** BigInt(18)

const entry = async (ctx: HandlerCtx) => {
  await applyEntryEvent(ctx)
}

const acFx = defineModule({
  name: 'ac',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: { ...participationAcUnit.handlers, 'ac/start_onboarding': entry, 'ac/revoke_accreditation': entry },
})

const tdFx = defineModule({
  name: 'td',
  entities: [PARTICIPATION_TRUST_DEPOSIT, TRUST_DEPOSIT, ECOSYSTEM_BAR],
  seedAfter: ['vs'],
  skips: [],
  ticks: [],
  handlers: { ...ledgerUnit.handlers, ...sanctionUnit.handlers },
  seed: async (appState, ctx) => [
    ...((await ledgerUnit.seed?.(appState, ctx)) ?? []),
    ...((await sanctionUnit.seed?.(appState, ctx)) ?? []),
  ],
  seedEffects: ledgerUnit.seedEffects,
})

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, int4: 0, bool: false, text: '', 'int8[]': [], 'text[]': [] }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

// Entries 7, 8 of corporation 70 and 9 of corporation 71; schemas 3 and 4 of ecosystems 2 and 5
const OWNER: Record<number, number> = { 7: 70, 8: 70, 9: 71 }
const ECOSYSTEM: Record<number, number> = { 3: 2, 4: 5 }
const scaffoldFx = defineModule({
  name: 'vs',
  entities: [VERIFIABLE_SERVICE, CREDENTIAL_SCHEMA],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {},
  seed: () => [
    ...Object.entries(OWNER).map(([id, corporation]) => ({
      entityType: 'VERIFIABLE_SERVICE',
      key: id,
      fields: blankRow(VERIFIABLE_SERVICE, { id: Number(id), corporation_id: corporation }),
    })),
    ...Object.entries(ECOSYSTEM).map(([id, ecosystem]) => ({
      entityType: 'CREDENTIAL_SCHEMA',
      key: id,
      fields: blankRow(CREDENTIAL_SCHEMA, { id: Number(id), ecosystem_id: ecosystem, root_accreditation_ids: [] }),
    })),
  ],
})

const options = {
  registry: buildRegistry([fxCore, scaffoldFx, acFx, tdFx]),
  items: { corporationOf: async () => '5' },
}
const run = (blocks: ReturnType<typeof emptyBlocks>, app: unknown = {}, chain = 'test-1') =>
  makeApplier(t, new MemorySource(genesisDoc(chain, 1, G_TIME, app), blocks), options as never).run()

const ac = (type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module: 'ac' })
const td = (type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module: 'td' })
const MINT = { amount: '5000000', tu_peg_value: '100.000000000000000000' }
const mint = (p: Record<string, string>, tu: string, fiat: string) =>
  td('mint_trust_units', { corporation_id: '1', ...p, minted_tu: tu, minted_fiat: fiat, ...MINT })
const slash = (p: Record<string, string>, tu: string, fiat: string) =>
  ac('slash_participation_trust_deposit', {
    ...p,
    corporation_id: '1',
    tu_amount: tu,
    slashed_fiat: fiat,
    exclude: 'false',
    now: '2027-01-01T00:00:00Z',
  })
const repay = (p: Record<string, string>, tu: string, fiat: string) =>
  td('repay_slash', { corporation_id: '1', ...p, debt_tu: tu, debt_fiat: fiat, now: '2027-01-01T00:00:00Z' })
const exclusion = (p: Record<string, string>, excluded: boolean) =>
  ac('set_participation_exclusion', { ...p, excluded: String(excluded), now: 'x' })

const msgOf = (name: string, value: Record<string, unknown> = {}) => ({
  typeUrl: `/verana.${name.startsWith('Msg') ? 'ac' : 'td'}.v1.${name}`,
  value,
  inner: null,
})
const one = (events: ReturnType<typeof vev>[], messages = [] as ReturnType<typeof msgOf>[]) => ({
  txs: [tx(events, {}, messages)],
})
const world = (n = 12): ReturnType<typeof emptyBlocks> => emptyBlocks(1, n, T0)

const scaled = (text: string): bigint => {
  const [whole, fraction = ''] = text.split('.')
  return BigInt(whole) * SCALE + BigInt(fraction.padEnd(18, '0'))
}

const metrics = new EntityMetricWriter()
const read = (kind: string, id: number, metric: string, height: number) =>
  metrics.read(t.db, { kind, id, metric }, height)

// Sum of `tu` of the live deposits by scope, from the version rows as of `height`
async function liveSums(height: number) {
  const rows = (await t
    .db('participation_trust_deposit_v')
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .where('deleted', false)
    .select('vs_id', 'schema_id', 'role', t.db.raw('tu::text AS tu'))) as Record<string, string>[]
  const sums = new Map<string, bigint>()
  const add = (kind: string, id: number, tu: bigint) => {
    sums.set(`${kind}/${id}`, (sums.get(`${kind}/${id}`) ?? BigInt(0)) + tu)
  }
  for (const r of rows) {
    const tu = scaled(r.tu)
    add('CREDENTIAL_SCHEMA', Number(r.schema_id), tu)
    add('ECOSYSTEM', ECOSYSTEM[Number(r.schema_id)], tu)
    add('CORPORATION', OWNER[Number(r.vs_id)], tu)
    add('VERIFIABLE_SERVICE', Number(r.vs_id), tu)
    add('GLOBAL', 0, tu)
  }
  return sums
}

const SCOPES: [string, number][] = [
  ['CREDENTIAL_SCHEMA', 3],
  ['CREDENTIAL_SCHEMA', 4],
  ['ECOSYSTEM', 2],
  ['ECOSYSTEM', 5],
  ['CORPORATION', 70],
  ['CORPORATION', 71],
  ['VERIFIABLE_SERVICE', 7],
  ['VERIFIABLE_SERVICE', 8],
  ['VERIFIABLE_SERVICE', 9],
  ['GLOBAL', 0],
]

// The `tu` metric of every scope at every height equals the sum of the live deposits
async function expectTuAtEveryHeight(last: number): Promise<void> {
  for (let h = 1; h <= last; h++) {
    const sums = await liveSums(h)
    for (const [kind, id] of SCOPES)
      expect({ h, kind, id, tu: await read(kind, id, 'tu', h) }).toEqual({
        h,
        kind,
        id,
        tu: sums.get(`${kind}/${id}`) ?? BigInt(0),
      })
  }
}

describe('tu of the participation scopes follows the deposit ledger', () => {
  test('mints, a slash, a participation repay and a second key: every scope equals the live sum at every height', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint(P, '1', '100')], [msgOf('MsgValidateOnboarding')]))
    blocks[2] = blk(3, at(2), one([mint(Q, '0.5', '50')]))
    blocks[3] = blk(4, at(3), one([mint({ vs_id: '9', schema_id: '4', role: 'ISSUER' }, '2.25', '225')]))
    blocks[4] = blk(5, at(4), one([slash(P, '0.25', '25')], [msgOf('MsgSlashParticipationTrustDeposit')]))
    blocks[5] = blk(6, at(5), one([mint(P, '0.125', '12.5')]))
    blocks[6] = blk(7, at(6), one([repay(P, '0.25', '25')]))
    expect((await run(blocks)).error).toBeNull()
    await expectTuAtEveryHeight(8)
    expect(await read('GLOBAL', 0, 'tu', 8)).toBe(scaled('1.125') + scaled('0.5') + scaled('2.25') - BigInt(0))
    expect(await read('ECOSYSTEM', 2, 'tu', 8)).toBe(scaled('1.625'))
    expect(await read('ECOSYSTEM', 5, 'tu', 8)).toBe(scaled('2.25'))
    expect(await read('CORPORATION', 70, 'tu', 8)).toBe(scaled('1.625'))
  })

  test('a participation key reads its own tu and slash events, kept under one id for the key', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint(P, '1', '100')]))
    blocks[2] = blk(3, at(2), one([mint(Q, '0.5', '50')]))
    blocks[3] = blk(4, at(3), one([slash(P, '0.25', '25')]))
    blocks[4] = blk(5, at(4), one([slash(P, '0.25', '25')]))
    blocks[5] = blk(6, at(5), one([slash(Q, '0.125', '12.5')]))
    expect((await run(blocks)).error).toBeNull()
    const ids = await knownParticipationKeyIds(t.db, [
      { vsId: 7, schemaId: 3, role: 'ISSUER' },
      { vsId: 8, schemaId: 3, role: 'HOLDER' },
      { vsId: 9, schemaId: 3, role: 'ISSUER' },
    ])
    expect([...ids.entries()]).toEqual([
      ['7/3/ISSUER', 1],
      ['8/3/HOLDER', 2],
    ])
    expect(await read(PARTICIPATION_KEY_KIND, 1, 'tu', 8)).toBe(scaled('0.5'))
    expect(await read(PARTICIPATION_KEY_KIND, 2, 'tu', 8)).toBe(scaled('0.375'))
    for (const [h, expected] of [
      [2, 0],
      [3, 0],
      [4, 1],
      [5, 2],
    ])
      expect(await read(PARTICIPATION_KEY_KIND, 1, 'ecosystem_slash_events', h)).toBe(BigInt(expected))
    expect(await read(PARTICIPATION_KEY_KIND, 2, 'ecosystem_slash_events', 8)).toBe(BigInt(1))
    // the six scopes count the same events
    for (const [kind, id] of [
      ['CREDENTIAL_SCHEMA', 3],
      ['ECOSYSTEM', 2],
      ['CORPORATION', 70],
      ['GLOBAL', 0],
    ] as [string, number][])
      expect(await read(kind, id, 'ecosystem_slash_events', 8)).toBe(BigInt(3))
    expect(await read('VERIFIABLE_SERVICE', 7, 'ecosystem_slash_events', 8)).toBe(BigInt(2))
  })

  test('a deposit that ends and starts again is two rows of one key, and the key has one id', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([exclusion(P, true)]))
    blocks[2] = blk(3, at(2), one([exclusion(P, false)]))
    blocks[3] = blk(4, at(3), one([exclusion(P, true)]))
    expect((await run(blocks)).error).toBeNull()
    const rows = await t.db('participation_trust_deposit_keys').where('key', '7/3/ISSUER').select('entry_id')
    expect(rows).toHaveLength(2)
    await t.db.transaction(async (trx) => {
      const refs = [
        { vsId: 7, schemaId: 3, role: 'ISSUER' },
        { vsId: 8, schemaId: 3, role: 'HOLDER' },
        { vsId: 7, schemaId: 3, role: 'ISSUER' },
      ]
      const first = await participationKeyIds(trx, refs)
      expect([...first.entries()]).toEqual([
        ['7/3/ISSUER', 1],
        ['8/3/HOLDER', 2],
      ])
      expect([
        ...(await participationKeyIds(trx, [refs[1], refs[0], { vsId: 9, schemaId: 4, role: 'ISSUER' }])).entries(),
      ]).toEqual([
        ['8/3/HOLDER', 2],
        ['7/3/ISSUER', 1],
        ['9/4/ISSUER', 3],
      ])
    })
  })

  test('the slash of a participation counts once per event, and a minted amount of zero writes no row', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint(P, '1', '100')]))
    blocks[2] = blk(3, at(2), one([mint(P, '0', '0')]))
    blocks[3] = blk(4, at(3), one([slash(P, '0.5', '50')]))
    expect((await run(blocks)).error).toBeNull()
    const rows = (await t.db('entity_metric_changes').where({ kind: 'GLOBAL', metric: 'tu' }).orderBy('height')) as {
      height: string
      value: string
    }[]
    expect(rows.map((r) => [r.height, r.value])).toEqual([
      ['2', scaled('1').toString()],
      ['4', scaled('0.5').toString()],
    ])
  })
})

describe('tu of a genesis seed and a restart', () => {
  const deposit = (p: Record<string, string>, tu: string, over: Record<string, unknown> = {}) => ({
    ...p,
    tu,
    fiat_cost: '10.000000000000000000',
    unrepaid_slash: ZERO,
    unrepaid_fiat: ZERO,
    slash_count: 2,
    excluded: false,
    accreditation_ids: [],
    ...over,
  })
  const exported = (list: ReturnType<typeof deposit>[]) => ({
    td: { trust_deposits: [], participation_trust_deposits: list, ecosystem_bars: [] },
  })

  test('the seeded deposits give their units at the initial height and no slash event', async () => {
    const app = exported([
      deposit(P, '1.500000000000000000'),
      deposit(Q, '0.250000000000000000'),
      deposit({ vs_id: '9', schema_id: '4', role: 'ISSUER' }, '3.000000000000000000'),
    ])
    expect((await run(emptyBlocks(1, 3, T0), app)).error).toBeNull()
    expect(await read('GLOBAL', 0, 'tu', 1)).toBe(scaled('4.75'))
    expect(await read('ECOSYSTEM', 2, 'tu', 1)).toBe(scaled('1.75'))
    expect(await read('CORPORATION', 71, 'tu', 1)).toBe(scaled('3'))
    expect(await read(PARTICIPATION_KEY_KIND, 1, 'tu', 1)).toBe(scaled('1.5'))
    expect(await read('GLOBAL', 0, 'ecosystem_slash_events', 3)).toBe(BigInt(0))
    await expectTuAtEveryHeight(3)
  })

  test('a restart writes the change of a deposit that differs, the whole of a new one and the negative of one dropped', async () => {
    const first = exported([deposit(P, '1.500000000000000000'), deposit(Q, '0.250000000000000000')])
    expect((await run(emptyBlocks(1, 9, T0), first)).error).toBeNull()
    const next = exported([
      deposit(P, '1.000000000000000000'),
      deposit({ vs_id: '9', schema_id: '4', role: 'ISSUER' }, '2.000000000000000000'),
    ])
    const source = new MemorySource(exportDoc('test-2', 10, at(60), next), emptyBlocks(10, 2, at(61), 'test-2'))
    expect((await makeApplier(t, source, options as never).run()).error).toBeNull()
    expect(await read('GLOBAL', 0, 'tu', 3)).toBe(scaled('1.75'))
    expect(await read('GLOBAL', 0, 'tu', 10)).toBe(scaled('3'))
    expect(await read(PARTICIPATION_KEY_KIND, 1, 'tu', 10)).toBe(scaled('1'))
    expect(await read(PARTICIPATION_KEY_KIND, 2, 'tu', 10)).toBe(BigInt(0))
    expect(await read('VERIFIABLE_SERVICE', 8, 'tu', 10)).toBe(BigInt(0))
    expect(await read('CORPORATION', 71, 'tu', 10)).toBe(scaled('2'))
    expect(await read('ECOSYSTEM', 5, 'tu', 10)).toBe(scaled('2'))
    // the live deposits at the initial height are the ones the export carries
    const sums = await liveSums(10)
    for (const [kind, id] of SCOPES) expect(await read(kind, id, 'tu', 10)).toBe(sums.get(`${kind}/${id}`) ?? BigInt(0))
  })

  test('a restart with an equal export writes no metric row', async () => {
    const same = exported([deposit(P, '1.500000000000000000')])
    expect((await run(emptyBlocks(1, 9, T0), same)).error).toBeNull()
    const before = Number(((await t.db('entity_metric_changes').count('* as n').first()) as { n: string }).n)
    const source = new MemorySource(exportDoc('test-2', 10, at(60), same), emptyBlocks(10, 2, at(61), 'test-2'))
    expect((await makeApplier(t, source, options as never).run()).error).toBeNull()
    expect(Number(((await t.db('entity_metric_changes').count('* as n').first()) as { n: string }).n)).toBe(before)
  })
})
