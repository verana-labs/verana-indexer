import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { persistedFields } from '../../../src/core/store/entity_table'
import { defineModule, type EntityDef, type Fields, type HandlerCtx } from '../../../src/core/types'
import { participationAcUnit } from '../../../src/modules/ac/participation'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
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
import { items, makeApplier, openApplierDb } from '../core/apply/helpers'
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
const KEY = '7/3/ISSUER'
const P = { vs_id: '7', schema_id: '3', role: 'ISSUER' }
const ZERO = '0.000000000000000000'

const entry = async (ctx: HandlerCtx) => {
  await applyEntryEvent(ctx)
}

// The ac module as the accreditation unit makes it, down to the deposit side: the entry events only change the lists
const acFx = defineModule({
  name: 'ac',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {
    ...participationAcUnit.handlers,
    'ac/start_onboarding': entry,
    'ac/create_root_accreditation': entry,
    'ac/self_create_accreditation': entry,
    'ac/revoke_accreditation': entry,
    'ac/withdraw_onboarding_request': entry,
    'ac/expire_accreditation': entry,
  },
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
})

// A row with every required column set, empty
function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, int4: 0, bool: false, text: '', 'int8[]': [], 'text[]': [] }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

// The entries and the schema the participations name: owners 70, ecosystem 2
const scaffoldFx = defineModule({
  name: 'vs',
  entities: [VERIFIABLE_SERVICE, CREDENTIAL_SCHEMA],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {},
  seed: () => [
    ...[7, 8, 9].map((id) => ({
      entityType: 'VERIFIABLE_SERVICE',
      key: String(id),
      fields: blankRow(VERIFIABLE_SERVICE, { id, corporation_id: 70 }),
    })),
    {
      entityType: 'CREDENTIAL_SCHEMA',
      key: '3',
      fields: blankRow(CREDENTIAL_SCHEMA, { id: 3, ecosystem_id: 2, root_accreditation_ids: [] }),
    },
  ],
})

const registry = () => buildRegistry([fxCore, scaffoldFx, acFx, tdFx])
const run = (blocks: ReturnType<typeof emptyBlocks>, app: unknown = {}, chain = 'test-1') =>
  makeApplier(t, new MemorySource(genesisDoc(chain, 1, G_TIME, app), blocks), { registry: registry() }).run()

const ac = (type: string, attrs: Record<string, string>, over = {}) => vev(type, attrs, 0, { module: 'ac', ...over })
const td = (type: string, attrs: Record<string, string>, over = {}) => vev(type, attrs, 0, { module: 'td', ...over })

const start = (id: number) => ac('start_onboarding', { accreditation_id: String(id), ...P })
const revoke = (id: number) => ac('revoke_accreditation', { accreditation_id: String(id), ...P })
const mint = (tu: string, fiat: string) =>
  td('mint_trust_units', {
    corporation_id: '1',
    ...P,
    amount: '1',
    minted_tu: tu,
    minted_fiat: fiat,
    tu_peg_value: '100',
  })

const rows = async () =>
  (await t.db('participation_trust_deposit_v').orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const live = async () => (await rows()).filter((r) => r.valid_to === null)
const ptdItems = async () => (await items(t.db)).filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT')

describe('P2 P3 P5 the lists of a deposit', () => {
  test('the first entry creates the deposit with its whole state, the next one adds its id', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1)])] })
    blocks[2] = blk(3, at(2), { txs: [tx([start(2)])] })
    await run(blocks)
    const [row] = await live()
    expect(row).toMatchObject({
      entry_id: '1',
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
      accreditation_ids: ['1', '2'],
      tu: '0',
      slash_count: 0,
      excluded: false,
      deleted: false,
    })
    const list = await ptdItems()
    expect(list.map((i) => [i.event_type, i.entity_key, i.height, i.previous])).toEqual([
      ['start_onboarding', KEY, '2', {}],
      ['start_onboarding', KEY, '3', { accreditation_ids: ['1'] }],
    ])
    expect(list[0].changes).toEqual({
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
      tu: ZERO,
      fiat_cost: ZERO,
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 0,
      excluded: false,
      accreditation_ids: ['1'],
    })
    expect(list[1].changes).toEqual({ accreditation_ids: ['1', '2'] })
  })

  test('a revoke drops its id and keeps a deposit that holds units', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1), mint('0.5', '50')])] })
    blocks[2] = blk(3, at(2), { txs: [tx([revoke(1)])] })
    await run(blocks)
    expect(await live()).toMatchObject([
      { accreditation_ids: [], tu: '0.500000000000000000', fiat_cost: '50.000000000000000000', deleted: false },
    ])
    expect((await ptdItems()).map((i) => i.event_type)).toEqual([
      'start_onboarding',
      'mint_trust_units',
      'revoke_accreditation',
    ])
  })

  test('a listed id is not added twice', async () => {
    const twice = emptyBlocks(1, 3, T0)
    twice[1] = blk(2, at(1), { txs: [tx([start(1), start(1)])] })
    expect((await run(twice)).error).not.toBeNull()
  })

  test('an unlisted id is not dropped', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1), revoke(2)])] })
    expect((await run(blocks)).error).not.toBeNull()
  })
})

describe('P7 P8 P9 P10 the emptied deposit', () => {
  test('the deposit ends with the last revoke, which carries the marker and the hash', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1)])] })
    blocks[2] = blk(3, at(2), { txs: [tx([revoke(1)])] })
    await run(blocks)
    const [row] = await rows().then((r) => r.filter((x) => x.valid_to === null))
    expect(row).toMatchObject({
      deleted: true,
      end_reason: 'EMPTIED',
      deleted_height: '3',
      deleted_at: at(2).toString(),
      deleted_tx_hash: '00'.repeat(32),
      swept_height: null,
    })
    const last = (await ptdItems()).at(-1)
    expect(last?.changes).toMatchObject({
      accreditation_ids: [],
      deleted: true,
      end_reason: 'EMPTIED',
      deleted_height: '3',
      deleted_tx_hash: '00'.repeat(32),
    })
  })

  test('P8 in a batch of two revokes only the last item carries the marker', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1), start(2)])] })
    blocks[2] = blk(3, at(2), { txs: [tx([revoke(1), revoke(2)])] })
    await run(blocks)
    const list = (await ptdItems()).filter((i) => i.height === '3')
    expect(list).toHaveLength(2)
    expect(list[0].changes).toEqual({ accreditation_ids: ['2'] })
    expect(list[1].changes).toMatchObject({ accreditation_ids: [], deleted: true, end_reason: 'EMPTIED' })
  })

  test('P9 a mint after the last revoke in the batch keeps the deposit', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1)])] })
    blocks[2] = blk(3, at(2), { txs: [tx([revoke(1), mint('0.1', '10')])] })
    await run(blocks)
    expect(await live()).toMatchObject([{ deleted: false, accreditation_ids: [], tu: '0.100000000000000000' }])
    const list = await ptdItems()
    expect(list.at(-2)?.changes).toEqual({ accreditation_ids: [] })
    expect(list.at(-1)?.changes).toEqual({ tu: '0.100000000000000000', fiat_cost: '10.000000000000000000' })
  })

  test('P10 a deposit created again after it ended is a new row with a new id; the old row keeps its marker', async () => {
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1)])] })
    blocks[2] = blk(3, at(2), { txs: [tx([revoke(1)])] })
    blocks[3] = blk(4, at(3), { txs: [tx([start(2)])] })
    await run(blocks)
    const all = await live()
    expect(all.map((r) => [r.entry_id, r.deleted, r.end_reason, r.accreditation_ids])).toEqual([
      ['1', true, 'EMPTIED', []],
      ['2', false, null, ['2']],
    ])
    expect(await t.db('participation_trust_deposit_keys').orderBy('entry_id')).toMatchObject([
      { key: KEY, entry_id: '1', live: false },
      { key: KEY, entry_id: '2', live: true },
    ])
    const list = await ptdItems()
    expect(list.map((i) => i.entity_key)).toEqual(list.map(() => KEY))
    expect(list).toHaveLength(3)
    expect(list.at(-1)).toMatchObject({ previous: {}, height: '4' })
    expect((list.at(-1)?.changes as Record<string, unknown>).accreditation_ids).toEqual(['2'])
  })

  test('A13 an entry that ends in the end block empties the deposit with no hash', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1)])] })
    blocks[2] = blk(3, at(2), {
      endBlock: [
        ac(
          'expire_accreditation',
          { accreditation_id: '1', ...P, effective_until: '2027-01-01T00:00:00Z' },
          { msgIndex: null, mode: 'EndBlock' }
        ),
      ],
    })
    await run(blocks)
    const [row] = await live()
    expect(row).toMatchObject({ deleted: true, end_reason: 'EMPTIED', deleted_height: '3', deleted_tx_hash: null })
    const last = (await ptdItems()).at(-1)
    expect(last).toMatchObject({ origin: 'END_BLOCK', event_type: 'expire_accreditation' })
    expect(last?.changes).toMatchObject({ deleted: true, deleted_tx_hash: null })
  })
})

describe('A1 the ledger columns', () => {
  test('a mint creates the deposit and adds units and cost, one item each', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([mint('0.000000500000000000', '0.000050000000000000')])] })
    blocks[2] = blk(3, at(2), { txs: [tx([mint('0.000000000000000001', '1')])] })
    await run(blocks)
    expect(await live()).toMatchObject([
      { tu: '0.000000500000000001', fiat_cost: '1.000050000000000000', accreditation_ids: [], deleted: false },
    ])
    const list = await ptdItems()
    expect(list.map((i) => [i.event_type, i.previous])).toEqual([
      ['mint_trust_units', {}],
      ['mint_trust_units', { tu: '0.000000500000000000', fiat_cost: '0.000050000000000000' }],
    ])
    expect(list[0].changes).toMatchObject({ tu: '0.000000500000000000', fiat_cost: '0.000050000000000000' })
    expect(list[1].changes).toEqual({ tu: '0.000000500000000001', fiat_cost: '1.000050000000000000' })
  })

  test('an exclusion creates the deposit, and lifting it from an empty deposit ends it', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([ac('set_participation_exclusion', { ...P, excluded: 'true' })])] })
    blocks[2] = blk(3, at(2), { txs: [tx([ac('set_participation_exclusion', { ...P, excluded: 'false' })])] })
    await run(blocks)
    expect(await rows()).toMatchObject([
      { valid_from: '2', valid_to: '3', excluded: true, deleted: false },
      { valid_from: '3', valid_to: null, excluded: false, deleted: true, end_reason: 'EMPTIED', deleted_height: '3' },
    ])
    const list = await ptdItems()
    expect(list.map((i) => i.event_type)).toEqual(['set_participation_exclusion', 'set_participation_exclusion'])
    expect(list[0].changes).toMatchObject({ excluded: true, accreditation_ids: [] })
    expect(list[1].changes).toMatchObject({ excluded: false, deleted: true, end_reason: 'EMPTIED' })
  })

  test('a slash moves units and cost into the debt and counts, an exclusion on request; a repay returns them', async () => {
    const slash = ac('slash_participation_trust_deposit', {
      ...P,
      corporation_id: '1',
      tu_amount: '0.25',
      slashed_fiat: '25',
      exclude: 'true',
    })
    const repay = td('repay_slash', { corporation_id: '1', ...P, debt_tu: '0.25', debt_fiat: '25' })
    const blocks = emptyBlocks(1, 6, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([mint('1', '100')])] })
    blocks[2] = blk(3, at(2), { txs: [tx([slash])] })
    blocks[3] = blk(4, at(3), { txs: [tx([repay])] })
    await run(blocks)
    const versions = await rows()
    expect(versions[1]).toMatchObject({
      valid_from: '3',
      tu: '0.750000000000000000',
      fiat_cost: '75.000000000000000000',
      unrepaid_slash: '0.250000000000000000',
      unrepaid_fiat: '25.000000000000000000',
      slash_count: 1,
      excluded: true,
    })
    expect(versions[2]).toMatchObject({
      valid_from: '4',
      tu: '1.000000000000000000',
      fiat_cost: '100.000000000000000000',
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 1,
      excluded: true,
    })
  })

  test('a slash cascade ends in the last revoke with the slashed deposit kept: the debt keeps it', async () => {
    const slash = ac('slash_participation_trust_deposit', {
      ...P,
      corporation_id: '1',
      tu_amount: '1',
      slashed_fiat: '100',
      exclude: 'false',
    })
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([start(1), mint('1', '100')])] })
    blocks[2] = blk(3, at(2), { txs: [tx([slash, revoke(1)])] })
    await run(blocks)
    expect(await live()).toMatchObject([
      { accreditation_ids: [], tu: ZERO, unrepaid_slash: '1.000000000000000000', slash_count: 1, deleted: false },
    ])
  })

  test('the network form of repay_slash changes no deposit', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([mint('1', '100')])] })
    blocks[2] = blk(3, at(2), { txs: [tx([td('repay_slash', { corporation_id: '1', debt_tu: '1', debt_fiat: '1' })])] })
    expect((await run(blocks)).error).toBeNull()
    expect(await rows()).toHaveLength(1)
  })

  test('a slash or a repay of a deposit that does not exist stops the indexer', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), {
      txs: [tx([td('repay_slash', { corporation_id: '1', ...P, debt_tu: '1', debt_fiat: '1' })])],
    })
    expect((await run(blocks)).error).not.toBeNull()
  })
})

describe('P11 genesis', () => {
  const exported = (over: Record<string, unknown>[] = []) => ({
    td: {
      participation_trust_deposits: [
        {
          vs_id: '7',
          schema_id: '3',
          role: 'ISSUER',
          tu: '0.500000000000000000',
          fiat_cost: '50.000000000000000000',
          unrepaid_slash: ZERO,
          unrepaid_fiat: ZERO,
          slash_count: 2,
          excluded: false,
          accreditation_ids: ['4', '9'],
        },
        {
          vs_id: '8',
          schema_id: '3',
          role: 'HOLDER',
          tu: ZERO,
          fiat_cost: ZERO,
          unrepaid_slash: ZERO,
          unrepaid_fiat: ZERO,
          slash_count: 0,
          excluded: true,
          accreditation_ids: [],
        },
        ...over,
      ],
    },
  })

  test('one GENESIS item per deposit with its whole state, the ledger included', async () => {
    await run(emptyBlocks(1, 2, T0), exported())
    const list = await ptdItems()
    expect(list.map((i) => [i.origin, i.entity_key, i.previous])).toEqual([
      ['GENESIS', '7/3/ISSUER', {}],
      ['GENESIS', '8/3/HOLDER', {}],
    ])
    expect(list[0].changes).toEqual({
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
      tu: '0.500000000000000000',
      fiat_cost: '50.000000000000000000',
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 2,
      excluded: false,
      accreditation_ids: ['4', '9'],
    })
    expect(await live()).toMatchObject([
      { accreditation_ids: ['4', '9'], slash_count: 2, tu: '0.500000000000000000' },
      { role: 'HOLDER', excluded: true, accreditation_ids: [] },
    ])
  })

  test('a deposit that the export lacks ends GENESIS_REMOVED, one that changed is seeded again, an equal one is left', async () => {
    await run(emptyBlocks(1, 9, T0), exported())
    const before = (await items(t.db)).length
    const next = exported()
    next.td.participation_trust_deposits.pop()
    next.td.participation_trust_deposits[0] = { ...next.td.participation_trust_deposits[0], tu: '0.250000000000000000' }
    next.td.participation_trust_deposits.push({
      vs_id: '9',
      schema_id: '3',
      role: 'VERIFIER',
      tu: ZERO,
      fiat_cost: ZERO,
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 0,
      excluded: false,
      accreditation_ids: ['12'],
    })
    const source = new MemorySource(exportDoc('test-2', 10, at(60), next), emptyBlocks(10, 2, at(61), 'test-2'))
    expect((await makeApplier(t, source, { registry: registry() }).run()).error).toBeNull()
    const added = (await items(t.db)).slice(before).filter((i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT')
    expect(added.map((i) => [i.origin, i.entity_key])).toEqual([
      ['GENESIS', '7/3/ISSUER'],
      ['GENESIS', '9/3/VERIFIER'],
      ['GENESIS', '8/3/HOLDER'],
    ])
    expect(added[0].changes).toMatchObject({
      tu: '0.250000000000000000',
      accreditation_ids: ['4', '9'],
      slash_count: 2,
    })
    expect(added[2].changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED', deleted_height: '10' })
  })
})
