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
import { depositSums, lastOfCorporation, lastOfParticipation } from '../../helper/m5a2_reads'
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
const P = { vs_id: '7', schema_id: '3', role: 'ISSUER' }
const KEY = '7/3/ISSUER'
const ZERO = '0.000000000000000000'
const BAR = { ecosystem_id: '2', corporation_id: '1' }

const entry = async (ctx: HandlerCtx) => {
  await applyEntryEvent(ctx)
}

const acFx = defineModule({
  name: 'ac',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  handlers: {
    ...participationAcUnit.handlers,
    'ac/start_onboarding': entry,
    'ac/revoke_accreditation': entry,
    'ac/validate_onboarding': () => undefined,
    'ac/credential_issuance': () => undefined,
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

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, int4: 0, bool: false, text: '', 'int8[]': [], 'text[]': [] }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

// Entries 7, 8, 9 of corporation 70, and schema 3 of ecosystem 2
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
const options = {
  registry: registry(),
  items: { corporationOf: async (_db: unknown, a: string) => (a === 'verana1corp' ? '5' : null) },
}
const run = (blocks: ReturnType<typeof emptyBlocks>, app: unknown = {}, chain = 'test-1') =>
  makeApplier(t, new MemorySource(genesisDoc(chain, 1, G_TIME, app), blocks), options as never).run()

const ac = (type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module: 'ac' })
const td = (type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module: 'td' })

const MINT = { amount: '5000000', tu_peg_value: '100.000000000000000000' }
const mint = (tu: string, fiat: string, extra: Record<string, string> = {}) =>
  td('mint_trust_units', { corporation_id: '1', ...P, minted_tu: tu, minted_fiat: fiat, ...MINT, ...extra })
const slash = (tu: string, fiat: string, extra: Record<string, string> = {}) =>
  ac('slash_participation_trust_deposit', {
    ...P,
    corporation_id: '1',
    tu_amount: tu,
    slashed_fiat: fiat,
    exclude: 'false',
    now: '2027-01-01T00:00:00Z',
    ...extra,
  })
const repay = (tu: string, fiat: string, extra: Record<string, string> = {}) =>
  td('repay_slash', { corporation_id: '1', debt_tu: tu, debt_fiat: fiat, now: '2027-01-01T00:00:00Z', ...extra })

const msgOf = (name: string, value: Record<string, unknown> = {}) => ({
  typeUrl: `/verana.${name.startsWith('Msg') ? 'ac' : 'td'}.v1.${name}`,
  value,
  inner: null,
})

const one = (events: ReturnType<typeof vev>[], messages = [] as ReturnType<typeof msgOf>[]) => ({
  txs: [tx(events, {}, messages)],
})

const rowsOf = async (table: string) =>
  (await t.db(table).orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const tdRows = () => rowsOf('trust_deposit_v')
const ptdRows = () => rowsOf('participation_trust_deposit_v')
const barRows = () => rowsOf('ecosystem_bar_v')
const itemsOf = async (type: string) => (await items(t.db)).filter((i) => i.entity_type === type)
const sanctions = async () => (await t.db('td_sanction').orderBy('id')) as Record<string, unknown>[]
const mints = async () => (await t.db('td_mint').orderBy('id')) as Record<string, unknown>[]
const last = <T>(rows: T[]): T => rows[rows.length - 1]

const world = (): ReturnType<typeof emptyBlocks> => emptyBlocks(1, 12, T0)

describe('T3 T4 T6 a mint', () => {
  test('creates the corporation deposit and the participation deposit, adds units and cost, one item each, and writes the mint row', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('0.5', '50')], [msgOf('MsgValidateOnboarding')]))
    blocks[2] = blk(3, at(2), one([mint('0.25', '25')]))
    expect((await run(blocks)).error).toBeNull()
    const [first, second] = (await tdRows()).filter((r) => r.valid_to === null || r.valid_to === '3')
    expect(first).toMatchObject({
      entry_id: '1',
      valid_from: '2',
      tu: '0.500000000000000000',
      slash_count: 0,
      excluded: false,
    })
    expect(second).toMatchObject({ valid_from: '3', tu: '0.750000000000000000', fiat_cost: '75.000000000000000000' })
    const list = await itemsOf('TRUST_DEPOSIT')
    expect(list.map((i) => [i.entity_key, i.event_type, i.height, i.previous])).toEqual([
      ['1', 'mint_trust_units', '2', {}],
      ['1', 'mint_trust_units', '3', { tu: '0.500000000000000000', fiat_cost: '50.000000000000000000' }],
    ])
    expect(list[0].changes).toEqual({
      corporation_id: '1',
      tu: '0.500000000000000000',
      fiat_cost: '50.000000000000000000',
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 0,
      excluded: false,
    })
    expect(list[1].changes).toEqual({ tu: '0.750000000000000000', fiat_cost: '75.000000000000000000' })
    expect((await itemsOf('PARTICIPATION_TRUST_DEPOSIT')).map((i) => [i.entity_key, i.event_type])).toEqual([
      [KEY, 'mint_trust_units'],
      [KEY, 'mint_trust_units'],
    ])
  })

  test('T6 each mint event is a row in processing order with the message of its batch, the ecosystem of the schema and the peg of the event', async () => {
    const blocks = world()
    blocks[1] = blk(
      2,
      at(1),
      one(
        [
          mint('0.5', '50'),
          mint('0.25', '25', { corporation_id: '2', vs_id: '8', role: 'VERIFIER', tu_peg_value: '99.5' }),
        ],
        [msgOf('MsgRecordCredentialIssuance')]
      )
    )
    await run(blocks)
    const rows = await mints()
    expect(rows).toHaveLength(2)
    expect(rows[0]).toMatchObject({
      id: '1',
      height: '2',
      msg: 'MsgRecordCredentialIssuance',
      msg_index: 0,
      corporation_id: '1',
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
      ecosystem_id: '2',
      amount: '5000000',
      minted_tu: '0.5',
      minted_fiat: '50',
      tu_peg_value: '100.000000000000000000',
      accreditation_id: null,
      exchange_id: null,
    })
    expect(rows[1]).toMatchObject({ id: '2', corporation_id: '2', vs_id: '8', role: 'VERIFIER', tu_peg_value: '99.5' })
    expect(rows[0].tx_hash).toBe(rows[1].tx_hash)
    expect(rows[0].time_ns).toBe(at(1).toString())
  })

  test('A13 the closing validation of the batch gives its entry to every mint of the message', async () => {
    const blocks = world()
    blocks[1] = blk(
      2,
      at(1),
      one(
        [mint('0.5', '50'), mint('0.25', '25', { vs_id: '8' }), ac('validate_onboarding', { accreditation_id: '41' })],
        [msgOf('MsgValidateOnboarding')]
      )
    )
    blocks[2] = blk(3, at(2), one([mint('0.1', '10')]))
    await run(blocks)
    expect((await mints()).map((m) => [m.id, m.accreditation_id])).toEqual([
      ['1', '41'],
      ['2', '41'],
      ['3', null],
    ])
  })

  test('A25 a mint whose units round to zero keeps the cost basis and the deposit', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('0.000000000000000000', '0.000000000000000001')]))
    await run(blocks)
    expect(await ptdRows()).toMatchObject([{ tu: ZERO, fiat_cost: '0.000000000000000001', deleted: false }])
    expect(await mints()).toHaveLength(1)
  })
})

describe('T7 S1 S3 S8 an ecosystem slash', () => {
  const setup = (): ReturnType<typeof emptyBlocks> => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    return blocks
  }
  const barAdded = { ...BAR, bar_change: 'added' }

  test('moves units and cost of both deposits, raises the debt and count of the participation only, in the order deposit, corporation, bar', async () => {
    const blocks = setup()
    blocks[2] = blk(
      3,
      at(2),
      one(
        [slash('0.25', '25', { ...barAdded, exclude: 'true' })],
        [msgOf('MsgSlashParticipationTrustDeposit', { corporation: 'verana1corp', percent: '250000000000000000' })]
      )
    )
    expect((await run(blocks)).error).toBeNull()
    expect(last(await ptdRows())).toMatchObject({
      tu: '0.750000000000000000',
      fiat_cost: '75.000000000000000000',
      unrepaid_slash: '0.250000000000000000',
      unrepaid_fiat: '25.000000000000000000',
      slash_count: 1,
      excluded: true,
    })
    expect(last(await tdRows())).toMatchObject({
      tu: '0.750000000000000000',
      fiat_cost: '75.000000000000000000',
      unrepaid_slash: '0',
      slash_count: 0,
      excluded: false,
    })
    const atSlash = (await items(t.db)).filter((i) => i.height === '3')
    expect(atSlash.map((i) => [i.entity_type, i.entity_key])).toEqual([
      ['PARTICIPATION_TRUST_DEPOSIT', KEY],
      ['TRUST_DEPOSIT', '1'],
      ['ECOSYSTEM_BAR', '2/1'],
    ])
    expect(atSlash[0].changes).toEqual({
      tu: '0.750000000000000000',
      fiat_cost: '75.000000000000000000',
      unrepaid_slash: '0.250000000000000000',
      unrepaid_fiat: '25.000000000000000000',
      slash_count: 1,
      excluded: true,
    })
    expect(atSlash[1].changes).toEqual({ tu: '0.750000000000000000', fiat_cost: '75.000000000000000000' })
    expect(atSlash[2].changes).toEqual({
      ecosystem_id: '2',
      corporation_id: '1',
      participations: [{ vs_id: '7', schema_id: '3', role: 'ISSUER' }],
    })
    expect(atSlash[2].previous).toEqual({})
    expect(atSlash[0].corporation_id).toBe('5')
  })

  test('S8 a slash with exclude false keeps an exclusion; S3 a second slash on a barred participation changes no bar and writes no bar item', async () => {
    const blocks = setup()
    blocks[2] = blk(3, at(2), one([slash('0.25', '25', { ...barAdded, exclude: 'true' })]))
    blocks[3] = blk(4, at(3), one([slash('0.25', '25')]))
    await run(blocks)
    expect(last(await ptdRows())).toMatchObject({
      slash_count: 2,
      excluded: true,
      unrepaid_slash: '0.500000000000000000',
    })
    expect(await itemsOf('ECOSYSTEM_BAR')).toHaveLength(1)
    expect(await barRows()).toHaveLength(1)
    expect((await sanctions()).map((s) => [s.kind, s.bar_change, s.exclude])).toEqual([
      ['ECOSYSTEM_SLASH', 'added', true],
      ['ECOSYSTEM_SLASH', null, false],
    ])
  })

  test('S13 the sanction row has the batch of the event, the participation and its ecosystem, and the sums of the deposit row follow it', async () => {
    const blocks = setup()
    blocks[2] = blk(
      3,
      at(2),
      one([slash('0.25', '25', barAdded)], [msgOf('MsgSlashParticipationTrustDeposit', { corporation: 'verana1corp' })])
    )
    blocks[3] = blk(4, at(3), one([slash('0.125', '12.5')]))
    await run(blocks)
    const [first] = await sanctions()
    expect(first).toMatchObject({
      id: '1',
      kind: 'ECOSYSTEM_SLASH',
      origin: 'TX',
      height: '3',
      msg: 'MsgSlashParticipationTrustDeposit',
      msg_type_url: '/verana.ac.v1.MsgSlashParticipationTrustDeposit',
      acting_corporation_id: '5',
      corporation_id: '1',
      vs_id: '7',
      schema_id: '3',
      role: 'ISSUER',
      ecosystem_id: '2',
      exclude: false,
      excluded: null,
      tu_amount: '0.25',
      slashed_fiat: '25',
      debt_tu: null,
      repay_amount: null,
      bar_change: 'added',
    })
    const row = await ptdRows()
    const entryId = Number(row[0].entry_id)
    expect(await depositSums(t.db, entryId, 4)).toEqual({
      slashedTu: '0.375000000000000000',
      slashedFiat: '37.500000000000000000',
      repaidTu: ZERO,
      repaidFiat: ZERO,
    })
    expect(await depositSums(t.db, entryId, 3)).toMatchObject({ slashedTu: '0.250000000000000000' })
    const lastOne = await lastOfParticipation(t.db, { vsId: 7, schemaId: 3, role: 'ISSUER' }, 4)
    expect(lastOne.slashed?.height).toBe(4)
    expect(lastOne.repaid).toBeNull()
  })

  test('S3 the cascade after the slash keeps the slash item first and ends the entry in the revoke item', async () => {
    const blocks = world()
    const start = ac('start_onboarding', { accreditation_id: '9', ...P })
    blocks[1] = blk(2, at(1), one([start, mint('1', '100')]))
    blocks[2] = blk(
      3,
      at(2),
      one([slash('0.25', '25', barAdded), ac('revoke_accreditation', { accreditation_id: '9', ...P })])
    )
    await run(blocks)
    const atSlash = (await itemsOf('PARTICIPATION_TRUST_DEPOSIT')).filter((i) => i.height === '3')
    expect(atSlash.map((i) => i.event_type)).toEqual(['slash_participation_trust_deposit', 'revoke_accreditation'])
    expect(atSlash[1].changes).toEqual({ accreditation_ids: [] })
    expect(last(await ptdRows())).toMatchObject({ deleted: false, slash_count: 1, accreditation_ids: [] })
  })

  test('a slash of a participation without a deposit, or of a corporation without one, stops the indexer', async () => {
    const none = world()
    none[1] = blk(2, at(1), one([slash('0.25', '25')]))
    expect((await run(none)).error).not.toBeNull()
  })
})

describe('S5 S6 S7 repay_slash', () => {
  const barAdded = { ...BAR, bar_change: 'added' }
  const slashed = (): ReturnType<typeof emptyBlocks> => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    blocks[2] = blk(3, at(2), one([slash('0.25', '25', barAdded)]))
    return blocks
  }

  test('S6 the participation form zeroes the debt of the deposit, restores units and cost on both, and clears the bar it was the last of', async () => {
    const blocks = slashed()
    blocks[3] = blk(
      4,
      at(3),
      one([
        repay('0.25', '25', {
          ...P,
          ...BAR,
          bar_change: 'removed',
          repay_amount: '25000',
          funding_account: 'verana1funder',
        }),
      ])
    )
    expect((await run(blocks)).error).toBeNull()
    expect(last(await ptdRows())).toMatchObject({
      tu: '1.000000000000000000',
      fiat_cost: '100.000000000000000000',
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 1,
    })
    expect(last(await tdRows())).toMatchObject({ tu: '1.000000000000000000', fiat_cost: '100.000000000000000000' })
    const atRepay = (await items(t.db)).filter((i) => i.height === '4')
    expect(atRepay.map((i) => i.entity_type)).toEqual(['PARTICIPATION_TRUST_DEPOSIT', 'TRUST_DEPOSIT', 'ECOSYSTEM_BAR'])
    expect(atRepay[1].changes).toEqual({ tu: '1.000000000000000000', fiat_cost: '100.000000000000000000' })
    expect(atRepay[2].changes).toMatchObject({ deleted: true, end_reason: 'CLEARED', deleted_height: '4' })
    expect(Object.keys(atRepay[2].changes as object).sort()).toEqual([
      'deleted',
      'deleted_at',
      'deleted_height',
      'deleted_tx_hash',
      'end_reason',
    ])
    expect(await barRows()).toMatchObject([
      { valid_to: '4', deleted: false },
      {
        valid_from: '4',
        valid_to: null,
        deleted: true,
        end_reason: 'CLEARED',
        participations: [{ vs_id: '7', schema_id: '3', role: 'ISSUER' }],
      },
    ])
    const rows = await sanctions()
    expect(last(rows)).toMatchObject({
      kind: 'REPAYMENT',
      vs_id: '7',
      role: 'ISSUER',
      ecosystem_id: '2',
      debt_tu: '0.25',
      debt_fiat: '25',
      repay_amount: '25000',
      funding_account: 'verana1funder',
      bar_change: 'removed',
    })
    const entryId = Number((await ptdRows())[0].entry_id)
    expect(await depositSums(t.db, entryId, 4)).toMatchObject({
      repaidTu: '0.250000000000000000',
      repaidFiat: '25.000000000000000000',
    })
    expect((await lastOfParticipation(t.db, { vsId: 7, schemaId: 3, role: 'ISSUER' }, 4)).repaid?.height).toBe(4)
    expect((await lastOfCorporation(t.db, 1, 4)).repaid).toBeNull()
  })

  test('S5 S7 the network form zeroes the debt of the corporation only; an event without an amount gives a row with 0', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    blocks[2] = blk(
      3,
      at(2),
      one([
        td('slash_trust_deposit', {
          corporation_id: '1',
          tu_amount: '0.5',
          fiat_amount: '50',
          exclude: 'false',
          now: 'x',
        }),
      ])
    )
    blocks[3] = blk(4, at(3), one([repay('0.5', '50')]))
    await run(blocks)
    expect(last(await tdRows())).toMatchObject({
      tu: '1.000000000000000000',
      fiat_cost: '100.000000000000000000',
      unrepaid_slash: ZERO,
      unrepaid_fiat: ZERO,
      slash_count: 1,
    })
    expect(await ptdRows()).toHaveLength(1)
    expect(await itemsOf('PARTICIPATION_TRUST_DEPOSIT')).toHaveLength(1)
    const rows = await sanctions()
    expect(rows.map((r) => r.kind)).toEqual(['NETWORK_SLASH', 'REPAYMENT'])
    expect(rows[1]).toMatchObject({
      vs_id: null,
      ecosystem_id: null,
      ptd_entry_id: null,
      repay_amount: '0',
      funding_account: null,
    })
    expect((await lastOfCorporation(t.db, 1, 4)).repaid?.height).toBe(4)
  })

  test('a repay of a participation without a deposit stops the indexer', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([repay('1', '1', P)]))
    expect((await run(blocks)).error).not.toBeNull()
  })
})

describe('S4 S9 S10 the network slash', () => {
  test('lowers units and cost, raises the debt and the count, excludes on request, leaves the participation deposits and writes a row with the percent of the message', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    blocks[2] = blk(
      3,
      at(2),
      one(
        [
          td('slash_trust_deposit', {
            corporation_id: '1',
            tu_amount: '0.5',
            fiat_amount: '50',
            exclude: 'true',
            now: 'x',
          }),
        ],
        [
          msgOf('MsgSlashTrustDeposit', {
            signer: 'verana1council',
            corporation_id: 1,
            percent: '0.500000000000000000',
            exclude: true,
          }),
        ]
      )
    )
    blocks[3] = blk(
      4,
      at(3),
      one([
        td('slash_trust_deposit', {
          corporation_id: '1',
          tu_amount: '0.1',
          fiat_amount: '10',
          exclude: 'false',
          now: 'x',
        }),
      ])
    )
    expect((await run(blocks)).error).toBeNull()
    expect(last(await tdRows())).toMatchObject({
      tu: '0.400000000000000000',
      fiat_cost: '40.000000000000000000',
      unrepaid_slash: '0.600000000000000000',
      unrepaid_fiat: '60.000000000000000000',
      slash_count: 2,
      excluded: true,
    })
    expect(last(await ptdRows())).toMatchObject({ tu: '1.000000000000000000', slash_count: 0 })
    const list = (await itemsOf('TRUST_DEPOSIT')).filter((i) => i.event_type === 'slash_trust_deposit')
    expect(list[0].changes).toEqual({
      tu: '0.500000000000000000',
      fiat_cost: '50.000000000000000000',
      unrepaid_slash: '0.500000000000000000',
      unrepaid_fiat: '50.000000000000000000',
      slash_count: 1,
      excluded: true,
    })
    expect(list[1].changes).not.toHaveProperty('excluded')
    const rows = await sanctions()
    expect(rows[0]).toMatchObject({
      kind: 'NETWORK_SLASH',
      corporation_id: '1',
      vs_id: null,
      schema_id: null,
      role: null,
      ecosystem_id: null,
      exclude: true,
      tu_amount: '0.5',
      slashed_fiat: '50',
      msg: 'MsgSlashTrustDeposit',
    })
    expect(rows[0].percent).toBe('0.500000000000000000')
    expect(rows[1].percent).toBeNull()
    expect((await lastOfCorporation(t.db, 1, 4)).slashed?.height).toBe(4)
  })
})

describe('E1 E2 E4 exclusions', () => {
  test('E1 a participation exclusion creates the deposit, takes the owner of the entry without a bar change, and the lift ends an empty deposit in its item', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([ac('set_participation_exclusion', { ...P, excluded: 'true', now: 'x' })]))
    blocks[2] = blk(3, at(2), one([ac('set_participation_exclusion', { ...P, excluded: 'false', now: 'x' })]))
    expect((await run(blocks)).error).toBeNull()
    expect(await ptdRows()).toMatchObject([
      { valid_to: '3', excluded: true, deleted: false },
      { valid_from: '3', excluded: false, deleted: true, end_reason: 'EMPTIED', deleted_height: '3' },
    ])
    const list = await itemsOf('PARTICIPATION_TRUST_DEPOSIT')
    expect(list[0].changes).toMatchObject({ excluded: true, tu: ZERO, accreditation_ids: [] })
    expect(list[1].changes).toMatchObject({ excluded: false, deleted: true, end_reason: 'EMPTIED' })
    expect(await itemsOf('TRUST_DEPOSIT')).toHaveLength(0)
    expect(
      (await sanctions()).map((s) => [s.kind, s.corporation_id, s.excluded, s.ecosystem_id, s.bar_change])
    ).toEqual([
      ['PARTICIPATION_EXCLUSION', '70', true, '2', null],
      ['PARTICIPATION_EXCLUSION', '70', false, '2', null],
    ])
  })

  test('E1 a deposit with a slash count is never emptied by a lift, and a bar change follows the exclusion', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    blocks[2] = blk(
      3,
      at(2),
      one([ac('set_participation_exclusion', { ...P, ...BAR, excluded: 'true', bar_change: 'added', now: 'x' })])
    )
    blocks[3] = blk(
      4,
      at(3),
      one([ac('set_participation_exclusion', { ...P, ...BAR, excluded: 'false', bar_change: 'removed', now: 'x' })])
    )
    await run(blocks)
    expect(last(await ptdRows())).toMatchObject({ excluded: false, deleted: false })
    expect(await barRows()).toHaveLength(2)
    expect(last(await barRows())).toMatchObject({ deleted: true, end_reason: 'CLEARED' })
    const rows = await sanctions()
    expect(rows.map((r) => [r.kind, r.corporation_id, r.bar_change])).toEqual([
      ['PARTICIPATION_EXCLUSION', '1', 'added'],
      ['PARTICIPATION_EXCLUSION', '1', 'removed'],
    ])
  })

  test('E2 a corporation exclusion creates the deposit with its whole state; a lift of an absent deposit stops the indexer', async () => {
    const blocks = world()
    blocks[1] = blk(
      2,
      at(1),
      one([td('set_corporation_exclusion', { corporation_id: '4', excluded: 'true', now: 'x' })])
    )
    blocks[2] = blk(
      3,
      at(2),
      one([td('set_corporation_exclusion', { corporation_id: '4', excluded: 'false', now: 'x' })])
    )
    await run(blocks)
    expect(await tdRows()).toMatchObject([
      { entry_id: '4', valid_to: '3', excluded: true, tu: '0' },
      { entry_id: '4', valid_from: '3', excluded: false },
    ])
    const list = await itemsOf('TRUST_DEPOSIT')
    expect(list[0]).toMatchObject({ entity_key: '4', previous: {} })
    expect(list[0].changes).toMatchObject({ corporation_id: '4', excluded: true, slash_count: 0 })
    expect(list[1].changes).toEqual({ excluded: false })
    expect((await sanctions()).map((s) => [s.kind, s.corporation_id, s.excluded, s.vs_id])).toEqual([
      ['CORPORATION_EXCLUSION', '4', true, null],
      ['CORPORATION_EXCLUSION', '4', false, null],
    ])
  })

  test('E2 a lift of an absent corporation deposit stops the indexer', async () => {
    const none = world()
    none[1] = blk(
      2,
      at(1),
      one([td('set_corporation_exclusion', { corporation_id: '9', excluded: 'false', now: 'x' })])
    )
    expect((await run(none)).error).not.toBeNull()
  })
})

describe('E3 E4 E6 bars', () => {
  const bar = (change: string, vs: string, extra: Record<string, string> = {}) =>
    ac('slash_participation_trust_deposit', {
      ...P,
      vs_id: vs,
      corporation_id: '1',
      tu_amount: '0.01',
      slashed_fiat: '1',
      exclude: 'false',
      ecosystem_id: '2',
      bar_change: change,
      now: 'x',
      ...extra,
    })

  test('the list grows in the order added, shrinks by removal, the bar is cleared with its last one with the list kept, and a new bar is a new row', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100'), mint('1', '100', { vs_id: '8' })]))
    blocks[2] = blk(3, at(2), one([bar('added', '7')]))
    blocks[3] = blk(4, at(3), one([bar('added', '8')]))
    blocks[4] = blk(5, at(4), one([repay('0.01', '1', { ...P, ...BAR, bar_change: 'removed' })]))
    blocks[5] = blk(6, at(5), one([repay('0.01', '1', { ...P, vs_id: '8', ...BAR, bar_change: 'removed' })]))
    blocks[6] = blk(7, at(6), one([bar('added', '8')]))
    expect((await run(blocks)).error).toBeNull()
    const rows = await barRows()
    expect(rows.map((r) => [r.entry_id, r.valid_from, r.deleted, r.end_reason])).toEqual([
      ['1', '3', false, null],
      ['1', '4', false, null],
      ['1', '5', false, null],
      ['1', '6', true, 'CLEARED'],
      ['2', '7', false, null],
    ])
    expect(rows[1].participations).toEqual([
      { vs_id: '7', schema_id: '3', role: 'ISSUER' },
      { vs_id: '8', schema_id: '3', role: 'ISSUER' },
    ])
    expect(rows[2].participations).toEqual([{ vs_id: '8', schema_id: '3', role: 'ISSUER' }])
    expect(rows[3].participations).toEqual([{ vs_id: '8', schema_id: '3', role: 'ISSUER' }])
    expect(rows[3]).toMatchObject({ deleted_height: '6', deleted_at: at(5).toString() })
    expect(await t.db('ecosystem_bar_keys').orderBy('entry_id')).toMatchObject([
      { key: '2/1', entry_id: '1', live: false },
      { key: '2/1', entry_id: '2', live: true },
    ])
    expect(
      (await itemsOf('ECOSYSTEM_BAR')).map((i) => [i.entity_key, Object.keys(i.changes as object).sort()])
    ).toEqual([
      ['2/1', ['corporation_id', 'ecosystem_id', 'participations']],
      ['2/1', ['participations']],
      ['2/1', ['participations']],
      ['2/1', ['deleted', 'deleted_at', 'deleted_height', 'deleted_tx_hash', 'end_reason']],
      ['2/1', ['corporation_id', 'ecosystem_id', 'participations']],
    ])
  })

  test('a removal from a bar that does not list the participation, or from no bar, stops the indexer', async () => {
    const blocks = world()
    blocks[1] = blk(2, at(1), one([mint('1', '100')]))
    blocks[2] = blk(3, at(2), one([repay('0.01', '1', { ...P, ...BAR, bar_change: 'removed' })]))
    expect((await run(blocks)).error).not.toBeNull()
  })
})

describe('T18 E8 genesis and restart', () => {
  const exported = (over: Record<string, unknown> = {}) => ({
    td: {
      trust_deposits: [
        {
          corporation_id: '1',
          tu: '0.500000000000000000',
          fiat_cost: '50.000000000000000000',
          unrepaid_slash: ZERO,
          unrepaid_fiat: ZERO,
          slash_count: 0,
          excluded: false,
        },
        {
          corporation_id: '2',
          tu: ZERO,
          fiat_cost: ZERO,
          unrepaid_slash: '0.100000000000000000',
          unrepaid_fiat: '10.000000000000000000',
          slash_count: 3,
          excluded: true,
        },
      ],
      participation_trust_deposits: [],
      ecosystem_bars: [
        {
          ecosystem_id: '2',
          corporation_id: '2',
          participations: [
            { vs_id: '8', schema_id: '3', role: 'HOLDER' },
            { vs_id: '7', schema_id: '3', role: 'ISSUER' },
          ],
        },
      ],
      ...over,
    },
  })

  test('each deposit and bar of the export is seeded with one GENESIS item of its whole state', async () => {
    await run(emptyBlocks(1, 2, T0), exported())
    const list = await itemsOf('TRUST_DEPOSIT')
    expect(list.map((i) => [i.origin, i.entity_key, i.previous])).toEqual([
      ['GENESIS', '1', {}],
      ['GENESIS', '2', {}],
    ])
    expect(list[1].changes).toEqual({
      corporation_id: '2',
      tu: ZERO,
      fiat_cost: ZERO,
      unrepaid_slash: '0.100000000000000000',
      unrepaid_fiat: '10.000000000000000000',
      slash_count: 3,
      excluded: true,
    })
    const bars = await itemsOf('ECOSYSTEM_BAR')
    expect(bars).toHaveLength(1)
    expect(bars[0]).toMatchObject({ origin: 'GENESIS', entity_key: '2/2' })
    expect(bars[0].changes).toEqual({
      ecosystem_id: '2',
      corporation_id: '2',
      participations: [
        { vs_id: '8', schema_id: '3', role: 'HOLDER' },
        { vs_id: '7', schema_id: '3', role: 'ISSUER' },
      ],
    })
    expect(await tdRows()).toMatchObject([
      { entry_id: '1', tu: '0.500000000000000000' },
      { entry_id: '2', excluded: true, slash_count: 3 },
    ])
  })

  test('the seeded deposit goes on from the export, and a restart leaves an equal one, seeds a changed one and ends an absent bar', async () => {
    await run(emptyBlocks(1, 9, T0), exported())
    const before = (await items(t.db)).length
    const next = exported()
    next.td.trust_deposits[0] = { ...next.td.trust_deposits[0], tu: '0.250000000000000000' }
    next.td.ecosystem_bars = []
    const source = new MemorySource(exportDoc('test-2', 10, at(60), next), emptyBlocks(10, 2, at(61), 'test-2'))
    expect((await makeApplier(t, source, options as never).run()).error).toBeNull()
    const added = (await items(t.db)).slice(before)
    expect(added.filter((i) => i.entity_type === 'TRUST_DEPOSIT').map((i) => [i.origin, i.entity_key])).toEqual([
      ['GENESIS', '1'],
    ])
    const ended = added.filter((i) => i.entity_type === 'ECOSYSTEM_BAR')
    expect(ended).toHaveLength(1)
    expect(ended[0].changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED', deleted_height: '10' })
    expect(last(await barRows())).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED' })
    expect(await tdRows()).toHaveLength(3)
  })
})
