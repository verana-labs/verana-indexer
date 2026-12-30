import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { writeEntity } from '../../../src/core/activity/write_entity'
import { encoders } from '../../../src/core/encode'
import type { ChainEvent, EntityDef, Fields } from '../../../src/core/types'
import { derived } from '../../../src/modules/_fields'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { applyBarChange, barKey, ECOSYSTEM_BAR, entryOf } from '../../../src/modules/td/bars'
import { epochFields } from '../../../src/modules/td/closes'
import { buildEpochDef, EPOCH, type EpochExtension, epochExtras } from '../../../src/modules/td/epoch'
import { type EpochState, epochStateAt, firstEpochState, setEpochState } from '../../../src/modules/td/epoch_state'
import { insertMint, MINT_TABLE, mintLinksOfBatch, resolveMintLinks } from '../../../src/modules/td/mints'
import { TD_PARAMS_ENTITY } from '../../../src/modules/td/params'
import { genesisRateAt, repayAmountAt } from '../../../src/modules/td/repay'
import { insertSanction, type SanctionInput } from '../../../src/modules/td/sanction_rows'
import { emptyTrustDepositFields, TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { EXCHANGE_RATE } from '../../../src/modules/xr/entities'
import { SEC, T0 } from '../../fixtures/core/apply/blocks'
import { depositSums, foldCloses, lastOfCorporation, lastOfParticipation } from '../../helper/m5a2_reads'
import { blockCtx, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC

const state = (over: Partial<EpochState> = {}): EpochState => ({
  height: 1,
  timeNs: at(0),
  kind: 'GENESIS',
  peg: '100.000000000000000000',
  gas: '0.250000000000000000',
  epochOrigin: 1000n,
  lastClosedEpoch: null,
  pegEpoch: null,
  pegHeight: 1,
  pegTimeNs: at(0),
  ...over,
})

const close = (epoch: number, peg: string, extra: Record<string, string> = {}): ChainEvent => ({
  type: 'close_epoch',
  attrs: {
    epoch: String(epoch),
    tu_peg_value: peg,
    tu_decay_rate: '0.001000000000000000',
    network_gas_price_native: '0.250000000000000000',
    ...extra,
  },
  msgIndex: null,
  mode: 'EndBlock',
  module: 'td',
  seq: epoch,
})

describe('the epoch state by block', () => {
  test('the state in force is the row with the highest height at or below the block, none before the first', async () => {
    await t.db.transaction(async (trx) => {
      await setEpochState(trx, state())
      await setEpochState(
        trx,
        state({ height: 59, timeNs: at(59), kind: 'CLOSE', peg: '99.9', lastClosedEpoch: 0, pegEpoch: 0 })
      )
    })
    expect(await epochStateAt(t.db, 0)).toBeNull()
    expect((await epochStateAt(t.db, 1))?.peg).toBe('100.000000000000000000')
    expect((await epochStateAt(t.db, 58))?.lastClosedEpoch).toBeNull()
    const closed = await epochStateAt(t.db, 59)
    expect(closed).toMatchObject({
      kind: 'CLOSE',
      peg: '99.900000000000000000',
      lastClosedEpoch: 0,
      pegEpoch: 0,
      epochOrigin: 1000n,
    })
    expect((await epochStateAt(t.db, 5000))?.height).toBe(59)
    expect((await epochStateAt(t.db, 100))?.peg).toBe('99.900000000000000000')
    expect((await firstEpochState(t.db))?.kind).toBe('GENESIS')
  })

  test('A5 a block that closes several epochs leaves one row, the last close', async () => {
    const first = state({ lastClosedEpoch: 18, height: 100, timeNs: at(100), pegHeight: 100, pegTimeNs: at(100) })
    await t.db.transaction(async (trx) => {
      await setEpochState(trx, first)
      const { states, last } = foldCloses(
        first,
        [close(19, '99.9'), close(20, '99.8'), close(21, '99.7')],
        1140,
        at(1140)
      )
      expect(states).toHaveLength(3)
      for (const s of states) await setEpochState(trx, s)
      expect(last.lastClosedEpoch).toBe(21)
    })
    expect(await t.db('td_epoch_state').count('* as n').first()).toEqual({ n: '2' })
    expect(await epochStateAt(t.db, 1140)).toMatchObject({
      lastClosedEpoch: 21,
      peg: '99.700000000000000000',
      pegEpoch: 21,
      pegHeight: 1140,
    })
    expect((await epochStateAt(t.db, 1139))?.lastClosedEpoch).toBe(18)
  })
})

describe('the Epoch row and its item', () => {
  test('P1 epoch 0 is a row of its own: the item carries the whole row, previous is empty, the scope is the network', async () => {
    const written = await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(
        t,
        trx,
        59,
        at(59),
        txBatch(null, { origin: 'END_BLOCK', txHash: null, msgIndex: null, ante: false }),
        close(0, '99.9')
      )
      const entry = await t.store.newEntry(trx, EPOCH, '0')
      const out = await writeEntity(ctx, EPOCH, entry, '0', epochFields(close(0, '99.9'), 59, at(59)))
      await t.items.flush(trx)
      return { entry, out }
    })
    expect(written.entry).toBe(0)
    expect(written.out.item).toMatchObject({ entityType: 'EPOCH', entityKey: '0', previous: {} })
    expect(written.out.item.routing.network).toBe(true)
    expect(Object.keys(written.out.item.changes)).toEqual([
      'epoch',
      'closed_height',
      'closed_at',
      'tu_peg_value',
      'tu_decay_rate',
      'applied_tu_decay_rate',
      'network_gas_price_native',
      'network_gas_price_native_target',
      'network_gas_price_error',
      'payout_error',
    ])
    expect(written.out.item.changes).toMatchObject({
      epoch: '0',
      closed_height: '59',
      tu_peg_value: '99.900000000000000000',
      applied_tu_decay_rate: null,
      payout_error: null,
    })
    const stored = await t.store.get(t.db, EPOCH, 0, 59)
    expect(stored?.fields).toMatchObject({
      epoch: 0n,
      closed_height: 59n,
      applied_tu_decay_rate: null,
      network_gas_price_error: null,
    })
  })

  test('several closes in a block are rows of their own with the same closed_height, in event order', async () => {
    await t.db.transaction(async (trx) => {
      for (const n of [19, 20, 21]) {
        const event = close(n, `99.${n}`)
        const ctx = handlerCtx(
          t,
          trx,
          1140,
          at(1140),
          txBatch(null, { origin: 'END_BLOCK', txHash: null, msgIndex: null }),
          event
        )
        const entry = await t.store.newEntry(trx, EPOCH, String(n))
        await writeEntity(ctx, EPOCH, entry, String(n), epochFields(event, 1140, at(1140)))
      }
      const items = await t.items.flush(trx)
      expect(items.map((i) => i.entityKey)).toEqual(['19', '20', '21'])
    })
    const rows = await t.store.list(t.db, EPOCH, {}, 1140, { limit: 10 })
    expect(rows.map((r) => [r.entryId, r.fields.closed_height])).toEqual([
      [19, 1140n],
      [20, 1140n],
      [21, 1140n],
    ])
  })

  test('a stand-in ds extension joins its values onto the epochs of a page', async () => {
    const payout: EpochExtension = {
      fields: [derived('payout_status', 'ds close_epoch')],
      statuses: ['PAID'],
      join: async (_db, epochs) => new Map(epochs.map((e) => [e, { payout_status: e % 2 === 0 ? 'PAID' : 'FAILED' }])),
    }
    expect(buildEpochDef(payout).fields.some((f) => f.name === 'payout_status')).toBe(true)
    expect([...(await epochExtras(t.db, [3, 4], 10, payout))]).toEqual([
      [3, { payout_status: 'FAILED' }],
      [4, { payout_status: 'PAID' }],
    ])
    // the ds side of the app has no payout for them
    expect([...(await epochExtras(t.db, [3, 4], 10))]).toEqual([
      [3, { payout_status: 'FAILED' }],
      [4, { payout_status: 'FAILED' }],
    ])
    expect((await epochExtras(t.db, [], 10, payout)).size).toBe(0)
  })
})

describe('the TrustDeposit and EcosystemBar rows', () => {
  const vs = (id: number, corporation: number): Fields => ({
    id,
    corporation_id: corporation,
    vid: `did:web:e${id}`,
    vs_account: '',
    msg_types: [],
    period: null,
    spend_limit: [],
    fee_spend_limit: [],
    created: T0,
    modified: T0,
  })
  const ecosystem = (id: number, vsId: number): Fields => ({
    id,
    vs_id: vsId,
    created: T0,
    archived: false,
    language: 'en',
    active_version: 1,
    acceptance_deadline: null,
    archived_at: null,
    creation_fee: null,
    modified: T0,
  })

  beforeEach(async () => {
    await t.close()
    t = await openTestDb({}, [VERIFIABLE_SERVICE, ECOSYSTEM])
    await t.db.transaction(async (trx) => {
      await t.store.newEntry(trx, VERIFIABLE_SERVICE, '7')
      await t.store.write(trx, VERIFIABLE_SERVICE, 7, 1, vs(7, 3))
      await t.store.newEntry(trx, ECOSYSTEM, '13')
      await t.store.write(trx, ECOSYSTEM, 13, 1, ecosystem(13, 7))
    })
  })

  const batch = txBatch(null)
  const mint = (): ChainEvent => ({
    type: 'mint_trust_units',
    attrs: {},
    msgIndex: 0,
    mode: null,
    module: 'td',
    seq: 0,
  })

  test('T3 a deposit is the corporation id, item routes to every entry of the corporation, and the zero ledger starts it', async () => {
    const item = await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 5, at(5), batch, mint())
      const entry = await t.store.newEntry(trx, TRUST_DEPOSIT, '24')
      const out = await writeEntity(ctx, TRUST_DEPOSIT, entry, '24', {
        ...emptyTrustDepositFields(24),
        tu: '0.5',
        fiat_cost: '50',
      })
      return out.item
    })
    expect(item).toMatchObject({ entityType: 'TRUST_DEPOSIT', entityKey: '24', previous: {} })
    expect(item.routing).toMatchObject({ corporationIds: [24], corpAll: true, vsIds: [], network: false })
    expect(item.changes).toMatchObject({
      corporation_id: '24',
      tu: '0.500000000000000000',
      slash_count: 0,
      excluded: false,
    })
    expect((await t.store.get(t.db, TRUST_DEPOSIT, 24, 5))?.fields).toMatchObject({ tu: '0.5' })
    expect(await t.store.liveKey(t.db, TRUST_DEPOSIT, '24')).toBe(24)
  })

  test('E3 a bar routes to the ecosystem entry and every entry of the corporation, ends CLEARED with its list, and a new bar is a new row', async () => {
    const holder = entryOf({ vsId: 119, schemaId: 23, role: 'HOLDER' })
    const key = barKey(13, 39)
    const first = await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 10, at(10), batch, mint())
      const entry = await t.store.newEntry(trx, ECOSYSTEM_BAR, key)
      const list = applyBarChange([], 'added', holder)
      const out = await writeEntity(ctx, ECOSYSTEM_BAR, entry, key, {
        ecosystem_id: 13,
        corporation_id: 39,
        participations: list,
      })
      return { entry, item: out.item }
    })
    expect(first.item.routing).toMatchObject({ vsIds: [7], corporationIds: [39], corpAll: true })
    expect(first.item.changes.participations).toEqual([{ vs_id: '119', schema_id: '23', role: 'HOLDER' }])

    const cleared = await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 20, at(20), batch, mint())
      return writeEntity(ctx, ECOSYSTEM_BAR, first.entry, key, {
        deleted: true,
        deleted_at: at(20),
        deleted_height: 20,
        end_reason: 'CLEARED',
        deleted_tx_hash: 'D3A1',
      })
    })
    expect(cleared.item.changes).toEqual({
      deleted: true,
      deleted_at: encoders.time('sub')(at(20)),
      deleted_height: '20',
      end_reason: 'CLEARED',
      deleted_tx_hash: 'D3A1',
    })
    const row = await t.store.get(t.db, ECOSYSTEM_BAR, first.entry, 20)
    expect(row?.fields).toMatchObject({ deleted: true, end_reason: 'CLEARED' })
    expect(row?.fields.participations).toEqual([holder])
    expect(await t.store.liveKey(t.db, ECOSYSTEM_BAR, key)).toBeNull()

    const again = await t.db.transaction((trx) => t.store.newEntry(trx, ECOSYSTEM_BAR, key))
    expect(again).toBe(first.entry + 1)
  })
})

describe('mints', () => {
  const input = (over: Record<string, unknown> = {}) => ({
    height: 5,
    timeNs: at(5),
    txHash: 'AB12',
    msgIndex: 0,
    msg: 'MsgValidateOnboarding',
    corporationId: 24,
    vsId: 47,
    schemaId: 12,
    role: 'ECOSYSTEM',
    ecosystemId: 3,
    amount: '1',
    mintedTu: '0.000000000000000000',
    mintedFiat: '0.000000000000000001',
    tuPegValue: '96.075287272901944475',
    ...over,
  })

  test('T6 ids follow the processing order, and a validation takes its entry from the closing event at the batch end', async () => {
    const ids = await t.db.transaction(async (trx) => {
      const a = await insertMint(trx, input())
      const b = await insertMint(trx, input({ corporationId: 27, vsId: 55, role: 'ISSUER' }))
      const other = await insertMint(trx, input({ height: 6, txHash: 'FF', msgIndex: 1 }))
      const links = mintLinksOfBatch([
        { type: 'mint_trust_units', attrs: {}, msgIndex: 0, mode: null, module: 'td', seq: 0 },
        {
          type: 'validate_onboarding',
          attrs: { accreditation_id: '38' },
          msgIndex: 0,
          mode: null,
          module: 'ac',
          seq: 2,
        },
      ])
      const n = await resolveMintLinks(trx, { height: 5, txHash: 'AB12', msgIndex: 0 }, links)
      return { a, b, other, n }
    })
    expect(ids).toEqual({ a: 1, b: 2, other: 3, n: 2 })
    const rows = await t.db(MINT_TABLE).orderBy('id')
    expect(rows.map((r) => [r.id, r.accreditation_id, r.exchange_id])).toEqual([
      ['1', '38', null],
      ['2', '38', null],
      ['3', null, null],
    ])
  })

  test('the exchange id is written only when the caller turns it on', async () => {
    await t.db.transaction(async (trx) => {
      await insertMint(trx, input())
      const links = { accreditationId: null, exchangeId: 'AbC-1' }
      expect(await resolveMintLinks(trx, { height: 5, txHash: 'AB12', msgIndex: 0 }, links)).toBe(0)
      expect(await resolveMintLinks(trx, { height: 5, txHash: 'AB12', msgIndex: 0 }, links, { exchange: true })).toBe(1)
    })
    expect((await t.db(MINT_TABLE).first())?.exchange_id).toBe('AbC-1')
  })

  test('only the newest mints of a message take the exchange id when it is bounded', async () => {
    await t.db.transaction(async (trx) => {
      await insertMint(trx, input())
      await insertMint(trx, input())
      await insertMint(trx, input())
      const links = { accreditationId: null, exchangeId: 'E2' }
      const at = { height: 5, txHash: 'AB12', msgIndex: 0 }
      expect(await resolveMintLinks(trx, at, links, { exchange: true, last: 2 })).toBe(2)
    })
    const rows = await t.db(MINT_TABLE).orderBy('id')
    expect(rows.map((r) => r.exchange_id)).toEqual([null, 'E2', 'E2'])
  })

  test('a mint of units that round to zero is a row like any other', async () => {
    await t.db.transaction((trx) => insertMint(trx, input()))
    const row = await t.db(MINT_TABLE).first()
    expect(Number(row.minted_tu)).toBe(0)
    expect(row.amount).toBe('1')
  })
})

describe('sanction rows', () => {
  const base = (over: Partial<SanctionInput> = {}): SanctionInput => ({
    kind: 'ECOSYSTEM_SLASH',
    origin: 'TX',
    height: 10,
    timeNs: at(10),
    txHash: 'AB',
    msgIndex: 0,
    proposalId: null,
    msg: 'MsgSlashParticipationTrustDeposit',
    msgTypeUrl: '/verana.ac.v1.MsgSlashParticipationTrustDeposit',
    msgType: 'SLASH_PARTICIPATION_TRUST_DEPOSIT',
    signer: 'verana1x',
    actingCorporationId: 3,
    corporationId: 39,
    vsId: 119,
    schemaId: 23,
    role: 'HOLDER',
    ecosystemId: 13,
    ptdEntryId: 5,
    ...over,
  })

  test('the sums of a deposit row and the latest slash and repayment of a participation, as of a block', async () => {
    await t.db.transaction(async (trx) => {
      await insertSanction(trx, base({ tuAmount: '0.5', slashedFiat: '50', exclude: false, barChange: 'added' }))
      await insertSanction(
        trx,
        base({ height: 20, timeNs: at(20), tuAmount: '0.25', slashedFiat: '25', exclude: true })
      )
      await insertSanction(
        trx,
        base({ kind: 'REPAYMENT', height: 30, timeNs: at(30), debtTu: '0.75', debtFiat: '75', repayAmount: '75000000' })
      )
      await insertSanction(trx, base({ ptdEntryId: 9, height: 25, timeNs: at(25), tuAmount: '7', slashedFiat: '7' }))
      await insertSanction(trx, base({ kind: 'PARTICIPATION_EXCLUSION', height: 35, timeNs: at(35), excluded: true }))
    })
    expect(await depositSums(t.db, 5, 100)).toEqual({
      slashedTu: '0.750000000000000000',
      slashedFiat: '75.000000000000000000',
      repaidTu: '0.750000000000000000',
      repaidFiat: '75.000000000000000000',
    })
    expect(await depositSums(t.db, 5, 20)).toMatchObject({
      slashedTu: '0.750000000000000000',
      repaidTu: '0.000000000000000000',
    })
    expect((await depositSums(t.db, 9, 100)).slashedTu).toBe('7.000000000000000000')
    const ref = { vsId: 119, schemaId: 23, role: 'HOLDER' }
    const last = await lastOfParticipation(t.db, ref, 100)
    expect(last.slashed).toEqual({ height: 25, timeNs: at(25) })
    expect(last.repaid).toEqual({ height: 30, timeNs: at(30) })
    expect((await lastOfParticipation(t.db, ref, 12)).slashed).toEqual({ height: 10, timeNs: at(10) })
    expect((await lastOfParticipation(t.db, ref, 12)).repaid).toBeNull()
    expect(await lastOfParticipation(t.db, { ...ref, role: 'ISSUER' }, 100)).toEqual({ slashed: null, repaid: null })
  })

  test('the latest network slash and network-form repayment of a corporation leave the participation forms out', async () => {
    await t.db.transaction(async (trx) => {
      await insertSanction(
        trx,
        base({
          kind: 'NETWORK_SLASH',
          vsId: null,
          schemaId: null,
          role: null,
          ecosystemId: null,
          ptdEntryId: null,
          height: 4,
          timeNs: at(4),
          tuAmount: '1',
        })
      )
      await insertSanction(
        trx,
        base({
          kind: 'REPAYMENT',
          vsId: null,
          schemaId: null,
          role: null,
          ecosystemId: null,
          ptdEntryId: null,
          height: 8,
          timeNs: at(8),
        })
      )
      await insertSanction(trx, base({ kind: 'REPAYMENT', height: 9, timeNs: at(9) }))
    })
    const last = await lastOfCorporation(t.db, 39, 100)
    expect(last.slashed?.height).toBe(4)
    expect(last.repaid?.height).toBe(8)
    expect(await lastOfCorporation(t.db, 40, 100)).toEqual({ slashed: null, repaid: null })
  })

  test('ids follow the processing order and an unknown kind is refused', async () => {
    const ids = await t.db.transaction(async (trx) => [
      await insertSanction(trx, base()),
      await insertSanction(trx, base()),
    ])
    expect(ids).toEqual([1, 2])
    await expect(t.db.transaction((trx) => insertSanction(trx, base({ kind: 'SLASH' as never })))).rejects.toThrow(
      /kind/
    )
  })
})

describe('repay_amount', () => {
  const rate = (id: number, over: Fields = {}): Fields => ({
    id,
    base_asset_type: 'FIAT',
    base_asset: 'USD',
    quote_asset_type: 'COIN',
    quote_asset: 'uvna',
    rate: '1000000',
    rate_scale: 0,
    validity_duration: 3600,
    expires: at(1000),
    state: true,
    updated: at(0),
    last_feeder: null,
    created_at: at(0),
    created_height: 1,
    expired_marked_for: null,
    ...over,
  })

  beforeEach(async () => {
    await t.close()
    t = await openTestDb({}, [EXCHANGE_RATE])
    await t.db.transaction(async (trx) => {
      await t.store.newEntry(trx, TD_PARAMS_ENTITY, 'td')
      await t.store.write(trx, TD_PARAMS_ENTITY, 1, 1, tdParams())
      await t.store.newEntry(trx, EXCHANGE_RATE, '1')
      await t.store.write(trx, EXCHANGE_RATE, 1, 1, rate(1))
      await setEpochState(trx, state())
    })
  })

  const tdParams = (): Fields => ({
    trust_deposit_rate: '0.2',
    main_fiat_currency: 'USD',
    tu_peg_value_genesis: '100',
    tu_decay_rate: '0.001',
    epoch_length: '3600s',
    vua_reward_rate: '0.1',
    vna_total_supply: '1',
    network_gas_price: '0.25',
    max_gas_per_msg_type: [],
    pending_tu_decay_rate: null,
  })

  const amount = (over: Record<string, unknown> = {}, height = 5, timeNs = at(5)) =>
    repayAmountAt(t.db, { height, timeNs, unrepaidSlash: '1', unrepaidFiat: '0.5', ...over })

  test('T16 the debt in fiat over the price, up to a whole unit', async () => {
    expect(await amount()).toEqual({ denom: 'uvna', amount: '500000' })
    expect(await amount({ unrepaidFiat: '0.09999999999999996' })).toEqual({ denom: 'uvna', amount: '100000' })
    expect(await amount({ unrepaidFiat: '0.024999999999999950' })).toEqual({ denom: 'uvna', amount: '25000' })
  })

  test('A22 an unrepaid slash with no fiat is zero units, no unrepaid slash or a deleted row is null', async () => {
    expect(await amount({ unrepaidFiat: '0' })).toEqual({ denom: 'uvna', amount: '0' })
    expect(await amount({ unrepaidSlash: '0' })).toBeNull()
    expect(await amount({ deleted: true })).toBeNull()
  })

  test('T15 a rate that is expired, disabled, or absent at the block gives null; the first entry of the pair counts', async () => {
    expect(await genesisRateAt(t.db, 5, at(999))).toEqual({ rate: '1000000', scale: 0 })
    expect(await amount({}, 5, at(1000))).toBeNull()
    expect(await amount({}, 5, at(1000) - 1n)).not.toBeNull()
    expect(await amount({}, 0, at(5))).toBeNull()
    await t.db.transaction(async (trx) => {
      await t.store.write(trx, EXCHANGE_RATE, 1, 9, rate(1, { state: false }))
      await t.store.newEntry(trx, EXCHANGE_RATE, '2')
      await t.store.write(trx, EXCHANGE_RATE, 2, 9, rate(2, { rate: '500000' }))
    })
    expect(await amount({}, 8, at(8))).toEqual({ denom: 'uvna', amount: '500000' })
    expect(await amount({}, 9, at(9))).toBeNull()
  })

  test('a zero peg gives null; before any epoch state the genesis parameter is the peg in force', async () => {
    await t.db.transaction((trx) =>
      setEpochState(
        trx,
        state({ height: 20, timeNs: at(20), peg: '0', kind: 'CLOSE', lastClosedEpoch: 0, pegEpoch: 0 })
      )
    )
    expect(await amount({}, 19, at(19))).not.toBeNull()
    expect(await amount({}, 20, at(20))).toBeNull()
    await t.db('td_epoch_state').delete()
    expect(await amount({}, 5, at(5))).toEqual({ denom: 'uvna', amount: '500000' })
    await t.db.transaction((trx) =>
      t.store.write(trx, TD_PARAMS_ENTITY, 1, 30, { ...tdParams(), tu_peg_value_genesis: '0' })
    )
    expect(await amount({}, 29, at(29))).not.toBeNull()
    expect(await amount({}, 30, at(30))).toBeNull()
  })

  test('blockCtx of the harness is the context the hooks take', () => {
    expect(blockCtx(t, t.db as never, 1, at(1)).block.height).toBe(1)
  })
})

describe('the EntityDef contracts used by the units', () => {
  test('the entity defs are the ones the migrations created', async () => {
    for (const def of [TRUST_DEPOSIT, ECOSYSTEM_BAR, EPOCH] as EntityDef[]) {
      expect(await t.db.schema.hasTable(`${def.table}_v`)).toBe(true)
    }
  })
})
