import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { writeEntity } from '../../../src/core/activity/write_entity'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule, type Fields } from '../../../src/core/types'
import { EPOCH_PAYOUT } from '../../../src/modules/ds/epoch_payout'
import { insertValidatorPayout, nextValidatorPayoutId } from '../../../src/modules/ds/validator_payout'
import { EXCHANGE_RECORD, nextExchangeRecordId, partyEntries } from '../../../src/modules/ex/entities'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { FX_DEFS, items, makeApplier, openStepDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([...FX_DEFS, EXCHANGE_RECORD, EPOCH_PAYOUT])
})
afterEach(async () => {
  await t.close()
})

const G_TIME = T0 - 5n * SEC
const at = (n: number) => T0 + BigInt(n) * SEC
const EXCHANGE = 'B488E30F-b009-4797-9e43-63b42b8a8e84'

const recordFields = (kind: 'ISSUANCE' | 'PRESENTATION', exchangeId: string | null, now: bigint): Fields => ({
  kind,
  exchange_id: exchangeId,
  tx_hash: 'AB'.repeat(32),
  height: 2,
  time: now,
  msg_index: 0,
  schema_id: 3,
  issuer_accreditation_id: null,
  issuer_vs_id: 7,
  verifier_accreditation_id: null,
  verifier_vs_id: kind === 'PRESENTATION' ? 8 : null,
  vua_issuer_accreditation_id: null,
  credential_digest: null,
  credential_valid_until: null,
  presentation_digest: null,
  signer: 'verana1signer',
  ecosystem_id: 1,
  presentation_valid_until: null,
  payer_vs_id: kind === 'ISSUANCE' ? 7 : 8,
  corporation_id: 4,
  issuer_entry_id: 7,
  verifier_entry_id: kind === 'PRESENTATION' ? 8 : null,
  vua_issuer_entry_id: null,
  party_vs_ids: [7, 8].filter((v) => kind === 'PRESENTATION' || v === 7).map(BigInt),
  party_corporation_ids: [4n],
  stored_digest: false,
  duplicate: null,
  digest_entry_id: null,
  settlement: { funder: 'verana1funder', funder_corporation_id: null, transfers: [], mints: [] },
})

// Stands in for the ex handlers of U2, on the real entity and id helper
const exFx = defineModule({
  name: 'ex',
  entities: [EXCHANGE_RECORD],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () => [],
  handlers: {
    async 'ac/credential_issuance'(ctx) {
      const id = await nextExchangeRecordId(ctx)
      const fields = recordFields('ISSUANCE', ctx.event.attrs.exchange_id ?? null, ctx.block.timeNs)
      await writeEntity(ctx, EXCHANGE_RECORD, id, String(id), fields)
    },
    async 'ac/credential_presentation'(ctx) {
      const id = await nextExchangeRecordId(ctx)
      const fields = recordFields('PRESENTATION', ctx.event.attrs.exchange_id ?? null, ctx.block.timeNs)
      await writeEntity(ctx, EXCHANGE_RECORD, id, String(id), fields)
    },
  },
})

// Stands in for the ds handlers of U3, on the real entity and payout table
const dsFx = defineModule({
  name: 'ds',
  entities: [EPOCH_PAYOUT],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () => [],
  handlers: {
    async 'ds/close_epoch'(ctx) {
      const a = ctx.event.attrs
      const epoch = Number(a.epoch)
      const skipped = a.skipped === 'true'
      const fields: Fields = {
        epoch,
        skipped,
        epoch_blocks: skipped ? null : Number(a.epoch_blocks),
        council_payout: skipped ? null : BigInt(a.council_payout),
        foundation_payout: skipped ? null : BigInt(a.foundation_payout),
        burned: skipped ? null : BigInt(a.burned),
        council_payout_error: a.council_payout_error ?? null,
        foundation_payout_error: a.foundation_payout_error ?? null,
        burn_error: a.burn_error ?? null,
      }
      const entry = await ctx.store.newEntry(ctx.trx, EPOCH_PAYOUT, String(epoch))
      await writeEntity(ctx, EPOCH_PAYOUT, entry, String(epoch), fields)
    },
    async 'ds/pay_validator'(ctx) {
      const a = ctx.event.attrs
      const epoch = Number(a.epoch)
      await writeEntity(ctx, EPOCH_PAYOUT, epoch, String(epoch), {})
      await insertValidatorPayout(ctx.trx, {
        epoch,
        height: ctx.block.height,
        timeNs: ctx.block.timeNs,
        validator: a.validator,
        signedBlocks: Number(a.signed_blocks),
        memberBlocks: Number(a.member_blocks),
        seatDelayBlocks: Number(a.seat_delay_blocks ?? 0),
        validatorPayout: a.validator_payout,
        payoutError: a.payout_error ?? null,
      })
    },
  },
})

const run = (blocks: ReturnType<typeof emptyBlocks>) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, G_TIME), blocks), {
    registry: buildRegistry([fxCore, exFx, dsFx]),
  }).run()

const ac = (type: string, attrs: Record<string, string>) => vev(type, attrs, 0, { module: 'ac' })
const ds = (type: string, attrs: Record<string, string>) => vev(type, attrs, null, { module: 'ds', mode: 'EndBlock' })

describe('exchange records', () => {
  test('ids are one above the highest and several rows share an exchange id', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), {
      txs: [
        tx([ac('credential_issuance', { exchange_id: EXCHANGE })]),
        tx([ac('credential_presentation', { exchange_id: EXCHANGE })]),
        tx([ac('credential_issuance', { exchange_id: 'other' })]),
      ],
    })
    await run(blocks)
    const rows = (await t.db('exchange_record_v').orderBy('entry_id')) as Record<string, unknown>[]
    expect(rows.map((r) => [r.entry_id, r.kind, r.exchange_id])).toEqual([
      ['1', 'ISSUANCE', EXCHANGE],
      ['2', 'PRESENTATION', EXCHANGE],
      ['3', 'ISSUANCE', 'other'],
    ])
    expect(
      await t.db('exchange_record_v').whereRaw('lower(exchange_id) = ?', [EXCHANGE.toLowerCase()]).count('* as n')
    ).toEqual([{ n: '2' }])
  })

  test('the item routes by exchange id and parties, and hidden columns are in no item', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([ac('credential_presentation', { exchange_id: EXCHANGE })])] })
    await run(blocks)
    const list = (await items(t.db)).filter((i) => i.entity_type === 'EXCHANGE_RECORD')
    expect(list.length).toBe(1)
    const item = list[0]
    expect(item.exchange_id).toBe(EXCHANGE)
    expect(item.vs_ids).toEqual(['7', '8'])
    expect(item.previous).toEqual({})
    const changes = item.changes as Record<string, unknown>
    expect(changes).toMatchObject({ kind: 'PRESENTATION', exchange_id: EXCHANGE, schema_id: '3' })
    for (const hidden of [
      'ecosystem_id',
      'payer_vs_id',
      'corporation_id',
      'issuer_entry_id',
      'party_vs_ids',
      'party_corporation_ids',
      'stored_digest',
      'digest_entry_id',
      'settlement',
    ])
      expect(changes).not.toHaveProperty(hidden)
    expect(changes).not.toHaveProperty('id')
  })

  test('a record without an exchange id routes by parties only', async () => {
    const blocks = emptyBlocks(1, 3, T0)
    blocks[1] = blk(2, at(1), { txs: [tx([ac('credential_issuance', {})])] })
    await run(blocks)
    const [item] = (await items(t.db)).filter((i) => i.entity_type === 'EXCHANGE_RECORD')
    expect(item.exchange_id).toBeNull()
    expect(item.vs_ids).toEqual(['7'])
  })

  test('the party entries are each once, ascending, and skip the absent roles', () => {
    expect(
      partyEntries({ payer_vs_id: 9, issuer_entry_id: 7, verifier_entry_id: null, vua_issuer_entry_id: 9 })
    ).toEqual([7, 9])
    expect(partyEntries({ payer_vs_id: 3, issuer_entry_id: 3 })).toEqual([3])
  })
})

const payout = (epoch: number, over: Record<string, string> = {}) =>
  ds('close_epoch', {
    epoch: String(epoch),
    skipped: 'false',
    epoch_blocks: '100',
    council_payout: '10',
    foundation_payout: '5',
    burned: '1',
    ...over,
  })
const pay = (epoch: number, validator: string, amount: string, over: Record<string, string> = {}) =>
  ds('pay_validator', {
    epoch: String(epoch),
    validator,
    signed_blocks: '90',
    member_blocks: '100',
    validator_payout: amount,
    ...over,
  })

describe('epoch payouts', () => {
  test('close_epoch writes the ds fields as Coins and pay_validator leaves the epoch item empty', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), {
      endBlock: [payout(5), pay(5, 'verana1aaa', '40'), pay(5, 'verana1bbb', '60')],
    })
    await run(blocks)
    const list = (await items(t.db)).filter((i) => i.entity_type === 'EPOCH')
    expect(list.length).toBe(3)
    expect(list[0].changes).toMatchObject({
      epoch: '5',
      epoch_blocks: '100',
      council_payout: { denom: 'uvna', amount: '10' },
      foundation_payout: { denom: 'uvna', amount: '5' },
      burned: { denom: 'uvna', amount: '1' },
    })
    expect(list[0].changes).not.toHaveProperty('skipped')
    expect(list[0].changes).not.toHaveProperty('payout_status')
    for (const item of list.slice(1)) {
      expect(item.changes).toEqual({})
      expect(item.previous).toEqual({})
    }
    expect(list.every((i) => i.network === true || i.network === 't')).toBe(true)
  })

  test('a skipped epoch stores null amounts, and a failed payout keeps its error', async () => {
    const blocks = emptyBlocks(1, 4, T0)
    blocks[1] = blk(2, at(1), {
      endBlock: [
        payout(6, { skipped: 'true' }),
        payout(7, { council_payout_error: 'insufficient funds', burn_error: 'no burn' }),
      ],
    })
    await run(blocks)
    const rows = (await t.db('epoch_payout_v').whereNull('valid_to').orderBy('entry_id')) as Record<string, unknown>[]
    expect(rows.map((r) => [r.entry_id, r.skipped, r.council_payout, r.council_payout_error, r.burn_error])).toEqual([
      ['6', true, null, null, null],
      ['7', false, '10', 'insufficient funds', 'no burn'],
    ])
  })
})

describe('validator payouts', () => {
  test('rows get ids in processing order and read back per epoch at a block', async () => {
    const blocks = emptyBlocks(1, 5, T0)
    blocks[1] = blk(2, at(1), {
      endBlock: [payout(5), pay(5, 'verana1aaa', '40'), pay(5, 'verana1bbb', '60', { seat_delay_blocks: '3' })],
    })
    blocks[2] = blk(3, at(2), { endBlock: [payout(6), pay(6, 'verana1aaa', '70', { payout_error: 'boom' })] })
    await run(blocks)
    const rowsOf = async (epoch: number, height: number) =>
      (await t
        .db('validator_payout')
        .where({ epoch: String(epoch) })
        .where('height', '<=', String(height))
        .orderBy('id')) as Record<string, unknown>[]
    const five = await rowsOf(5, 99)
    expect(five.map((r) => [r.id, r.validator, r.validator_payout, r.seat_delay_blocks, r.height])).toEqual([
      ['1', 'verana1aaa', '40', '0', '2'],
      ['2', 'verana1bbb', '60', '3', '2'],
    ])
    expect(await rowsOf(6, 99)).toMatchObject([{ id: '3', payout_error: 'boom' }])
    expect(await rowsOf(6, 2)).toEqual([])
    expect(await nextValidatorPayoutId({ trx: t.db as never })).toBe(4)
  })
})
