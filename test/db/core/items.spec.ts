import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { genesisSource, tickSource } from '../../../src/core/activity/item_writer'
import type { DecodedMsg } from '../../../src/core/types'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY, TIME_ENDED_ENTITY } from '../../fixtures/entities'
import { blockCtx, chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({ corporationOf: async (_db, signer) => (signer === 'verana1policy' ? '4' : null) })
})

afterEach(async () => {
  await t.close()
})

const T0 = 1764597200n * 1000000000n

const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

// emit, write and flush in one transaction, as a handler does
async function change(
  height: number,
  fields: Record<string, unknown>,
  opts: {
    id?: number
    def?: typeof NUMERIC_ENTITY
    source?: 'genesis' | 'tick' | 'handler'
    batch?: ReturnType<typeof txBatch>
  } = {}
) {
  const def = opts.def ?? NUMERIC_ENTITY
  const id = opts.id ?? 7
  return t.db.transaction(async (trx) => {
    const timeNs = T0 + BigInt(height)
    const base = blockCtx(t, trx, height, timeNs)
    const event = chainEvent('create_x', { vs_id: '7', module: 'vs', msg_index: '0', mode: 'EndBlock', extra: 'e' })
    const source =
      opts.source === 'genesis'
        ? genesisSource(base, height, timeNs)
        : opts.source === 'tick'
          ? tickSource(base, height, timeNs)
          : handlerCtx(t, trx, height, timeNs, opts.batch ?? txBatch(null), event)
    const item = await t.items.emit(source, def, id, String(id), fields)
    await t.store.write(trx, def, id, height, fields)
    await t.items.flush(trx)
    return item
  })
}

describe('ActivityItem previous (L967, R117)', () => {
  test('the item that creates the entity has an empty previous', async () => {
    const item = await change(5, { name: 'a', amount: 3 })
    expect(item.previous).toEqual({})
    expect(item.changes).toEqual({ name: 'a', amount: '3' })
  })

  test('an update carries the values the keys of changes had before, null for a key with no value', async () => {
    await change(5, { name: 'a', amount: 3 })
    const item = await change(6, { name: 'b', config: { k: 1 } })
    expect(item.previous).toEqual({ name: 'a', config: null })
    expect(item.changes).toEqual({ name: 'b', config: { k: 1 } })
  })

  test('two items in one block see the values written between them', async () => {
    await change(5, { name: 'a' })
    await change(6, { name: 'b' })
    const item = await change(6, { name: 'c' })
    expect(item.previous).toEqual({ name: 'b' })
  })

  test('a deletion carries the DeletedMarker fields in changes and the live state in previous', async () => {
    await change(5, { name: 'a' })
    const item = await change(9, {
      deleted: true,
      deleted_height: 9,
      end_reason: 'REVOKED',
      deleted_at: 9000000000,
      deleted_tx_hash: 'AB',
    })
    expect(item.changes).toEqual({
      deleted: true,
      deleted_height: '9',
      end_reason: 'REVOKED',
      deleted_at: '1970-01-01T00:00:09Z',
      deleted_tx_hash: 'AB',
    })
    expect(item.previous).toEqual({
      deleted: false,
      deleted_height: null,
      end_reason: null,
      deleted_at: null,
      deleted_tx_hash: null,
    })
  })

  test('a new row of a reusable key has an empty previous', async () => {
    const first = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, 'k')
      await t.store.write(trx, COMPOSITE_ENTITY, id, 5, { limit: 1 })
      await t.store.write(trx, COMPOSITE_ENTITY, id, 6, { deleted: true, deleted_height: 6, end_reason: 'REPLACED' })
      return id
    })
    const item = await t.db.transaction(async (trx) => {
      const id = await t.store.newEntry(trx, COMPOSITE_ENTITY, 'k')
      const ctx = handlerCtx(t, trx, 6, T0, txBatch(null), chainEvent('grant', {}))
      return t.items.emit(ctx, COMPOSITE_ENTITY, id, 'k', { limit: 2 })
    })
    expect(first).toBe(1)
    expect(item.previous).toEqual({})
  })

  test('a GENESIS item has an empty previous even when the entry exists', async () => {
    await change(5, { name: 'a' })
    const item = await change(6, { name: 'b' }, { source: 'genesis' })
    expect(item.previous).toEqual({})
    expect(item.origin).toBe('GENESIS')
  })

  test('an unknown key in changes is refused', async () => {
    await expect(change(5, { nope: 1 })).rejects.toThrow(/unknown field/)
  })
})

describe('ActivityItem fields (L949-967, R109-R118)', () => {
  test('a message item carries msg, type URL, MsgType, message JSON, signer, corporation and tx fields', async () => {
    const batch = txBatch(
      msg('/verana.ac.v1.MsgSlashParticipationTrustDeposit', {
        corporation: BigInt(4),
        signer: 'verana1abc',
        vsId: BigInt(7),
      }),
      { signer: 'verana1abc', msgIndex: 2, txHash: 'D3A1' }
    )
    const item = await change(5, { name: 'a' }, { batch })

    expect(item).toMatchObject({
      origin: 'TX',
      txHash: 'D3A1',
      msgIndex: 2,
      proposalId: null,
      msg: 'MsgSlashParticipationTrustDeposit',
      msgTypeUrl: '/verana.ac.v1.MsgSlashParticipationTrustDeposit',
      msgType: 'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
      signer: 'verana1abc',
      corporationId: '4',
      eventModule: 'vs',
      eventType: 'create_x',
    })
    expect(item.message).toEqual({
      corporation: '4',
      signer: 'verana1abc',
      vs_id: '7',
      schema_id: '0',
      role: 'UNSPECIFIED',
      percent: '0.000000000000000000',
      exclude: false,
    })
  })

  test('a message without a MsgType value has msg_type null', async () => {
    const batch = txBatch(msg('/verana.co.v1.MsgCreateCorporation', { signer: 'verana1x' }), { signer: 'verana1x' })
    const item = await change(5, { name: 'a' }, { batch })
    expect(item.msg).toBe('MsgCreateCorporation')
    expect(item.msgType).toBeNull()
  })

  test('attributes drop module, msg, msg_index and mode', async () => {
    const item = await change(5, { name: 'a' })
    expect(item.attributes).toEqual({ vs_id: '7', extra: 'e' })
  })

  test('the corporation of a policy signer comes from the lookup when the message names none', async () => {
    const batch = txBatch(msg('/verana.vs.v1.MsgUpdateVerifiableService', { signer: 'verana1policy' }), {
      signer: 'verana1policy',
    })
    expect((await change(5, { name: 'a' }, { batch })).corporationId).toBe('4')
  })

  test('the signer falls back to the signer, authority or validator_address field of the message', async () => {
    const batch = txBatch(msg('/verana.td.v1.MsgUpdateParams', { authority: 'verana1gov' }), { signer: null })
    expect((await change(5, { name: 'a' }, { batch })).signer).toBe('verana1gov')
  })

  test('a PROPOSAL item keeps proposal_id and the executing policy as signer', async () => {
    const batch = txBatch(msg('/verana.xr.v1.MsgUpdateExchangeRate', { signer: 'verana1gov', id: BigInt(1) }), {
      origin: 'PROPOSAL',
      proposalId: '2',
      signer: 'verana1gov',
    })
    const item = await change(5, { name: 'a' }, { batch })
    expect(item).toMatchObject({ origin: 'PROPOSAL', proposalId: '2', signer: 'verana1gov', corporationId: null })
  })

  test('an END_BLOCK batch event item has no tx, message, signer or corporation', async () => {
    const batch = txBatch(null, { origin: 'END_BLOCK', txIndex: null, txHash: null, msgIndex: null, signer: null })
    const item = await change(5, { name: 'a' }, { batch })
    expect(item).toMatchObject({
      origin: 'END_BLOCK',
      txHash: null,
      msgIndex: null,
      msg: null,
      msgTypeUrl: null,
      msgType: null,
      message: null,
      signer: null,
      corporationId: null,
      eventType: 'create_x',
    })
  })

  test('an ante batch item has no signer or corporation', async () => {
    const batch = txBatch(null, { ante: true, msgIndex: null, signer: null })
    const item = await change(5, { name: 'a' }, { batch })
    expect(item).toMatchObject({ signer: null, corporationId: null, msg: null, msgIndex: null })
  })

  test('a GENESIS item has height and time of the source, no event and no attributes', async () => {
    const item = await change(100, { name: 'a', amount: 1 }, { source: 'genesis' })
    expect(item).toMatchObject({
      origin: 'GENESIS',
      height: 100,
      timeNs: T0 + 100n,
      txHash: null,
      msgIndex: null,
      msg: null,
      message: null,
      signer: null,
      corporationId: null,
      eventModule: null,
      eventType: null,
      attributes: {},
      previous: {},
      changes: { name: 'a', amount: '1' },
    })
  })

  test('a tick item is END_BLOCK with no event and keeps previous', async () => {
    await change(5, { effective_until: 100000000000, state: 'VALIDATED' }, { id: 4, def: TIME_ENDED_ENTITY })
    const item = await change(
      20,
      { deleted: true, deleted_at: 100000000000, deleted_height: 20, end_reason: 'EXPIRED' },
      { id: 4, def: TIME_ENDED_ENTITY, source: 'tick' }
    )
    expect(item).toMatchObject({ origin: 'END_BLOCK', eventModule: null, eventType: null, attributes: {}, msg: null })
    expect(item.changes.deleted_at).toBe('1970-01-01T00:01:40Z')
    expect(item.previous).toEqual({ deleted: false, deleted_at: null, deleted_height: null, end_reason: null })
  })

  test('routing comes from the def hook with the entry as it will be after the change', async () => {
    const batch = txBatch(null)
    const item = await change(5, { vs_id: 11 }, { batch })
    expect(item.routing.vsIds).toEqual([11])
    const next = await change(6, { name: 'x' })
    expect(next.routing.vsIds).toEqual([11])
  })
})

describe('ids and flushing (R82, A22)', () => {
  const rowsOf = () => t.db('activity_items').orderBy('id')

  test('ids are consecutive from 1 across flushes', async () => {
    await change(5, { name: 'a' })
    await change(6, { name: 'b' })
    await change(7, { name: 'c' })
    expect((await rowsOf()).map((r) => r.id)).toEqual(['1', '2', '3'])
  })

  test('several items of one call go in one flush in id order', async () => {
    await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 5, T0, txBatch(null), chainEvent('e', {}))
      for (const id of [3, 1, 2]) await t.items.emit(ctx, NUMERIC_ENTITY, id, String(id), { name: `n${id}` })
      const flushed = await t.items.flush(trx)
      expect(flushed.map((i) => [i.id, i.entityKey])).toEqual([
        [1, '3'],
        [2, '1'],
        [3, '2'],
      ])
    })
    expect(await rowsOf()).toHaveLength(3)
  })

  test('a flush with nothing buffered writes nothing', async () => {
    await t.db.transaction(async (trx) => expect(await t.items.flush(trx)).toEqual([]))
  })

  test('after reset the counter is reloaded from the maximum id', async () => {
    await change(5, { name: 'a' })
    await change(6, { name: 'b' })
    t.items.reset()
    const item = await change(7, { name: 'c' })
    expect(item.id).toBe(3)
  })

  test('a rolled back block leaves no gap once the writer is reset', async () => {
    await change(5, { name: 'a' })
    await expect(
      t.db.transaction(async (trx) => {
        const ctx = handlerCtx(t, trx, 6, T0, txBatch(null), chainEvent('e', {}))
        await t.items.emit(ctx, NUMERIC_ENTITY, 7, '7', { name: 'lost' })
        await t.items.flush(trx)
        throw new Error('boom')
      })
    ).rejects.toThrow('boom')
    t.items.reset()
    const item = await change(6, { name: 'b' })
    expect(item.id).toBe(2)
  })

  test('the stored row holds the encoded changes, previous, routing columns and nanosecond time', async () => {
    await change(5, { name: 'a', vs_id: 7 })
    await change(
      6,
      { name: 'b' },
      { batch: txBatch(msg('/verana.ac.v1.MsgStartOnboarding', { signer: 's' }), { signer: 's' }) }
    )
    const [first, second] = await rowsOf()
    expect(first).toMatchObject({
      id: '1',
      height: '5',
      time_ns: (T0 + 5n).toString(),
      entity_type: 'FX_NUMERIC',
      entity_key: '7',
      changes: { name: 'a', vs_id: '7' },
      previous: {},
      vs_ids: ['7'],
      network: false,
      corp_all: false,
    })
    expect(second).toMatchObject({
      msg_type: 'MSG_TYPE_START_ONBOARDING',
      message: { signer: 's' },
      previous: { name: 'a' },
    })
  })
})
