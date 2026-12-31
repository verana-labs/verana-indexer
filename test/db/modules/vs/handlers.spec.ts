import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { itemOfRow, renderIndexerEvents } from '../../../../src/api/indexer/indexer_event'
import { matches, resolveFilter, routedOfRow, whereSql } from '../../../../src/api/indexer/selection'
import { vsRoutingResolver } from '../../../../src/api/verifiable-service/routing'
import { renderServices } from '../../../../src/api/verifiable-service/view'
import { blockTimeNs } from '../../../../src/core/store/block_time'
import { ensureBlockPartitions } from '../../../../src/core/store/partitions'
import { corporationOf } from '../../../../src/core/store/policy_map'
import { type ChainEvent, type DecodedMsg, type Handler, toRowNumber } from '../../../../src/core/types'
import { accountWindows, matchesAt } from '../../../../src/modules/vs/account_history'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import {
  createVerifiableService,
  rotateVerifiableIdentifier,
  updateVerifiableService,
} from '../../../../src/modules/vs/handlers'
import {
  closeVidRow,
  formerRowsOf,
  lastBlockBefore,
  lastBlocksBefore,
  openVidRow,
  vidRowsOf,
  vidRowsOfVid,
} from '../../../../src/modules/vs/vid_history'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

let t: TestDb

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')

beforeEach(async () => {
  t = await openTestDb({ corporationOf }, [VERIFIABLE_SERVICE])
})
afterEach(async () => {
  await t.close()
})

const msg = (value: Record<string, unknown>): DecodedMsg => ({
  typeUrl: '/verana.vs.v1.MsgRegisterVerifiableService',
  value,
  inner: null,
})

async function run(handler: Handler, height: number, event: ChainEvent, decoded: DecodedMsg | null = null) {
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(t, trx, height, timeAt(height), txBatch(decoded, { events: [event] }), event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const register = (
  height: number,
  id: number,
  vid: string,
  corporation: number,
  extra: Record<string, string> = {},
  decoded?: DecodedMsg
) =>
  run(
    createVerifiableService,
    height,
    chainEvent('register_verifiable_service', {
      vs_id: String(id),
      vid,
      corporation_id: String(corporation),
      creation_fee: '5000000',
      now: iso(timeAt(height)),
      ...extra,
    }),
    decoded ?? msg({})
  )

const update = (height: number, id: number, extra: Record<string, string>, decoded: DecodedMsg | null) =>
  run(
    updateVerifiableService,
    height,
    chainEvent('update_verifiable_service', { vs_id: String(id), now: iso(timeAt(height)), ...extra }),
    decoded
  )

const rotate = (height: number, id: number, former: string, vid: string, windowSeconds: number) =>
  run(
    rotateVerifiableIdentifier,
    height,
    chainEvent('rotate_verifiable_identifier', {
      vs_id: String(id),
      former,
      vid,
      transition_until: iso(timeAt(height) + BigInt(windowSeconds) * SEC),
      now: iso(timeAt(height)),
    })
  )

const items = () => t.db('activity_items').where('entity_type', 'VERIFIABLE_SERVICE').orderBy('id')
type Coins = { denom: string; amount: string }[]
const config = (types: string[], period: string | null, limit: Coins, spend: Coins = []) =>
  msg({ vsAccountMsgTypes: types, vsAccountSpendLimit: spend, vsAccountFeeSpendLimit: limit, vsAccountPeriod: period })
const rowsOf = (id: number) => vidRowsOf(t.db, id, 1_000_000)

describe('register_verifiable_service', () => {
  test('creates the entry with its configuration, the first identifier row and an item that links both', async () => {
    const limit = [
      { denom: 'uvna', amount: '30' },
      { denom: 'ufoo', amount: '5' },
    ]
    const spend = [
      { denom: 'uvna', amount: '700' },
      { denom: 'ubar', amount: '70' },
    ]
    await register(
      10,
      7,
      'did:a',
      3,
      { vs_account: 'verana1xyz' },
      config(['MSG_TYPE_STORE_DIGEST'], '3600s', limit, spend)
    )
    const version = await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 10)
    expect(version?.fields).toMatchObject({
      id: BigInt(7),
      corporation_id: BigInt(3),
      vid: 'did:a',
      vs_account: 'verana1xyz',
      msg_types: ['MSG_TYPE_STORE_DIGEST'],
      period: BigInt(3600),
      spend_limit: [
        { denom: 'ubar', amount: '70' },
        { denom: 'uvna', amount: '700' },
      ],
      fee_spend_limit: [
        { denom: 'ufoo', amount: '5' },
        { denom: 'uvna', amount: '30' },
      ],
      created: timeAt(10),
    })
    const rows = await rowsOf(7)
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ vid: 'did:a', acquiredHeight: 10, acquiredAt: timeAt(10), replacedAt: null })
    const [item] = await items()
    expect(item.vs_ids.map(String)).toEqual(['7'])
    expect(item.corporation_ids.map(String)).toEqual(['3'])
    expect(item.vid_refs.map(String)).toEqual([String(rows[0].id)])
    expect(item.accounts).toEqual([])
    expect(item.attributes.creation_fee).toBe('5000000')
  })

  test('the vs_account is stored in lower case on register and on update', async () => {
    await register(10, 7, 'did:a', 3, { vs_account: 'VERANA1XYZ' }, config(['MSG_TYPE_STORE_DIGEST'], '3600s', []))
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 10))?.fields.vs_account).toBe('verana1xyz')
    await update(11, 7, { vs_account: 'VERANA1ABC' }, config(['MSG_TYPE_STORE_DIGEST'], '3600s', []))
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields.vs_account).toBe('verana1abc')
  })

  test('without a vs_account or message types the configuration is empty; a zero period is none', async () => {
    await register(10, 8, 'did:b', 3, {}, config([], '0s', []))
    await register(11, 9, 'did:c', 3, { vs_account: 'verana1xyz' }, config(['MSG_TYPE_STORE_DIGEST'], '0s', []))
    const plain = await t.store.get(t.db, VERIFIABLE_SERVICE, 8, 10)
    expect(plain?.fields).toMatchObject({
      vs_account: '',
      msg_types: [],
      period: null,
      spend_limit: [],
      fee_spend_limit: [],
    })
    const zero = await t.store.get(t.db, VERIFIABLE_SERVICE, 9, 11)
    expect(zero?.fields).toMatchObject({ msg_types: ['MSG_TYPE_STORE_DIGEST'], period: null })
  })
})

describe('register_verifiable_service with a spend limit and no message types', () => {
  test('the whole configuration is empty', async () => {
    await register(
      10,
      8,
      'did:b',
      3,
      { vs_account: 'verana1xyz' },
      config([], '3600s', [], [{ denom: 'uvna', amount: '9' }])
    )
    const row = await t.store.get(t.db, VERIFIABLE_SERVICE, 8, 10)
    expect(row?.fields).toMatchObject({ msg_types: [], period: null, spend_limit: [], fee_spend_limit: [] })
  })
})

describe('update_verifiable_service', () => {
  beforeEach(async () => {
    await register(10, 7, 'did:a', 3, { vs_account: 'verana1xyz' }, config(['MSG_TYPE_STORE_DIGEST'], '3600s', []))
  })

  test('only what changed is in the item, with the time of the change', async () => {
    await update(
      11,
      7,
      { vs_account: 'verana1xyz' },
      config(['MSG_TYPE_STORE_DIGEST', 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'], '3600s', [])
    )
    const last = (await items()).at(-1)
    expect(Object.keys(last.changes).sort()).toEqual(['modified', 'msg_types'])
    expect(last.previous.msg_types).toEqual(['MSG_TYPE_STORE_DIGEST'])
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields.modified).toBe(timeAt(11))
    expect((await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 10))?.fields.modified).toBe(timeAt(10))
  })

  test('an update that repeats the configuration changes nothing but modified', async () => {
    await update(11, 7, { vs_account: 'verana1xyz' }, config(['MSG_TYPE_STORE_DIGEST'], '3600s', []))
    const last = (await items()).at(-1)
    expect(Object.keys(last.changes)).toEqual(['modified'])
  })

  test('a new spend limit alone is a change of spend_limit', async () => {
    await update(
      11,
      7,
      { vs_account: 'verana1xyz' },
      config(['MSG_TYPE_STORE_DIGEST'], '3600s', [], [{ denom: 'uvna', amount: '9' }])
    )
    const last = (await items()).at(-1)
    expect(Object.keys(last.changes).sort()).toEqual(['modified', 'spend_limit'])
    expect(last.previous.spend_limit).toEqual([])
  })

  test('no vs_account attribute clears the account and the whole configuration', async () => {
    await update(11, 7, {}, config(['MSG_TYPE_STORE_DIGEST'], '3600s', [{ denom: 'uvna', amount: '1' }]))
    const fields = (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields
    expect(fields).toMatchObject({ vs_account: '', msg_types: [], period: null, spend_limit: [], fee_spend_limit: [] })
  })

  test('a spend limit with the account cleared is cleared with the rest', async () => {
    const spend = [{ denom: 'uvna', amount: '9' }]
    await update(11, 7, {}, config(['MSG_TYPE_STORE_DIGEST'], '3600s', [], spend))
    const fields = (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields
    expect(fields).toMatchObject({ vs_account: '', msg_types: [], period: null, spend_limit: [], fee_spend_limit: [] })
  })

  test('a vs_account with no message types clears the configuration', async () => {
    const spend = [{ denom: 'uvna', amount: '9' }]
    await update(
      11,
      7,
      { vs_account: 'verana1xyz' },
      msg({ vsAccount: 'verana1xyz', vsAccountSpendLimit: spend, vsAccountPeriod: '3600s' })
    )
    const fields = (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields
    expect(fields).toMatchObject({
      vs_account: 'verana1xyz',
      msg_types: [],
      period: null,
      spend_limit: [],
      fee_spend_limit: [],
    })
    const last = (await items()).at(-1)
    expect(Object.keys(last.changes).sort()).toEqual(['modified', 'msg_types', 'period'])
  })

  test('a new account replaces the configuration', async () => {
    await update(
      11,
      7,
      { vs_account: 'verana1new' },
      config(['MSG_TYPE_STORE_DIGEST'], '60s', [{ denom: 'uvna', amount: '9' }], [{ denom: 'uvna', amount: '90' }])
    )
    const fields = (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11))?.fields
    expect(fields).toMatchObject({
      vs_account: 'verana1new',
      period: BigInt(60),
      spend_limit: [{ denom: 'uvna', amount: '90' }],
      fee_spend_limit: [{ denom: 'uvna', amount: '9' }],
    })
  })

  test('an entry that is not indexed is an error', async () => {
    await expect(update(12, 99, {}, null)).rejects.toThrow(/not indexed/)
  })
})

describe('update_verifiable_service configuration and reserved identifier', () => {
  const held = { vs_account: 'verana1xyz' }
  const full = ['MSG_TYPE_STORE_DIGEST']
  const next = 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'
  const fields = async (h: number) => (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, h))?.fields
  const lastItem = async () => (await items()).at(-1)
  const only = (value: Record<string, unknown>) => msg(value)

  beforeEach(async () => {
    await register(10, 7, 'did:a', 3, held, config(full, '3600s', [{ denom: 'uvna', amount: '1' }]))
  })

  test('an entry starts with no reserved identifier', async () => {
    expect((await fields(10))?.reserved_vid).toBeNull()
  })

  test('a reservation alone keeps the configuration', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r' }, only({ reservedVid: 'did:r' }))
    expect(await fields(11)).toMatchObject({ reserved_vid: 'did:r', msg_types: full, period: BigInt(3600) })
    expect(Object.keys((await lastItem()).changes).sort()).toEqual(['modified', 'reserved_vid'])
    expect((await lastItem()).previous.reserved_vid).toBeNull()
  })

  test('a replaced and then a released reservation', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r' }, only({ reservedVid: 'did:r' }))
    await update(
      12,
      7,
      { ...held, reserved_vid: 'did:s', former_reserved_vid: 'did:r' },
      only({ reservedVid: 'did:s' })
    )
    expect((await fields(12))?.reserved_vid).toBe('did:s')
    await update(13, 7, { ...held, former_reserved_vid: 'did:s' }, only({ releaseReservedVid: true }))
    expect(await fields(13)).toMatchObject({ reserved_vid: null, msg_types: full })
    expect((await lastItem()).previous.reserved_vid).toBe('did:s')
  })

  test('an event that names neither attribute keeps the reservation', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r' }, only({ reservedVid: 'did:r' }))
    await update(12, 7, held, config([next], '3600s', []))
    expect(await fields(12)).toMatchObject({ reserved_vid: 'did:r', msg_types: [next] })
  })

  test('a reservation with a new configuration changes both', async () => {
    await update(
      11,
      7,
      { ...held, reserved_vid: 'did:r' },
      msg({ reservedVid: 'did:r', vsAccount: 'verana1xyz', vsAccountMsgTypes: [next] })
    )
    expect(await fields(11)).toMatchObject({ reserved_vid: 'did:r', msg_types: [next], period: null })
  })

  test('clearing the account releases nothing', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r' }, only({ reservedVid: 'did:r' }))
    await update(12, 7, {}, only({ clearVsAccount: true }))
    expect(await fields(12)).toMatchObject({ vs_account: '', msg_types: [], reserved_vid: 'did:r' })
  })

  test('clearing the account with a release does both', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r' }, only({ reservedVid: 'did:r' }))
    await update(12, 7, { former_reserved_vid: 'did:r' }, only({ clearVsAccount: true, releaseReservedVid: true }))
    expect(await fields(12)).toMatchObject({ vs_account: '', msg_types: [], reserved_vid: null })
  })

  // a proposal whose first message changes nothing: its only event is attributed to that message
  const firstMessage = only({ reservedVid: 'did:r' })

  test('on the group path the msg attribute of the event decides the configuration', async () => {
    const own = JSON.stringify({ vs_account: 'verana1xyz', vs_account_msg_types: [next] })
    await update(11, 7, { ...held, msg: own }, firstMessage)
    expect((await fields(11))?.msg_types).toEqual([next])
  })

  test('on the group path a msg attribute without an account leaves the configuration', async () => {
    const own = JSON.stringify({ vs_account: '', vs_account_msg_types: [], reserved_vid: 'did:r' })
    await update(11, 7, { ...held, reserved_vid: 'did:r', msg: own }, config([next], null, []))
    expect(await fields(11)).toMatchObject({ msg_types: full, reserved_vid: 'did:r' })
  })

  test('a reservation fee does not become the creation fee of the entry', async () => {
    await update(11, 7, { ...held, reserved_vid: 'did:r', creation_fee: '42' }, only({ reservedVid: 'did:r' }))
    const [view] = await renderServices(
      {
        db: t.db,
        height: 11,
        view: { height: 11, current: false },
        state: { processedHeight: 11, processedTimeNs: timeAt(11) },
      } as never,
      [await t.store.get(t.db, VERIFIABLE_SERVICE, 7, 11)] as never
    )
    expect(view).toMatchObject({ creation_fee: { denom: 'uvna', amount: '5000000' }, reserved_vid: 'did:r' })
  })
})

describe('rotate_verifiable_identifier', () => {
  beforeEach(async () => {
    await register(10, 7, 'did:a', 3)
  })

  test('closes the row with its window and opens the next one; the item links both rows', async () => {
    await rotate(20, 7, 'did:a', 'did:b', 60)
    const [first, second] = await rowsOf(7)
    expect(first).toMatchObject({
      vid: 'did:a',
      replacedHeight: 20,
      replacedAt: timeAt(20),
      transitionUntil: timeAt(20) + BigInt(60) * SEC,
    })
    expect(second).toMatchObject({ vid: 'did:b', acquiredHeight: 20, replacedAt: null })
    const last = (await items()).at(-1)
    expect(last.changes).toMatchObject({ vid: 'did:b' })
    expect(last.previous.vid).toBe('did:a')
    expect(last.vid_refs.map(String).sort()).toEqual([String(first.id), String(second.id)].sort())
    expect(last.vs_ids.map(String)).toEqual(['7'])
  })

  test('rotation swaps the identifier and the reserved one, back and forth', async () => {
    const reserve = msg({ reservedVid: 'did:b' })
    await update(11, 7, { reserved_vid: 'did:b' }, reserve)
    await rotate(20, 7, 'did:a', 'did:b', 60)
    const fields = async (h: number) => (await t.store.get(t.db, VERIFIABLE_SERVICE, 7, h))?.fields
    expect(await fields(20)).toMatchObject({ vid: 'did:b', reserved_vid: 'did:a' })
    await rotate(30, 7, 'did:b', 'did:a', 60)
    expect(await fields(30)).toMatchObject({ vid: 'did:a', reserved_vid: 'did:b' })
    expect((await items()).at(-1).previous.reserved_vid).toBe('did:a')
  })

  test('a zero window ends with the rotation', async () => {
    await rotate(20, 7, 'did:a', 'did:b', 0)
    const [first] = await rowsOf(7)
    expect(first.transitionUntil).toBe(first.replacedAt)
    expect(await formerRowsOf(t.db, [7], 20, timeAt(20))).toEqual([])
  })

  // the events at the rotation: the identifiers they carry and the vids filter, by window
  async function atRotation(windowSeconds: number) {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 10, 1000))
    await t.db('blocks').insert(
      [10, 20, 30].map((h) => ({
        height: String(h),
        time_ns: timeAt(h).toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      }))
    )
    await rotate(20, 7, 'did:a', 'did:b', windowSeconds)
    const rows = (await items()).filter((r) => r.height === '20')
    const events = await renderIndexerEvents(t.db, rows.map(itemOfRow), [vsRoutingResolver])
    const filter = { vids: ['did:a'] }
    const resolution = await resolveFilter(t.db, filter, [vsRoutingResolver])
    const inMemory = rows.filter((r) => matches(routedOfRow(r), filter, resolution))
    const sql = await t
      .db('activity_items')
      .where(whereSql(filter, 20, resolution))
      .where('height', '20')
    return { vids: events.map((e) => e.vids), inMemory: inMemory.length, sql: sql.length }
  }

  test('a rotation with no window carries the new identifier only, and the former one does not select it', async () => {
    expect(await atRotation(0)).toEqual({ vids: [['did:b']], inMemory: 0, sql: 0 })
  })

  test('a rotation with a window carries both identifiers, and the former one selects it', async () => {
    expect(await atRotation(60)).toEqual({ vids: [['did:b', 'did:a']], inMemory: 1, sql: 1 })
  })

  test('a string taken back gets a new row; the rows of the string follow the acquisitions', async () => {
    await rotate(20, 7, 'did:a', 'did:b', 60)
    await rotate(30, 7, 'did:b', 'did:a', 60)
    const rows = await rowsOf(7)
    expect(rows.map((r) => [r.vid, r.acquiredHeight, r.replacedHeight])).toEqual([
      ['did:a', 10, 20],
      ['did:b', 20, 30],
      ['did:a', 30, null],
    ])
    const ofA = await vidRowsOfVid(t.db, 'did:a', 100)
    expect(ofA.map((r) => r.id)).toEqual([rows[0].id, rows[2].id])
    // at block 25 the old row of did:a is in its window, the new one does not exist yet
    expect((await vidRowsOfVid(t.db, 'did:a', 25)).map((r) => r.id)).toEqual([rows[0].id])
  })

  test('one identifier can be held by two entries; the rows come in acquisition order, then by entry', async () => {
    await register(12, 8, 'did:z', 3)
    await rotate(20, 7, 'did:a', 'did:z', 60)
    const rows = await vidRowsOfVid(t.db, 'did:z', 100)
    expect(rows.map((r) => [r.vsId, r.acquiredHeight])).toEqual([
      [8, 12],
      [7, 20],
    ])
  })

  test('the former identifier must be the open row', async () => {
    await expect(rotate(20, 7, 'did:other', 'did:b', 60)).rejects.toThrow(/former identifier/)
  })

  test('newest first: rows replaced at a later block, then the later row', async () => {
    await register(11, 8, 'did:a', 3)
    await rotate(20, 7, 'did:a', 'did:b', 600)
    await rotate(21, 8, 'did:a', 'did:c', 600)
    await rotate(22, 7, 'did:b', 'did:d', 600)
    const former = await formerRowsOf(t.db, [7, 8], 25, timeAt(25))
    expect(former.map((r) => [r.vsId, r.vid, r.replacedHeight])).toEqual([
      [7, 'did:b', 22],
      [8, 'did:a', 21],
      [7, 'did:a', 20],
    ])
  })
})

describe('block times', () => {
  test('lastBlockBefore finds the last block before a time, null while the window still runs', async () => {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 10, 1000))
    await t.db('blocks').insert(
      [1, 2, 3, 5, 6].map((h) => ({
        height: String(h),
        time_ns: timeAt(h * 10).toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      }))
    )
    expect(await blockTimeNs(t.db, 3)).toBe(timeAt(30))
    expect(await blockTimeNs(t.db, 4)).toBeNull()
    // window ends between blocks 3 and 5: block 3 is the last one before it
    expect(await lastBlockBefore(t.db, timeAt(35), 2)).toBe(3)
    expect(await lastBlockBefore(t.db, timeAt(50), 2)).toBe(3)
    // a block exactly at the end is outside the window
    expect(await lastBlockBefore(t.db, timeAt(30), 2)).toBe(2)
    // no block inside the window: the row stops matching just before the rotation
    expect(await lastBlockBefore(t.db, timeAt(20), 2)).toBe(1)
    // the latest block is still inside the window
    expect(await lastBlockBefore(t.db, timeAt(61), 2)).toBeNull()
    expect(toRowNumber('4')).toBe(4)
  })

  test('lastBlocksBefore answers many windows at once as one lookup each, over blocks with gaps', async () => {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 10, 1000))
    const heights = [1, 2, 3, 5, 6, 9, 10, 14, 15, 16, 40]
    await t.db('blocks').insert(
      heights.map((h) => ({
        height: String(h),
        time_ns: timeAt(h * 10).toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      }))
    )
    const queries = [] as { timeNs: bigint; from: number }[]
    for (let time = 5; time <= 420; time += 7)
      for (const from of [1, 4, 9, 16, 39]) queries.push({ timeNs: timeAt(time), from })
    const together = await lastBlocksBefore(t.db, queries)
    const one: (number | null)[] = []
    for (const q of queries) one.push(await lastBlockBefore(t.db, q.timeNs, q.from))
    expect(together).toEqual(one)
    const expected = queries.map((q) => {
      if (timeAt(400) < q.timeNs) return null
      const hit = heights.filter((h) => h >= q.from && timeAt(h * 10) < q.timeNs)
      return hit.length === 0 ? q.from - 1 : Math.max(...hit)
    })
    expect(together).toEqual(expected)
    expect(await lastBlocksBefore(t.db, [])).toEqual([])
  })

  test('lastBlocksBefore answers more windows than one statement takes parameters for', async () => {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 10, 1000))
    const heights = [1, 2, 3, 5, 6]
    await t.db('blocks').insert(
      heights.map((h) => ({
        height: String(h),
        time_ns: timeAt(h * 10).toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      }))
    )
    const times = [15, 25, 35, 55, 61]
    const queries = Array.from({ length: 45_000 }, (_, i) => ({ timeNs: timeAt(times[i % times.length]), from: 1 }))
    const expected = [1, 2, 3, 5, null]
    expect(await lastBlocksBefore(t.db, queries)).toEqual(queries.map((_, i) => expected[i % expected.length]))
  })

  test('the resolver reads the ends of many closed rows in a fixed number of queries', async () => {
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 10, 1000))
    await t.db('blocks').insert(
      Array.from({ length: 40 }, (_, i) => ({
        height: String(i + 1),
        time_ns: timeAt((i + 1) * 10).toString(),
        hash: 'AA',
        tx_count: 0,
        segment: 1,
      }))
    )
    await t.db.transaction(async (trx) => {
      for (let entry = 1; entry <= 12; entry++) {
        await openVidRow(trx, { vsId: entry, vid: `did:e${entry}`, at: timeAt(entry * 10), height: entry })
        await closeVidRow(trx, {
          vsId: entry,
          at: timeAt((entry + 1) * 10),
          height: entry + 1,
          transitionUntil: timeAt((entry + 8) * 10 + 5),
        })
      }
    })
    let queries = 0
    const count = () => {
      queries++
    }
    t.db.on('query', count)
    const out =
      (await vsRoutingResolver.vidRows?.(t.db, { entries: Array.from({ length: 12 }, (_, i) => String(i + 1)) })) ?? []
    t.db.removeListener('query', count)
    expect(out.map((r) => r.to)).toEqual(Array.from({ length: 12 }, (_, i) => i + 9))
    expect(queries).toBeLessThanOrEqual(4)
  })
})

describe('windows of an account and the blocks they match', () => {
  const cfg = (account: string) => ({ vs_account: account })
  const types = config(['MSG_TYPE_STORE_DIGEST'], null, [])

  test('an entry matches the account it holds, one block past a change, and not before it was set', async () => {
    await register(10, 7, 'did:a', 3, cfg('verana1aaa'), types)
    await update(20, 7, cfg('verana1bbb'), types)
    await update(30, 7, {}, types)
    const windows = await accountWindows(t.db, ['verana1aaa', 'verana1bbb'])
    const at = (account: string, h: number): number[] =>
      windows.filter((w) => w.account === account && matchesAt(w, h)).map((w) => w.entry)
    expect(at('verana1aaa', 9)).toEqual([])
    expect(at('verana1aaa', 10)).toEqual([7])
    expect(at('verana1aaa', 19)).toEqual([7])
    expect(at('verana1aaa', 20)).toEqual([7])
    expect(at('verana1aaa', 21)).toEqual([])
    expect(at('verana1bbb', 20)).toEqual([7])
    expect(at('verana1bbb', 30)).toEqual([7])
    expect(at('verana1bbb', 31)).toEqual([])
  })

  test('an account set and cleared within one block has no window; the same account on two entries gives both', async () => {
    await register(10, 7, 'did:a', 3, cfg('verana1aaa'), types)
    await register(10, 8, 'did:b', 3, cfg('verana1aaa'), types)
    await register(11, 9, 'did:c', 4, cfg('verana1ccc'), types)
    await update(11, 9, {}, types)
    expect((await accountWindows(t.db, ['verana1aaa'])).map((w) => w.entry)).toEqual([7, 8])
    expect(await accountWindows(t.db, ['verana1ccc'])).toEqual([])
    expect(await accountWindows(t.db, [])).toEqual([])
  })

  test('the windows carry the first and the last block of the account', async () => {
    await register(10, 7, 'did:a', 3, cfg('verana1aaa'), types)
    await update(20, 7, cfg('verana1bbb'), types)
    expect(await accountWindows(t.db, ['verana1aaa', 'verana1bbb'])).toEqual([
      { entry: 7, account: 'verana1aaa', from: 10, until: 19 },
      { entry: 7, account: 'verana1bbb', from: 20, until: null },
    ])
  })
})
