import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import {
  type Filter,
  filterOfParams,
  resolveFilter,
  selectEventRows,
  whereSql,
} from '../../../src/api/indexer/selection'
import { vsRoutingResolver } from '../../../src/api/verifiable-service/routing'
import { applyMigrations, openEmptyDb } from '../core/harness'

jest.setTimeout(600_000)

// 12,000 entries, 600,000 events on the first 2,000 of them; the accounts asked for belong to entries with no event
const ENTRIES = 12_000
const ITEMS = 600_000
const LIVE = 2_000
let db: Knex
let close: () => Promise<void>

const account = (entry: number): string => `verana1${entry.toString().padStart(38, 'q')}`

beforeAll(async () => {
  const opened = await openEmptyDb()
  db = opened.db
  close = opened.close
  await applyMigrations(db)
  await db.raw(
    `INSERT INTO verifiable_service_v (entry_id, valid_from, valid_to, id, corporation_id, vid, vs_account, msg_types, period, spend_limit, fee_spend_limit, created, modified)
     SELECT g, 1, NULL, g, 1 + g % 500, 'did:web:e' || g, 'verana1' || lpad(g::text, 38, 'q'), '{}', NULL, '[]', '[]', 0, 0 FROM generate_series(1, ?) g`,
    [ENTRIES]
  )
  // the corporation-wide events belong to corporations that own none of the entries asked for
  await db.raw(
    `INSERT INTO activity_items (id, height, time_ns, origin, entity_type, entity_key, vs_ids, corporation_ids, corp_all)
     SELECT g, 1 + g / 20, 0, 'TX', 'VERIFIABLE_SERVICE', (1 + g % ?)::text,
            ARRAY[(1 + g % ?)::int8], ARRAY[(1000 + g % 500)::int8], (g % 7 = 0)
     FROM generate_series(1, ?) g`,
    [LIVE, LIVE, ITEMS]
  )
  await db.raw(
    `INSERT INTO vid_history (vs_id, vid, acquired_at, acquired_height) SELECT g, 'did:web:e' || g, 0, 1 FROM generate_series(1, ?) g`,
    [ENTRIES]
  )
  await db.raw('ANALYZE')
})

afterAll(async () => {
  await close?.()
})

const timed = async (filter: Filter): Promise<{ resolved: number; page: number; rows: number }> => {
  const t0 = Date.now()
  const resolution = await resolveFilter(db, filter, [vsRoutingResolver])
  const t1 = Date.now()
  const rows = await db('activity_items')
    .select('activity_items.id')
    .where(whereSql(filter, 1_000_000, resolution))
    .orderBy('activity_items.id')
    .limit(1024)
  return { resolved: t1 - t0, page: Date.now() - t1, rows: rows.length }
}

describe('List Indexer Events with 10,000 listed values', () => {
  test('vs_accounts: a page of a selection that matches nothing is answered in 2 s', async () => {
    const accounts = Array.from({ length: 10_000 }, (_, i) => account(LIVE + 1 + i))
    const r = await timed(filterOfParams({ vs_accounts: accounts }))
    expect(r.rows).toBe(0)
    expect(r.resolved).toBeLessThan(2_000)
    expect(r.page).toBeLessThan(2_000)
  })

  test('vs_ids: a page of a selection that matches nothing is answered in 2 s', async () => {
    const ids = Array.from({ length: 10_000 }, (_, i) => String(LIVE + 1 + i))
    const r = await timed(filterOfParams({ vs_ids: ids }))
    expect(r.rows).toBe(0)
    expect(r.resolved).toBeLessThan(2_000)
    expect(r.page).toBeLessThan(2_000)
  })

  test('vids: a page of a selection that matches nothing is answered in 2 s', async () => {
    const vids = Array.from({ length: 10_000 }, (_, i) => `did:web:e${LIVE + 1 + i}`)
    const r = await timed(filterOfParams({ vids }))
    expect(r.rows).toBe(0)
    expect(r.resolved).toBeLessThan(2_000)
    expect(r.page).toBeLessThan(2_000)
  })

  test('vs_accounts of entries with events: the first page is full and the next one follows', async () => {
    const accounts = Array.from({ length: 10_000 }, (_, i) => account(1 + i))
    const filter = filterOfParams({ vs_accounts: accounts })
    const resolution = await resolveFilter(db, filter, [vsRoutingResolver])
    const started = Date.now()
    const first = await db('activity_items')
      .select('activity_items.id', 'activity_items.height')
      .where(whereSql(filter, 1_000_000, resolution))
      .orderBy('activity_items.id')
      .limit(1024)
    const last = first[first.length - 1]
    const next = await db('activity_items')
      .select('activity_items.id')
      .where(whereSql(filter, 1_000_000, resolution, { id: BigInt(last.id), height: 0n }))
      .where('activity_items.id', '>', last.id)
      .orderBy('activity_items.id')
      .limit(1024)
    expect(first).toHaveLength(1024)
    expect(next).toHaveLength(1024)
    expect(Date.now() - started).toBeLessThan(10_000)
  })

  const first = (limit: number, afterId: bigint | null = null) => ({
    kind: 'after-id' as const,
    limit,
    afterId,
    afterBlockHeight: 0n,
  })

  test('vs_accounts that all match: the default page and the next one are read from the first events', async () => {
    const accounts = Array.from({ length: 10_000 }, (_, i) => account(1 + i))
    const filter = filterOfParams({ vs_accounts: accounts })
    const resolution = await resolveFilter(db, filter, [vsRoutingResolver])
    const started = Date.now()
    const one = await selectEventRows(db, filter, 1_000_000, resolution, first(100))
    const two = await selectEventRows(db, filter, 1_000_000, resolution, first(100, BigInt(one[99].id as string)))
    const elapsed = Date.now() - started
    expect(one.map((r) => String(r.id))).toEqual(Array.from({ length: 100 }, (_, i) => String(i + 1)))
    expect(two.map((r) => String(r.id))).toEqual(Array.from({ length: 100 }, (_, i) => String(i + 101)))
    expect(elapsed).toBeLessThan(500)
  })

  test('vs_accounts of one entry: the page is found by the indexes, not by reading the table', async () => {
    const filter = filterOfParams({ vs_accounts: [account(LIVE)] })
    const resolution = await resolveFilter(db, filter, [vsRoutingResolver])
    const started = Date.now()
    const rows = await selectEventRows(db, filter, 1_000_000, resolution, first(100))
    expect(rows).toHaveLength(100)
    expect(Date.now() - started).toBeLessThan(500)
  })
})
