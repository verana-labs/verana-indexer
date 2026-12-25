import { toBech32 } from '@cosmjs/encoding'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { EntryOwner, RoutingResolver, VidRow } from '../../../../src/api/indexer/routing'
import {
  type Filter,
  matches,
  NO_RESOLUTION,
  type RoutedItem,
  resolveFilter,
  routedOfRow,
  selectEventRows,
  whereSql,
} from '../../../../src/api/indexer/selection'
import { openTestDb, type TestDb } from '../../core/harness'

// A small deterministic generator
function prng(seed: number): () => number {
  let s = seed >>> 0
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0
    return s / 4294967296
  }
}

const rand = prng(20261216)
const pick = <T>(list: T[]): T => list[Math.floor(rand() * list.length)]
const chance = (p: number): boolean => rand() < p
const subset = <T>(list: T[], p: number): T[] => list.filter(() => chance(p))

const ACCOUNTS = [1, 2, 3, 4].map((n) => toBech32('verana', new Uint8Array(20).fill(n)))
const ENTRIES = ['1', '2', '3', '4', '5', '6', '7', '8']
const CORPS = ['1', '2', '3', '4']
const REFS = ['1', '2', '3', '4', '5', '6']
const VIDS = ['did:a', 'did:b', 'did:c']
const EXCHANGES = ['AB', 'cd', 'Ef', 'gh']
const COUNT = 400
const LAST = 60

const owners: EntryOwner[] = ENTRIES.map((e, i) => ({ entry: e, corporation: String((i % 4) + 1), from: i * 3 }))
const vidRows: VidRow[] = [
  { ref: '1', entry: '1', vid: 'did:a', from: 1, to: 20 },
  { ref: '2', entry: '1', vid: 'did:b', from: 21, to: null },
  { ref: '3', entry: '2', vid: 'did:a', from: 30, to: null },
  { ref: '4', entry: '3', vid: 'did:c', from: 5, to: 40 },
  { ref: '5', entry: '5', vid: 'did:a', from: 10, to: 10 },
  { ref: '6', entry: '8', vid: 'did:c', from: 12, to: null },
]

const testResolver: RoutingResolver = {
  async owners(_db, q) {
    return owners.filter(
      (o) => (q.entries?.includes(o.entry) ?? false) || (q.corporations?.includes(o.corporation) ?? false)
    )
  },
  async vidRows(_db, q) {
    return vidRows.filter(
      (r) =>
        (q.vids?.includes(r.vid) ?? false) ||
        (q.entries?.includes(r.entry) ?? false) ||
        (q.refs?.includes(r.ref) ?? false)
    )
  },
}

const list = (items: string[]): string[] => (chance(0.12) ? [] : items)

function randomFilter(): Filter {
  const f: Filter = {}
  if (chance(0.4)) f.vsIds = list(subset(ENTRIES, 0.3))
  if (chance(0.3)) f.vids = list(subset(VIDS, 0.5))
  if (chance(0.25)) f.corporationId = pick(CORPS)
  if (chance(0.3)) f.corporationIds = list(subset(CORPS, 0.4))
  if (chance(0.25)) f.exchangeIds = list(subset(EXCHANGES, 0.4).map((e) => e.toLowerCase()))
  if (chance(0.25)) f.accounts = list(subset(ACCOUNTS, 0.4))
  if (chance(0.3)) f.network = chance(0.7)
  return f
}

let t: TestDb
let items: RoutedItem[]

beforeAll(async () => {
  t = await openTestDb({}, [])
  const rows = Array.from({ length: COUNT }, (_, i) => {
    const corpAll = chance(0.2)
    return {
      id: String(i + 1),
      height: String(1 + Math.floor(rand() * LAST)),
      time_ns: '0',
      origin: 'TX',
      signer: chance(0.4) ? pick(ACCOUNTS) : null,
      corporation_id: chance(0.3) ? pick(CORPS) : null,
      entity_type: 'X',
      entity_key: String(i),
      vs_ids: subset(ENTRIES, 0.15),
      corporation_ids: subset(CORPS, 0.2),
      corp_all: corpAll,
      vid_refs: subset(REFS, 0.12),
      accounts: subset(ACCOUNTS, 0.2),
      exchange_id: chance(0.3) ? pick(EXCHANGES) : null,
      network: chance(0.15),
    }
  })
  await t.db('activity_items').insert(rows)
  items = rows.map(routedOfRow)
})

afterAll(async () => {
  await t.close()
})

const sqlIds = async (filter: Filter, height: number, resolution: Awaited<ReturnType<typeof resolveFilter>>) =>
  (
    await t
      .db('activity_items')
      .select('id')
      .where(whereSql(filter, height, resolution))
      .orderBy('id')
  ).map((r) => String(r.id))

describe('B40 whereSql and matches select the same events', () => {
  test('many random filters with a resolver (fixed seed)', async () => {
    let selected = 0
    let nonEmpty = 0
    for (let n = 0; n < 500; n++) {
      const filter = randomFilter()
      const height = chance(0.7) ? LAST : 1 + Math.floor(rand() * LAST)
      const resolution = await resolveFilter(t.db, filter, [testResolver])
      const expected = items.filter((i) => i.height <= height && matches(i, filter, resolution)).map((i) => i.id)
      const got = await sqlIds(filter, height, resolution)
      expect({ filter, height, ids: got }).toEqual({ filter, height, ids: expected })
      selected += got.length
      if (got.length > 0) nonEmpty++
    }
    // the property is not vacuous: most filters select something, some select nothing
    expect(nonEmpty).toBeGreaterThan(250)
    expect(nonEmpty).toBeLessThan(500)
    expect(selected).toBeGreaterThan(2000)
  })

  test('many random filters with no resolver: direct columns only', async () => {
    for (let n = 0; n < 300; n++) {
      const filter = randomFilter()
      const resolution = await resolveFilter(t.db, filter, [])
      expect(resolution).toBe(NO_RESOLUTION)
      const expected = items.filter((i) => matches(i, filter, resolution)).map((i) => i.id)
      expect(await sqlIds(filter, LAST, resolution)).toEqual(expected)
    }
  })

  test('the resolver changes the answer for vid, corporation and corp_all filters', async () => {
    const filter: Filter = { vids: ['did:a'] }
    const withResolver = await sqlIds(filter, LAST, await resolveFilter(t.db, filter, [testResolver]))
    const without = await sqlIds(filter, LAST, NO_RESOLUTION)
    expect(without).toEqual([])
    expect(withResolver.length).toBeGreaterThan(0)
    const corp: Filter = { corporationId: '2' }
    const direct = await sqlIds(corp, LAST, NO_RESOLUTION)
    const expanded = await sqlIds(corp, LAST, await resolveFilter(t.db, corp, [testResolver]))
    expect(expanded.length).toBeGreaterThan(direct.length)
    expect(direct.every((id) => expanded.includes(id))).toBe(true)
  })
})

describe('a page read from the first events after the cursor', () => {
  const page = (limit: number, afterId: bigint | null, afterBlockHeight = 0n) => ({
    kind: 'after-id' as const,
    limit,
    afterId,
    afterBlockHeight,
  })

  test('the ids read up to an id are the ids the indexes find up to it (fixed seed)', async () => {
    for (let n = 0; n < 300; n++) {
      const filter = randomFilter()
      const resolution = await resolveFilter(t.db, filter, [testResolver])
      const through = BigInt(1 + Math.floor(rand() * COUNT))
      const expected = items.filter((i) => BigInt(i.id) <= through && matches(i, filter, resolution)).map((i) => i.id)
      const got = (
        await t
          .db('activity_items')
          .select('id')
          .where(whereSql(filter, LAST, resolution, null, through))
          .orderBy('id')
      ).map((r) => String(r.id))
      expect({ filter, through, ids: got }).toEqual({ filter, through, ids: expected })
    }
  })

  test('every page equals the matches after the cursor, whatever the size of the first read', async () => {
    let probed = 0
    for (let n = 0; n < 400; n++) {
      const filter = randomFilter()
      const height = chance(0.7) ? LAST : 1 + Math.floor(rand() * LAST)
      const resolution = await resolveFilter(t.db, filter, [testResolver])
      const limit = pick([1, 3, 10, 50])
      const afterId = chance(0.5) ? null : BigInt(Math.floor(rand() * COUNT))
      const afterHeight = chance(0.3) ? BigInt(Math.floor(rand() * LAST)) : 0n
      const expected = items
        .filter(
          (i) =>
            i.height <= height &&
            i.height > Number(afterHeight) &&
            (afterId === null || BigInt(i.id) > afterId) &&
            matches(i, filter, resolution)
        )
        .map((i) => i.id)
        .slice(0, limit)
      for (const size of [1, 5, 40, 1000]) {
        const rows = await selectEventRows(t.db, filter, height, resolution, page(limit, afterId, afterHeight), size)
        expect({ filter, height, limit, afterId, afterHeight, size, ids: rows.map((r) => String(r.id)) }).toEqual({
          filter,
          height,
          limit,
          afterId,
          afterHeight,
          size,
          ids: expected,
        })
      }
      if (expected.length > 0) probed++
    }
    expect(probed).toBeGreaterThan(200)
  })
})
