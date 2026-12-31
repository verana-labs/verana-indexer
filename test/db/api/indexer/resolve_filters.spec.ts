import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import {
  type Filter,
  filterOfParams,
  type Resolution,
  resolveFilter,
  resolveFilters,
} from '../../../../src/api/indexer/selection'
import { vsRoutingResolver } from '../../../../src/api/verifiable-service/routing'
import { applyMigrations, openEmptyDb } from '../../core/harness'

function prng(seed: number): () => number {
  let s = seed >>> 0
  return () => {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0
    return s / 4294967296
  }
}

const rand = prng(20261225)
const chance = (p: number): boolean => rand() < p
const subset = <T>(list: T[], p: number): T[] => list.filter(() => chance(p))

const ENTRIES = ['1', '2', '3', '4', '5', '6', '7', '8']
const UNKNOWN_ENTRY = '4000'
const UNSTORABLE = '99999999999999999999'
const CORPS = ['1', '2', '3', '4', '5']
const ACCOUNTS = Array.from({ length: 6 }, (_, i) => `verana1${String(i + 1).padStart(38, 'q')}`)
const UNHELD = `verana1${'z'.repeat(38)}`
const VIDS = [...ENTRIES.flatMap((e) => [`did:e${e}`, `did:e${e}:old`]), 'did:shared', 'did:nobody']

let db: Knex
let close: () => Promise<void>

beforeAll(async () => {
  const opened = await openEmptyDb()
  db = opened.db
  close = opened.close
  await applyMigrations(db)
  await db.raw('CREATE TABLE blocks_p0 PARTITION OF blocks FOR VALUES FROM (0) TO (1000)')
  await db.raw(
    `INSERT INTO blocks (height, time_ns, hash, tx_count, segment) SELECT g, g * 1000, 'AA', 0, 1 FROM generate_series(1, 80) g`
  )
  let id = 0
  for (const e of ENTRIES.map(Number)) {
    const corporation = 1 + (e % 4)
    const versions = [
      { from: 1 + e, to: 20 + e, account: ACCOUNTS[e % 6] },
      { from: 20 + e, to: null, account: e % 3 === 0 ? '' : ACCOUNTS[(e + 1) % 6] },
    ]
    for (const v of versions) {
      await db.raw(
        `INSERT INTO verifiable_service_v (entry_id, valid_from, valid_to, id, corporation_id, vid, vs_account, msg_types, period, spend_limit, fee_spend_limit, created, modified)
         VALUES (?, ?, ?, ?, ?, ?, ?, '{}', NULL, '[]', '[]', 0, 0)`,
        [e, v.from, v.to, ++id, corporation, `did:e${e}`, v.account]
      )
    }
    // the former identifier of odd entries has a transition window, that of even ones none
    await db.raw(
      `INSERT INTO vid_history (vs_id, vid, acquired_at, acquired_height, replaced_at, replaced_height, transition_until)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      [e, `did:e${e}:old`, e * 1000, e, (20 + e) * 1000, 20 + e, (e % 2 === 1 ? 30 + e : 20 + e) * 1000]
    )
    await db.raw('INSERT INTO vid_history (vs_id, vid, acquired_at, acquired_height) VALUES (?, ?, ?, ?)', [
      e,
      `did:e${e}`,
      (20 + e) * 1000,
      20 + e,
    ])
  }
  await db.raw(
    `INSERT INTO vid_history (vs_id, vid, acquired_at, acquired_height, replaced_at, replaced_height, transition_until)
     VALUES (1, 'did:shared', 50000, 50, 60000, 60, 70000), (2, 'did:shared', 61000, 61, 65000, 65, 65000)`
  )
})

afterAll(async () => {
  await close?.()
})

const sorted = <T>(list: T[]): T[] => [...list].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))

// the owners of `vs_ids` and the entries of the corporations come in no fixed order from the statement
const normal = (r: Resolution): Resolution => ({
  ...r,
  vsOwners: sorted(r.vsOwners),
  corporationEntries: sorted(r.corporationEntries),
})

const alone = (filters: Filter[]): Promise<Resolution[]> =>
  Promise.all(filters.map((f) => resolveFilter(db, f, [vsRoutingResolver])))

const handmade: Filter[] = [
  filterOfParams({}),
  filterOfParams({ vs_ids: [] }),
  filterOfParams({ vs_ids: ['1', '2', UNKNOWN_ENTRY] }),
  filterOfParams({ vs_ids: [UNSTORABLE, '3'] }),
  filterOfParams({ vs_ids: [UNSTORABLE] }),
  filterOfParams({ vids: [] }),
  filterOfParams({ vids: ['did:shared'] }),
  filterOfParams({ vids: ['did:e1', 'did:e1:old', 'did:e2:old', 'did:nobody'] }),
  filterOfParams({ vs_accounts: [] }),
  filterOfParams({ vs_accounts: [ACCOUNTS[0], ACCOUNTS[1], UNHELD] }),
  filterOfParams({ vs_accounts: [ACCOUNTS[1]] }),
  filterOfParams({ corporation_id: '2' }),
  filterOfParams({ corporation_id: UNSTORABLE }),
  filterOfParams({ corporation_ids: ['1', '2', '5'] }),
  filterOfParams({ corporation_id: '3', corporation_ids: ['3', '4'] }),
  filterOfParams({
    vs_ids: ['1', '4'],
    vids: ['did:shared', 'did:e3:old'],
    vs_accounts: [ACCOUNTS[0], ACCOUNTS[2]],
    corporation_ids: ['2', '3'],
  }),
  filterOfParams({ exchange_ids: ['abc'], accounts: [ACCOUNTS[0]], network: true }),
]

const randomFilter = (): Filter => {
  const params: Record<string, unknown> = {}
  if (chance(0.4)) params.vs_ids = chance(0.1) ? [] : subset([...ENTRIES, UNKNOWN_ENTRY, UNSTORABLE], 0.3)
  if (chance(0.4)) params.vids = chance(0.1) ? [] : subset(VIDS, 0.15)
  if (chance(0.4)) params.vs_accounts = chance(0.1) ? [] : subset([...ACCOUNTS, UNHELD], 0.4)
  if (chance(0.25)) params.corporation_id = CORPS[Math.floor(rand() * CORPS.length)]
  if (chance(0.3)) params.corporation_ids = chance(0.1) ? [] : subset(CORPS, 0.4)
  if (chance(0.2)) params.network = true
  return filterOfParams(params)
}

describe('resolveFilters', () => {
  test('gives each filter the resolution it gets alone', async () => {
    const filters = [...handmade, ...Array.from({ length: 150 }, randomFilter)]
    const together = await resolveFilters(db, filters, [vsRoutingResolver])
    const each = await alone(filters)
    expect(together.map(normal)).toEqual(each.map(normal))
    // the comparison is not vacuous
    expect(each.filter((r) => r.vidRows.length > 0).length).toBeGreaterThan(20)
    expect(each.filter((r) => r.accountRows.length > 0).length).toBeGreaterThan(20)
    expect(each.filter((r) => r.corporationEntries.length > 0).length).toBeGreaterThan(20)
    expect(each.filter((r) => r.vsOwners.length > 0).length).toBeGreaterThan(20)
    expect(each.some((r) => r.vidRows.some((v) => v.to !== null))).toBe(true)
    expect(each.some((r) => r.vidRows.some((v) => v.owner !== null))).toBe(true)
  })

  test('the answer does not depend on which filters share the call', async () => {
    const filters = Array.from({ length: 60 }, randomFilter)
    const each = (await alone(filters)).map(normal)
    for (let from = 0; from < filters.length; from += 7) {
      const part = filters.slice(from, from + 7)
      expect((await resolveFilters(db, part, [vsRoutingResolver])).map(normal)).toEqual(each.slice(from, from + 7))
    }
  })

  test('without a resolver nothing is resolved', async () => {
    const found = await resolveFilters(db, handmade, [])
    for (const r of found) expect(r).toEqual({ vsOwners: [], vidRows: [], accountRows: [], corporationEntries: [] })
  })

  test('the number of statements does not depend on the number of filters', async () => {
    const count = async (filters: Filter[]): Promise<number> => {
      let statements = 0
      const on = (): void => void statements++
      db.on('query', on)
      try {
        await resolveFilters(db, filters, [vsRoutingResolver])
      } finally {
        db.removeListener('query', on)
      }
      return statements
    }
    const one = await count([
      filterOfParams({ vs_ids: ['1'], vids: ['did:e1:old'], vs_accounts: [ACCOUNTS[0]], corporation_id: '2' }),
    ])
    const many = await count(
      Array.from({ length: 1000 }, (_, i) =>
        filterOfParams({
          vs_ids: [String(1 + (i % 8))],
          vids: [`did:e${1 + (i % 8)}:old`, `did:x${i}`],
          vs_accounts: [ACCOUNTS[i % 6], `verana1${String(1000 + i).padStart(38, 'q')}`],
          corporation_id: String(1 + (i % 5)),
        })
      )
    )
    expect(one).toBeGreaterThan(0)
    expect(many).toBe(one)
  })
})
