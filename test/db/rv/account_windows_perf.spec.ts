import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { accountWindows } from '../../../src/modules/vs/account_history'
import { applyMigrations, openEmptyDb } from '../core/harness'

jest.setTimeout(300_000)

// 20,000 entries with 1 to 3 versions each (40,001 versions in all), four in five with an account
const ENTRIES = 20_000
let db: Knex
let close: () => Promise<void>

const account = (n: number): string => `verana1${n.toString().padStart(38, 'q')}`

beforeAll(async () => {
  const opened = await openEmptyDb()
  db = opened.db
  close = opened.close
  await applyMigrations(db)
  const rows: { e: number; f: number; t: number | null; a: string }[] = []
  for (let e = 1; e <= ENTRIES; e++) {
    const versions = 1 + (e % 3)
    for (let v = 0; v < versions; v++) {
      const held = e % 5 !== 0
      const a = !held ? '' : v === 0 && e % 3 === 0 ? account(1_000_000 + e) : account(e)
      rows.push({ e, f: 10 + v * 100, t: v === versions - 1 ? null : 10 + (v + 1) * 100, a })
    }
  }
  for (let i = 0; i < rows.length; i += 20_000) {
    const part = rows.slice(i, i + 20_000)
    await db.raw(
      `INSERT INTO verifiable_service_v (entry_id, valid_from, valid_to, id, corporation_id, vid, vs_account, msg_types, period, spend_limit, fee_spend_limit, created, modified)
       SELECT e, f, t, e, 1 + e / 10, 'did:web:s' || e, a, '{}', NULL, '[]', '[]', 0, 0
       FROM unnest(?::int8[], ?::int8[], ?::int8[], ?::text[]) AS x(e, f, t, a)`,
      [part.map((r) => r.e), part.map((r) => r.f), part.map((r) => r.t), part.map((r) => r.a)]
    )
  }
  await db.raw('VACUUM ANALYZE verifiable_service_v')
})

afterAll(async () => {
  await close?.()
})

// the statement as it was before the index condition
const reference = async (accounts: string[]): Promise<string[]> =>
  (
    (await db('verifiable_service_v')
      .whereRaw('vs_account = any(?)', [accounts])
      .orderBy(['entry_id', 'valid_from'])
      .select('entry_id', 'vs_account', 'valid_from', 'valid_to')) as Record<string, unknown>[]
  ).map((r) => `${r.entry_id}|${r.vs_account}|${r.valid_from}|${r.valid_to === null ? null : Number(r.valid_to) - 1}`)

const windows = async (accounts: string[]): Promise<string[]> =>
  (await accountWindows(db, accounts)).map((w) => `${w.entry}|${w.account}|${w.from}|${w.until}`)

describe('accountWindows on a large table', () => {
  test('10,000 accounts are read in under 500 ms', async () => {
    const accounts = Array.from({ length: 10_000 }, (_, i) => account(1 + i))
    const started = Date.now()
    const found = await windows(accounts)
    expect(Date.now() - started).toBeLessThan(500)
    expect(found.length).toBeGreaterThan(8_000)
  })

  test('the rows and their order are those of the statement without the index condition', async () => {
    const lists = [
      Array.from({ length: 10_000 }, (_, i) => account(1 + i)),
      Array.from({ length: 150 }, (_, i) => account(1 + i * 7)),
      [account(3), account(1_000_003), account(3)],
      Array.from({ length: 500 }, (_, i) => account(5_000_000 + i)),
    ]
    for (const accounts of lists) expect(await windows(accounts)).toEqual(await reference(accounts))
  })
})
