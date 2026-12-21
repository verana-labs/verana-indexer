import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M5B_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(900000)

// biome-ignore lint/suspicious/noExplicitAny: tests read the body freely
type Any = any

let fx: ApiFixture
let last = 0

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M5B_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
}, 900000)
afterAll(async () => {
  await fx?.close()
})

const ids = (r: Any): string[] => r.json.accreditations.map((a: Any) => a.id)

async function statementsOf(f: () => Promise<unknown>): Promise<string[]> {
  const sqls: string[] = []
  const on = (q: { sql: string }): void => void sqls.push(q.sql)
  fx.t.db.on('query', on)
  try {
    await f()
  } finally {
    fx.t.db.removeListener('query', on)
  }
  return sqls
}

describe('accreditation_state=EXPIRED lists the live and the deleted entries that ended EXPIRED, with no include_deleted', () => {
  test('both kinds are listed, and no other state lists a deleted entry', async () => {
    const all = (await fx.get('/v5/accreditation/list?include_deleted=true&limit=1024')).json.accreditations
    const live = all.filter((a: Any) => !a.deleted && a.accreditation_state === 'EXPIRED').map((a: Any) => a.id)
    const ended = all.filter((a: Any) => a.deleted && a.accreditation_state === 'EXPIRED').map((a: Any) => a.id)
    expect(live.length).toBeGreaterThan(0)
    expect(ended.length).toBeGreaterThan(0)
    const got = await fx.get('/v5/accreditation/list?accreditation_state=EXPIRED&limit=1024')
    expect(ids(got)).toEqual([...live, ...ended].sort((a, b) => Number(b) - Number(a)))
    expect(
      ids(await fx.get('/v5/accreditation/list?accreditation_state=EXPIRED&include_deleted=false&limit=1024'))
    ).toEqual(ids(got))
    const active = await fx.get('/v5/accreditation/list?accreditation_state=ACTIVE&limit=1024')
    expect(active.json.accreditations.every((a: Any) => !a.deleted)).toBe(true)
  })
})

describe('a state filter at a past block is one statement over the versioned rows', () => {
  test('the page statement carries the flag predicate', async () => {
    const past = Math.floor(last / 2)
    const sqls = await statementsOf(() =>
      fx.get('/v5/accreditation/list?barred=true&limit=5', { 'At-Block-Height': String(past) })
    )
    const page = sqls.filter((s) => /from "accreditation_v" as "a"/i.test(s) && /order by "a"\."entry_id"/i.test(s))
    expect(page).toHaveLength(1)
    expect(page[0]).toContain('unrepaid_slash')
  })
})

describe('a request reads the state of its entries once', () => {
  test('Get with a corporation reads the shadow and the creation path once and takes the block time from the state', async () => {
    // An entry with no validator: an ancestor's state is a second read, of another entry
    const id = (
      await fx.t
        .db('accreditation_shadow')
        .where('live', true)
        .whereNull('validator_accreditation_id')
        .orderBy('entry_id')
        .first('entry_id')
    ).entry_id
    const sqls = await statementsOf(() => fx.get(`/v5/accreditation/get/${id}?for_corporation_id=1`))
    const count = (re: RegExp): number => sqls.filter((s) => re.test(s)).length
    expect(count(/from "accreditation_shadow"/i)).toBe(1)
    expect(count(/activity_items/i)).toBe(1)
    expect(count(/from "blocks"/i)).toBe(0)
    expect(count(/"processed_time_ns" from "indexer_state"/i)).toBe(0)
  })

  test('a list page reads them once as well, the block time from the state', async () => {
    const sqls = await statementsOf(() => fx.get('/v5/accreditation/list?for_corporation_id=1&limit=1024'))
    const count = (re: RegExp): number => sqls.filter((s) => re.test(s)).length
    expect(count(/from "accreditation_shadow"/i)).toBe(1)
    expect(count(/activity_items/i)).toBe(1)
    expect(count(/from "blocks"/i)).toBe(0)
  })
})

// Last: it empties the shadow
describe('the head reads the versions for an entry with no shadow row', () => {
  test('every state filter lists the same entries with the shadow emptied', async () => {
    const queries = [
      'accreditation_state=ACTIVE',
      'accreditation_state=EXPIRED',
      'accreditation_state=BARRED',
      'accreditation_state=PENDING',
      'barred=true',
      'barred=false',
      'renewal_pending=true',
      'only_valid=true',
    ]
    const before = await Promise.all(queries.map((q) => fx.get(`/v5/accreditation/list?${q}&limit=1024`)))
    await fx.t.db('accreditation_shadow').delete()
    const after = await Promise.all(queries.map((q) => fx.get(`/v5/accreditation/list?${q}&limit=1024`)))
    queries.forEach((q, i) => {
      expect({ q, status: after[i].status }).toEqual({ q, status: 200 })
      expect({ q, ids: ids(after[i]) }).toEqual({ q, ids: ids(before[i]) })
    })
    expect(before.some((r) => ids(r).length > 0)).toBe(true)
  })
})
