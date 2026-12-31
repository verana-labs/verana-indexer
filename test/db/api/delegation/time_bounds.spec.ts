import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M4_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(600000)

let fx: ApiFixture

beforeAll(async () => {
  const files = [path.join(M4_DIR, 'seg1.jsonl.gz')]
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const EARLY = ['0001-01-01T00:00:00Z', '1677-09-20T00:00:00Z']
const LATE = ['2263-01-01T00:00:00Z', '2999-01-01T00:00:00Z', '9999-12-31T23:59:59Z']

const LISTS: { route: string; field: string; lower: string; upper?: string }[] = [
  { route: 'fee-payments', field: 'fee_payments', lower: 'min_time', upper: 'max_time' },
  { route: 'sponsor-failures', field: 'sponsor_failures', lower: 'min_time', upper: 'max_time' },
  { route: 'delegate-authorizations', field: 'delegate_authorizations', lower: 'modified_after' },
  { route: 'fee-grants', field: 'fee_grants', lower: 'modified_after' },
  { route: 'sponsorships', field: 'sponsorships', lower: 'modified_after' },
]

async function ids(route: string, field: string, query: string): Promise<string[]> {
  const res = await fx.get(`/v5/delegation/${route}?limit=1024${query ? `&${query}` : ''}`)
  expect([route, query, res.status]).toEqual([route, query, 200])
  return res.json[field].map((r: { id: string }) => r.id)
}

describe('times outside the stored range answer from the data, never 500', () => {
  test.each(LISTS)('$route: an early lower bound keeps every row, a late one none', async ({ route, field, lower }) => {
    const all = await ids(route, field, '')
    expect(all.length).toBeGreaterThan(0)
    for (const t of EARLY) expect(await ids(route, field, `${lower}=${encodeURIComponent(t)}`)).toEqual(all)
    for (const t of LATE) expect(await ids(route, field, `${lower}=${encodeURIComponent(t)}`)).toEqual([])
  })

  test.each(LISTS.filter((l) => l.upper))('$route: an early upper bound keeps no row, a late one every row', async ({
    route,
    field,
    upper,
  }) => {
    const all = await ids(route, field, '')
    for (const t of EARLY) expect(await ids(route, field, `${upper}=${encodeURIComponent(t)}`)).toEqual([])
    for (const t of LATE) expect(await ids(route, field, `${upper}=${encodeURIComponent(t)}`)).toEqual(all)
  })
})
