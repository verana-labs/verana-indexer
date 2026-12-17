import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import type { ApiFixture } from '../harness'
import { openVsFixture } from '../vs/fixture'

jest.setTimeout(180000)

let fx: ApiFixture
interface Event {
  id: string
  height: string
  entity_type: string
  entity_key: string
  vs_ids: string[]
  network: boolean
}

let events: Event[] = []

// every event of the recording, page by page
async function everything(query = ''): Promise<typeof events> {
  const out: typeof events = []
  for (let after = ''; ; ) {
    const r = await fx.get(`/v5/indexer/events?limit=1024${query}${after}`)
    expect(r.status).toBe(200)
    out.push(...r.json.events)
    if (r.json.events.length < 1024) return out
    after = `&after_id=${r.json.next_after_id}`
  }
}

beforeAll(async () => {
  fx = await openVsFixture()
  events = await everything()
})
afterAll(async () => {
  await fx?.close()
})

const groupItems = (key: string) => events.filter((e) => e.entity_type === 'GROUP' && e.entity_key === key)

describe('network is true when the expanded vs_ids are empty', () => {
  test('an event of the council group is network scope: vs_ids [] and network true', () => {
    const council = groupItems('1')
    expect(council.length).toBeGreaterThan(0)
    for (const e of council) expect([e.vs_ids, e.network]).toEqual([[], true])
  })

  test('an event of a corporation group routes to every entry of the corporation: network false', async () => {
    const group = groupItems('2')
    expect(group.length).toBeGreaterThan(0)
    for (const e of group) {
      const owned = (
        await fx.t
          .db('verifiable_service_v')
          .where('corporation_id', '1')
          .where('valid_from', '<=', String(e.height))
          .distinct('entry_id')
      )
        .map((r) => String(r.entry_id))
        .sort((a, b) => Number(a) - Number(b))
      expect(owned.length).toBeGreaterThan(0)
      expect([e.vs_ids, e.network]).toEqual([owned, false])
    }
  })

  test('every event serves network as vs_ids empty, and network=true selects exactly those', async () => {
    for (const e of events) expect(e.network).toBe(e.vs_ids.length === 0)
    const selected = await everything('&network=true')
    expect(selected.map((e) => e.id)).toEqual(events.filter((e) => e.vs_ids.length === 0).map((e) => e.id))
    expect(selected.length).toBeGreaterThan(0)
    expect(selected.length).toBeLessThan(events.length)
  })
})
