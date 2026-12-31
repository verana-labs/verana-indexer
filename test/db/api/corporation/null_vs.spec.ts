// A corporation that has named no identifier has `vs_id` null: every reader serves it and evaluates no entry for it
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { SqlStreamReads } from '../../../../src/resolver/stream'
import { overrideOpenResolver } from '../../../helper/trust_open'
import type { ApiFixture } from '../harness'
import { openVsFixture } from '../vs/fixture'

const NO_NAMES = { service_name: null, controller_name: null, controller_kind: null, trusted: null }

let fx: ApiFixture

// biome-ignore lint/suspicious/noExplicitAny: rows of the fixture
const rows = async (sql: string, bindings: string[] = []): Promise<any[]> => (await fx.t.db.raw(sql, bindings)).rows

const ok = async (path: string, headers: Record<string, string> = {}) => {
  const reply = await fx.get(path, headers)
  expect({ path, status: reply.status, error: reply.status === 200 ? null : reply.text }).toEqual({
    path,
    status: 200,
    error: null,
  })
  return reply.json
}

beforeAll(async () => {
  fx = await openVsFixture()
  // corporations 1 and 2 own no entry at all; corporation 4 owns entries and has named none of them
  await rows('UPDATE verifiable_service_v SET corporation_id = 3 WHERE entry_id IN (1, 2)')
  await rows('UPDATE corporation_v SET vs_id = NULL WHERE entry_id IN (1, 2, 4)')
}, 200000)

afterAll(async () => {
  overrideOpenResolver(null)
  await fx.close()
})

describe('corporation methods', () => {
  test('get serves vs_id and vid null, no trust_data and four null names', async () => {
    for (const id of ['1', '4']) {
      const { corporation } = await ok(`/v5/corporation/get/${id}?trust_data=summary`)
      expect([corporation.vs_id, corporation.vid, corporation.resolved_names]).toEqual([null, null, NO_NAMES])
      expect(corporation).not.toHaveProperty('trust_data')
    }
    expect((await ok('/v5/corporation/get/1')).corporation.verifiable_service_count).toBe(0)
  })

  test('list serves them among the others', async () => {
    const { corporations } = await ok('/v5/corporation/list?limit=1024&trust_data=summary')
    const own = corporations.find((c: { id: string }) => c.id === '2')
    expect([own.vs_id, own.vid, own.resolved_names]).toEqual([null, null, NO_NAMES])
    expect(own).not.toHaveProperty('trust_data')
  })
})

describe('trusted and q filters', () => {
  const ids = async (query: string): Promise<string[]> =>
    // one block behind the head, so no value another test derived is served
    (await ok(`/v5/corporation/list?limit=1024&${query}`, { 'At-Block-Height': '960' })).corporations
      .map((c: { id: string }) => c.id)
      .sort()

  beforeAll(() => {
    // only entry 5 is trusted; every identifier holds the text "did"
    overrideOpenResolver(
      async () =>
        ({
          cx: { entry: async (id: string) => ({ currentVid: `did:web:${id}.test` }) },
          trustedOf: async (id: string) => id === '5',
          namesOf: async () => null,
        }) as never
    )
  })
  afterAll(() => overrideOpenResolver(null))

  test('trusted true leaves them out, trusted false keeps them, q leaves them out; a repeat answers the same', async () => {
    const all = await ids('')
    for (let run = 0; run < 2; run++) {
      expect(await ids('trusted=true')).toEqual(['5'])
      expect(await ids('trusted=false')).toEqual(all.filter((id) => id !== '5'))
      expect(await ids('q=did:web')).toEqual(all.filter((id) => !['1', '2', '4'].includes(id)))
      expect(await ids('trusted=false&q=did:web')).toEqual(all.filter((id) => !['1', '2', '4', '5'].includes(id)))
    }
  })

  test('trusted false keeps them when no candidate names an entry', async () => {
    const [{ policy_address }] = await rows(
      'SELECT policy_address FROM corporation_v WHERE valid_to IS NULL AND entry_id = 1'
    )
    expect(await ids(`policy_address=${policy_address}&trusted=false`)).toEqual(['1'])
    expect(await ids(`policy_address=${policy_address}&trusted=true`)).toEqual([])
  })
})

describe('the other readers of Corporation.vs_id', () => {
  const byCorporation = (items: { corporation_id?: string | null }[], id: string) =>
    items.find((m) => m.corporation_id === id)

  test('council members and validator seats of such a corporation carry no trust_data', async () => {
    const { council } = await ok('/v5/council/get?trust_data=summary')
    const member = byCorporation(council.member_corporations, '2')
    expect(member).toBeDefined()
    expect(member).not.toHaveProperty('trust_data')
    const { validators } = await ok('/v5/council/validators?trust_data=summary')
    expect(validators[0].validator.corporation_id).toBe('1')
    expect(validators[0]).not.toHaveProperty('trust_data')
  })

  test('corporations by member carries no trust_data for it', async () => {
    const [{ address }] = await rows(
      `SELECT m.address FROM group_members m JOIN policy_map p ON p.group_id = m.group_id
       WHERE p.corporation_id = 1 AND m.valid_to IS NULL LIMIT 1`
    )
    const { memberships } = await ok(`/v5/group/corporations-by-member?account=${address}&trust_data=summary`)
    const own = byCorporation(memberships, '1')
    expect(own).toBeDefined()
    expect(own).not.toHaveProperty('trust_data')
  })

  test('the snapshot of an entry whose owner has no vs_id', async () => {
    const snapshot = await ok('/v5/indexer/snapshot?vs_id=13')
    const [corporation] = snapshot.corporations
    expect([corporation.id, corporation.vs_id, corporation.vid, corporation.resolved_names]).toEqual([
      '4',
      null,
      null,
      NO_NAMES,
    ])
    expect(snapshot.verifiable_services[0].corporation_identifier).toBe(false)
  })

  test('an entry of that corporation is not its identifier', async () => {
    const { verifiable_service } = await ok('/v5/verifiable-service/get/4')
    expect(verifiable_service.corporation_identifier).toBe(false)
  })

  test('the corporation section of Resolve serves vsId and vid null', async () => {
    const [{ vid }] = await rows('SELECT vid FROM verifiable_service_v WHERE valid_to IS NULL AND entry_id = 13')
    const reply = await fetch(`${fx.base}/v5/verifiable-trust/resolve`, {
      method: 'POST',
      body: JSON.stringify({ did: vid, corporation: {} }),
    })
    expect(reply.status).toBe(200)
    const { corporation } = (await reply.json()) as { corporation: Record<string, unknown> }
    expect([corporation.id, corporation.vsId, corporation.vid]).toEqual(['4', null, null])
  })

  test('the stream reads give no entry', async () => {
    const [{ height, time_ns }] = await rows('SELECT height, time_ns FROM blocks ORDER BY height DESC LIMIT 1')
    const reads = new SqlStreamReads(fx.t.db, { height: Number(height), timeNs: BigInt(time_ns), head: true })
    expect(await reads.corporationVsId('1')).toBeNull()
    expect(((await reads.corporation('1', false)) as { vsId: unknown }).vsId).toBeNull()
  })

  test('a participant of an ecosystem with no vs_id has vs_id and vid null', async () => {
    const ecosystems = await rows('SELECT entry_id FROM ecosystem_v WHERE valid_to IS NULL ORDER BY entry_id')
    let found: { id: string; ecosystem: string } | null = null
    for (const e of ecosystems) {
      const { participants } = await ok(`/v5/ecosystem/participants?ecosystem_id=${e.entry_id}`)
      if (participants.length > 0) {
        found = { id: participants[0].corporation_id, ecosystem: String(e.entry_id) }
        break
      }
    }
    expect(found).not.toBeNull()
    const { id, ecosystem } = found as { id: string; ecosystem: string }
    await rows('UPDATE corporation_v SET vs_id = NULL WHERE entry_id = ?::int8', [id])
    const { participants } = await ok(`/v5/ecosystem/participants?ecosystem_id=${ecosystem}&trust_data=summary`)
    const own = participants.find((p: { corporation_id: string }) => p.corporation_id === id)
    expect([own.vs_id, own.vid]).toEqual([null, null])
    expect(own).not.toHaveProperty('trust_data')
  })
})

describe('events of a corporation that owns no entry', () => {
  test('they have vs_ids [] and network false, and are selected by its id and not by network', async () => {
    const [{ id }] = await rows('SELECT max(id) + 1 AS id FROM activity_items')
    const change = { id: String(id), height: 961, entity_key: '99', vs_ids: [], corporation_ids: [99], corp_all: true }
    await rows(
      `INSERT INTO activity_items
       SELECT (jsonb_populate_record(a, ?::jsonb)).* FROM activity_items a ORDER BY a.id DESC LIMIT 1`,
      [JSON.stringify(change)]
    )
    const after = `after_block_height=960&limit=1024`
    for (const filter of ['corporation_id=99', 'corporation_ids=99']) {
      const { events } = await ok(`/v5/indexer/events?${after}&${filter}`)
      const own = events.find((e: { id: string }) => e.id === String(id))
      expect([own.vs_ids, own.corporation_ids, own.network]).toEqual([[], ['99'], false])
    }
    const network = await ok(`/v5/indexer/events?${after}&network=true`)
    expect(network.events.map((e: { id: string }) => e.id)).not.toContain(String(id))
  })
})
