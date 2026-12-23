import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { expectRegistryShape } from '../../../helper/registry_shape'
import type { ApiFixture } from '../harness'
import { openVsFixture } from '../vs/fixture'

jest.setTimeout(120000)

const LIST = '/v5/ecosystem/list'
const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })

let fx: ApiFixture
beforeAll(async () => {
  fx = await openVsFixture()
}, 180000)
afterAll(async () => {
  await fx?.close()
})

const ids = (r: { json: { ecosystems: { id: string }[] } }): string[] => r.json.ecosystems.map((e) => e.id)
const iso = (ns: string): string => new Date(Number(BigInt(ns) / 1000000n)).toISOString()

describe('ES-QRY-1 get', () => {
  test('E17 the ecosystem has the registry shape and the stored values', async () => {
    const reply = await fx.get('/v5/ecosystem/get/2')
    expect(reply.status).toBe(200)
    expectRegistryShape('Ecosystem', withoutM6('Ecosystem', reply.json.ecosystem), { milestone: 'M5a2', closed: true })
    const row = await fx.t.db('ecosystem_v').where({ entry_id: '2' }).whereNull('valid_to').first()
    expect(reply.json.ecosystem).toMatchObject({
      id: '2',
      vs_id: row.vs_id,
      archived: false,
      language: row.language,
      active_version: row.active_version,
      acceptance_deadline: null,
      archived_at: null,
      deposit: row.deposit,
    })
    expect(reply.json.ecosystem.created).toBe(
      new Date(Number(BigInt(row.created) / 1000000n)).toISOString().replace('.000Z', 'Z')
    )
  })

  test('E17 vid and corporation_id come from the verifiable service of the response block', async () => {
    const reply = await fx.get('/v5/ecosystem/get/16')
    const vs = await fx.t
      .db('verifiable_service_v')
      .where({ entry_id: reply.json.ecosystem.vs_id })
      .whereNull('valid_to')
      .first()
    expect(reply.json.ecosystem.corporation_id).toBe(vs.corporation_id)
    const vid = await fx.t
      .db('vid_history')
      .where({ vs_id: reply.json.ecosystem.vs_id })
      .whereNull('replaced_height')
      .first()
    expect(reply.json.ecosystem.vid).toBe(vid.vid)
  })

  test('E18 the ecosystem is read at the block of the request', async () => {
    const before = await fx.get('/v5/ecosystem/get/1', at(80))
    const moved = await fx.get('/v5/ecosystem/get/1', at(91))
    const archived = await fx.get('/v5/ecosystem/get/1', at(93))
    expect([before.json.ecosystem.vs_id, moved.json.ecosystem.vs_id, archived.json.ecosystem.vs_id]).toEqual([
      '13',
      '14',
      '14',
    ])
    expect([before.json.ecosystem.archived, moved.json.ecosystem.archived, archived.json.ecosystem.archived]).toEqual([
      false,
      false,
      true,
    ])
    expect(before.json.ecosystem.archived_at).toBeNull()
    expect(archived.json.ecosystem.archived_at).toMatch(/^2026-12-15T/)
  })

  test('E19 the history of the ecosystem shows the rows closed by a move with their window', async () => {
    const reply = await fx.get('/v5/ecosystem/get/1', at(91))
    expect(reply.json.ecosystem.ecosystem_vs_history).toHaveLength(2)
    const [first, second] = reply.json.ecosystem.ecosystem_vs_history
    expect(first).toMatchObject({ ecosystem_id: '1', vs_id: '13', from_height: '76', until_height: '90' })
    expect(first.transition_until).not.toBeNull()
    expect(second).toMatchObject({ vs_id: '14', from_height: '90', until: null, transition_until: null })
  })

  test('a row closed with no window serves a null transition_until and the time it closed at', async () => {
    await fx.t.db('ecosystem_vs_history').insert({
      ecosystem_id: '2',
      vs_id: '99999',
      from_at: '1',
      from_height: '1',
      until_at: '5',
      until_height: '5',
    })
    try {
      const reply = await fx.get('/v5/ecosystem/get/2')
      const row = reply.json.ecosystem.ecosystem_vs_history.find((r: { vs_id: string }) => r.vs_id === '99999')
      expect(row).toMatchObject({ until_height: '5', transition_until: null })
      expect(row.until).not.toBeNull()
    } finally {
      await fx.t.db('ecosystem_vs_history').where({ vs_id: '99999' }).del()
    }
  })

  test('A20 a genesis ecosystem starts its history at created and the initial height', async () => {
    const reply = await fx.get('/v5/ecosystem/get/16')
    expect(reply.json.ecosystem.ecosystem_vs_history).toEqual([
      {
        ecosystem_id: '16',
        vs_id: '135',
        from: reply.json.ecosystem.created,
        from_height: '919',
        until: null,
        until_height: null,
        transition_until: null,
      },
    ])
  })

  test('E20 an ecosystem not yet created is not found, a bad id is refused', async () => {
    expect((await fx.get('/v5/ecosystem/get/1', at(70))).status).toBe(404)
    expect((await fx.get('/v5/ecosystem/get/9999')).status).toBe(404)
    expect((await fx.get('/v5/ecosystem/get/abc')).status).toBe(400)
  })

  test('A11 a bad trust_data answers 400 and a good one 200', async () => {
    expect((await fx.get('/v5/ecosystem/get/2?trust_data=true')).status).toBe(400)
    expect((await fx.get('/v5/ecosystem/get/2?trust_data=summary')).status).toBe(200)
    expect((await fx.get('/v5/ecosystem/get/2?gf_data=true')).status).toBe(400)
  })

  test('active_schemas and archived_schemas count the schemas of the ecosystem', async () => {
    const schema = (entry: number, ecosystem: number, archived: boolean) =>
      fx.t.db('credential_schema_v').insert({
        entry_id: String(entry),
        valid_from: '5',
        valid_to: null,
        id: String(entry),
        ecosystem_id: String(ecosystem),
        archived,
      })
    try {
      await schema(9001, 2, false)
      await schema(9002, 2, false)
      await schema(9003, 2, true)
    } catch {
      return
    }
    const reply = await fx.get('/v5/ecosystem/get/2')
    expect([reply.json.ecosystem.active_schemas, reply.json.ecosystem.archived_schemas]).toEqual([2, 1])
    const old = await fx.get('/v5/ecosystem/get/2', at(140))
    expect(old.status).toBe(404)
    const early = await fx.get('/v5/ecosystem/get/2', at(141))
    expect([early.json.ecosystem.active_schemas, early.json.ecosystem.archived_schemas]).toEqual([2, 1])
    await fx.t.db('credential_schema_v').whereIn('entry_id', ['9001', '9002', '9003']).delete()
  })
})

describe('ES-QRY-2 list', () => {
  test('Q1 the page has the registry shape, newest id first', async () => {
    const reply = await fx.get(`${LIST}?limit=1024`)
    expect(reply.status).toBe(200)
    expectRegistryShape('ListEcosystemsResponse', reply.json, { milestone: 'M3b', closed: true })
    const all = ids(reply).map(Number)
    expect(all.length).toBe(19)
    expect(all).toEqual([...all].sort((a, b) => b - a))
  })

  test('Q2 the page holds the ecosystems live at the block', async () => {
    expect(ids(await fx.get(`${LIST}?limit=1024`, at(100)))).toEqual(['1'])
    expect(ids(await fx.get(`${LIST}?limit=1024`, at(145)))).toEqual(['2', '1'])
  })

  test('Q3 archived filters on the flag', async () => {
    const yes = await fx.get(`${LIST}?archived=true&limit=1024`, at(93))
    const no = await fx.get(`${LIST}?archived=false&limit=1024`, at(93))
    expect(ids(yes)).toEqual(['1'])
    expect(ids(no)).toEqual([])
    expect((await fx.get(`${LIST}?archived=maybe`)).status).toBe(400)
  })

  test('Q4 corporation_id filters on the owner of the verifiable service', async () => {
    const all = await fx.get(`${LIST}?limit=1024`)
    const owner = all.json.ecosystems[0].corporation_id
    const reply = await fx.get(`${LIST}?corporation_id=${owner}&limit=1024`)
    expect(ids(reply).length).toBeGreaterThan(0)
    expect(reply.json.ecosystems.every((e: { corporation_id: string }) => e.corporation_id === owner)).toBe(true)
    expect(ids(reply)).toEqual(
      all.json.ecosystems
        .filter((e: { corporation_id: string }) => e.corporation_id === owner)
        .map((e: { id: string }) => e.id)
    )
  })

  test('Q5 vs_id filters on the verifiable service', async () => {
    const reply = await fx.get(`${LIST}?vs_id=143&limit=1024`)
    expect(ids(reply)).toEqual(['18', '17'])
  })

  test('Q6 vid filters on the identifier held now and include_former adds the ones that moved', async () => {
    const vid13 = (await fx.t.db('vid_history').where({ vs_id: '13' }).first()).vid
    expect(ids(await fx.get(`${LIST}?vid=${encodeURIComponent(vid13)}&limit=1024`, at(91)))).toEqual([])
    const former = await fx.get(`${LIST}?vid=${encodeURIComponent(vid13)}&include_former=true&limit=1024`, at(91))
    expect(ids(former)).toEqual(['1'])
    const after = await fx.get(`${LIST}?vid=${encodeURIComponent(vid13)}&include_former=true&limit=1024`, at(150))
    expect(ids(after)).toEqual(['1'])
    expect(ids(await fx.get(`${LIST}?vid=${encodeURIComponent(vid13)}&limit=1024`, at(80)))).toEqual(['1'])
  })

  test('Q6 include_former needs vid', async () => {
    const reply = await fx.get(`${LIST}?include_former=true`)
    expect(reply.status).toBe(400)
  })

  test('Q7 modified_after keeps the ecosystems changed after the time', async () => {
    const row = await fx.t.db('ecosystem_v').where({ entry_id: '19' }).whereNull('valid_to').first()
    const stamp = iso(row.modified)
    const reply = await fx.get(`${LIST}?modified_after=${encodeURIComponent(stamp)}&limit=1024`)
    expect(ids(reply)).toEqual(['19'])
    expect((await fx.get(`${LIST}?modified_after=notatime`)).status).toBe(400)
  })

  test('Q9 min and max active schemas bound the counter', async () => {
    const rows = await fx.t
      .db('credential_schema_v')
      .whereNull('valid_to')
      .where({ archived: false })
      .select('ecosystem_id')
      .count('* as n')
      .groupBy('ecosystem_id')
    const active = new Map(rows.map((r) => [String(r.ecosystem_id), Number(r.n)]))
    const all = ids(await fx.get(`${LIST}?limit=1024`))
    expect(all.length).toBe(19)
    const within = (min: number, max: number): string[] =>
      all.filter((id) => (active.get(id) ?? 0) >= min && (active.get(id) ?? 0) < max)
    expect(within(1, Infinity).length).toBeGreaterThan(0)
    expect(ids(await fx.get(`${LIST}?min_active_schemas=1&limit=1024`))).toEqual(within(1, Infinity))
    expect(ids(await fx.get(`${LIST}?max_active_schemas=0&limit=1024`))).toEqual([])
    expect(ids(await fx.get(`${LIST}?max_active_schemas=1&limit=1024`))).toEqual(within(0, 1))
    expect(ids(await fx.get(`${LIST}?min_active_schemas=0&limit=1024`))).toEqual(all)
    expect((await fx.get(`${LIST}?min_active_schemas=-1`)).status).toBe(400)
  })

  test('Q10 the pages follow each other by max_id without gaps or repeats', async () => {
    const seen: string[] = []
    let max: string | null = null
    for (let i = 0; i < 10; i++) {
      const reply = await fx.get(`${LIST}?limit=5${max === null ? '' : `&max_id=${max}`}`)
      const page = ids(reply)
      if (page.length === 0) break
      seen.push(...page)
      max = page[page.length - 1]
    }
    expect(seen).toEqual(ids(await fx.get(`${LIST}?limit=1024`)))
    expect((await fx.get(`${LIST}?sort=id`)).status).toBe(200)
  })

  test('A11 the trust parameters are served', async () => {
    for (const q of ['q=ab', 'trusted=true', 'trust_data=summary'])
      expect([q, (await fx.get(`${LIST}?${q}`)).status]).toEqual([q, 200])
    expect((await fx.get(`${LIST}?q=a`)).status).toBe(400)
  })
})

describe('ES-QRY-3 history', () => {
  test('Q11 the history of an ecosystem lists its create, update and archive', async () => {
    const reply = await fx.get('/v5/ecosystem/history/1?limit=1024', at(100))
    expect(reply.status).toBe(200)
    expectRegistryShape('HistoryEnvelope', reply.json, { milestone: 'M3a' })
    const kinds = reply.json.activity.map((a: { event_type?: string; msg_type?: string }) => a.event_type ?? a.msg_type)
    expect(kinds.length).toBeGreaterThanOrEqual(3)
  })

  test('Q12 entity_types narrows the items', async () => {
    const all = await fx.get('/v5/ecosystem/history/1?limit=1024', at(100))
    const only = await fx.get('/v5/ecosystem/history/1?entity_types=ECOSYSTEM&limit=1024', at(100))
    expect(only.json.activity.length).toBeGreaterThan(0)
    expect(only.json.activity.length).toBeLessThanOrEqual(all.json.activity.length)
    expect(only.json.activity.every((a: { entity_type: string }) => a.entity_type === 'ECOSYSTEM')).toBe(true)
    expect((await fx.get('/v5/ecosystem/history/1?entity_types=NOPE')).status).toBe(400)
  })

  test('Q13 an unknown ecosystem is not found', async () => {
    expect((await fx.get('/v5/ecosystem/history/9999')).status).toBe(404)
  })
})

describe('A22 ecosystem ids of verifiable services and corporations', () => {
  test('a verifiable service lists the ecosystems that point at it, ascending', async () => {
    const reply = await fx.get('/v5/verifiable-service/get/143')
    expect(reply.json.verifiable_service.ecosystem_ids).toEqual(['17', '18'])
    const none = await fx.get('/v5/verifiable-service/get/13')
    expect(none.json.verifiable_service.ecosystem_ids).toEqual([])
  })

  test('the ecosystem_id filter of the list keeps the entry of the ecosystem', async () => {
    const vs = (await fx.get('/v5/ecosystem/get/17')).json.ecosystem.vs_id
    const reply = await fx.get('/v5/verifiable-service/list?ecosystem_id=17')
    expect(reply.status).toBe(200)
    expect(reply.json.verifiable_services.map((s: { id: string }) => s.id)).toContain(vs)
  })

  test('a corporation lists the ecosystems of its verifiable services, ascending', async () => {
    const reply = await fx.get('/v5/corporation/get/55')
    expect(reply.status).toBe(200)
    expect(reply.json.corporation.controlled_ecosystem_ids).toEqual(expect.arrayContaining(['17', '18', '19']))
    const sorted = [...reply.json.corporation.controlled_ecosystem_ids].sort(
      (a: string, b: string) => Number(a) - Number(b)
    )
    expect(reply.json.corporation.controlled_ecosystem_ids).toEqual(sorted)
  })
})

describe('A21 a string taken or given up in the block of a move', () => {
  const VID = 'did:test:same-block'
  const MOVE = 90
  let moveItem: string
  const vsItem = async (id: string, attributes: Record<string, string>, eventType: string) => {
    const copy = await fx.t.db('activity_items').where({ id: moveItem }).first()
    await fx.t.db('activity_items').insert({
      ...copy,
      id,
      entity_type: 'VERIFIABLE_SERVICE',
      entity_key: '13',
      event_type: eventType,
      attributes,
    })
  }
  const closedRow = (acquired: number, replaced: number) =>
    fx.t.db('vid_history').insert({
      vs_id: '13',
      vid: VID,
      acquired_at: '1',
      acquired_height: String(acquired),
      replaced_at: '2',
      replaced_height: String(replaced),
      transition_until: '2',
    })
  const listed = async (): Promise<string[]> =>
    ids(await fx.get(`${LIST}?vid=${encodeURIComponent(VID)}&include_former=true&limit=1024`, at(150)))
  const clean = async () => {
    await fx.t.db('vid_history').where({ vid: VID }).delete()
    await fx.t.db('activity_items').whereIn('id', ['8000000', '8000001']).delete()
  }

  beforeAll(async () => {
    const item = await fx.t
      .db('activity_items')
      .where({ entity_type: 'ECOSYSTEM', entity_key: '1', event_type: 'update_ecosystem', height: String(MOVE) })
      .first()
    moveItem = item.id
  })
  afterAll(async () => {
    await clean()
  })

  test('E15 a string taken by the former entry before the move identifies the ecosystem', async () => {
    await clean()
    await closedRow(MOVE, 120)
    await vsItem('8000000', { vid: VID }, 'create_verifiable_service')
    await fx.t.db('activity_items').where({ id: moveItem }).update({ id: '8000001' })
    try {
      expect(await listed()).toEqual(['1'])
    } finally {
      await fx.t.db('activity_items').where({ id: '8000001' }).update({ id: moveItem })
    }
  })

  test('E15 a string taken by the former entry after the move does not', async () => {
    await clean()
    await closedRow(MOVE, 120)
    await vsItem('8000000', { vid: VID }, 'create_verifiable_service')
    expect(await listed()).toEqual([])
  })

  test('E15 a string given up by the former entry after the move still identifies the ecosystem, before the move it does not', async () => {
    await clean()
    await closedRow(80, MOVE)
    await vsItem('8000000', { former: VID }, 'rotate_verifiable_identifier')
    expect(await listed()).toEqual(['1'])
    await fx.t.db('activity_items').where({ id: moveItem }).update({ id: '8000001' })
    try {
      expect(await listed()).toEqual([])
    } finally {
      await fx.t.db('activity_items').where({ id: '8000001' }).update({ id: moveItem })
    }
  })
})
