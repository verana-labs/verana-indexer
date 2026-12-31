import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { type GfWorld, iso, openGfWorld, sec } from '../../../helper/gf_world'
import { buildScenario, DEADLINE_ECOSYSTEM, DEADLINE_NETWORK } from './scenario'
import { shape, shapeVersion } from './shape'

jest.setTimeout(120000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
}, 180000)
afterAll(async () => w?.close())

const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const GET = (id: number | string, q = '') => `/v5/governance-framework/get/${id}${q}`
const LIST = (q: string) => `/v5/governance-framework/list?${q}`
const ids = (r: { json: { versions: { id: string }[] } }): string[] => r.json.versions.map((v) => v.id)
const docs = (r: { json: { version: { documents: { id: string }[] } } }): string[] =>
  r.json.version.documents.map((d) => d.id)

describe('GF-QRY-1 get', () => {
  test('G1 G3 a version in force with its documents in language order', async () => {
    const reply = await w.get(GET(11), at(25))
    expect(reply.status).toBe(200)
    expect(reply.json).toEqual({
      block_height: '25',
      version: {
        id: '11',
        ecosystem_id: '1',
        corporation_id: null,
        created: iso(sec(6)),
        version: 2,
        active_since: iso(sec(15)),
        documents: [
          {
            id: '14',
            gfv_id: '11',
            created: iso(sec(6)),
            language: 'de',
            url: 'https://example.com/14',
            digest_sri: 'sha384-14',
            modified: iso(sec(6)),
            creation_fee: null,
          },
          {
            id: '13',
            gfv_id: '11',
            created: iso(sec(6)),
            language: 'en',
            url: 'https://example.com/13',
            digest_sri: 'sha384-13',
            modified: iso(sec(6)),
            creation_fee: null,
          },
        ],
        subject: 'ECOSYSTEM',
        acceptance_deadline: iso(DEADLINE_ECOSYSTEM),
        in_force: true,
        in_force_until: null,
      },
    })
    shapeVersion(reply.json.version)
    shape('GovernanceFrameworkVersion', reply.json.version)
  })

  test('G3 a draft has no activation and is not in force; the version it follows is in force until the activation', async () => {
    const draft = (await w.get(GET(11), at(14))).json.version
    expect([draft.active_since, draft.in_force, draft.in_force_until, draft.acceptance_deadline]).toEqual([
      null,
      false,
      null,
      null,
    ])
    const old = (await w.get(GET(10), at(14))).json.version
    expect([old.in_force, old.in_force_until]).toEqual([true, null])
    const replaced = (await w.get(GET(10), at(15))).json.version
    expect([replaced.in_force, replaced.in_force_until, replaced.acceptance_deadline]).toEqual([
      false,
      iso(sec(15)),
      null,
    ])
  })

  test('G3 G29 a corporation version and the network versions carry their own subject, force and end', async () => {
    const corporation = (await w.get(GET(20), at(25))).json.version
    expect([corporation.subject, corporation.corporation_id, corporation.ecosystem_id, corporation.in_force]).toEqual([
      'CORPORATION',
      '2',
      null,
      true,
    ])
    const draft = (await w.get(GET(21), at(25))).json.version
    expect([draft.active_since, draft.in_force, draft.in_force_until]).toEqual([null, false, null])
    const network = (await w.get(GET(1), at(25))).json.version
    expect([network.subject, network.ecosystem_id, network.corporation_id, network.in_force]).toEqual([
      'NETWORK',
      null,
      null,
      false,
    ])
    expect(network.in_force_until).toBe(iso(sec(20)))
    const before = (await w.get(GET(1), at(19))).json.version
    expect([before.in_force, before.in_force_until]).toEqual([true, null])
    const next = (await w.get(GET(2), at(19))).json.version
    expect([next.in_force, next.active_since, next.acceptance_deadline]).toEqual([false, null, null])
    const active = (await w.get(GET(2), at(20))).json.version
    expect([active.in_force, active.acceptance_deadline]).toEqual([true, iso(DEADLINE_NETWORK)])
  })

  test('G11 the version replaced keeps its own deadline while the subject takes the new one', async () => {
    const [old, current] = [(await w.get(GET(10), at(25))).json.version, (await w.get(GET(11), at(25))).json.version]
    expect(old.acceptance_deadline).toBeNull()
    expect(current.acceptance_deadline).toBe(iso(DEADLINE_ECOSYSTEM))
  })

  test('G2 modified of a document is the time of its last add, created when it has none', async () => {
    const [changed, plain] = (await w.get(GET(10), at(25))).json.version.documents
    expect(changed).toMatchObject({ id: '10', url: 'https://example.com/10b', modified: iso(sec(12) + 500_000_000n) })
    expect(plain).toMatchObject({ id: '11', modified: plain.created })
    const before = (await w.get(GET(10), at(11))).json.version.documents[0]
    expect([before.url, before.modified]).toEqual(['https://example.com/10', before.created])
  })

  test('G28 A8 documents come in the order of the language folded to lower case, then by id', async () => {
    const reply = await w.get(GET(2), at(25))
    expect(reply.json.version.documents.map((d: { language: string }) => d.language)).toEqual(['en', 'ES'])
    const fr = await w.get(GET(10), at(25))
    expect(fr.json.version.documents.map((d: { language: string }) => d.language)).toEqual(['en', 'FR'])
  })

  test('G16 preferred_language returns one document: that language without regard to case, else the owner language, else the earliest', async () => {
    expect(docs(await w.get(GET(10, '?preferred_language=fr'), at(25)))).toEqual(['11'])
    expect(docs(await w.get(GET(10, '?preferred_language=FR'), at(25)))).toEqual(['11'])
    expect(docs(await w.get(GET(11, '?preferred_language=DE'), at(25)))).toEqual(['14'])
    // no document in it: the language of the ecosystem (en)
    expect(docs(await w.get(GET(11, '?preferred_language=xx'), at(25)))).toEqual(['13'])
    // the corporation language is fr, its version has only fr
    expect(docs(await w.get(GET(21, '?preferred_language=xx'), at(25)))).toEqual(['15'])
    // the network has no owner language: the earliest, which is the lowest id among equal creation times
    expect(docs(await w.get(GET(2, '?preferred_language=xx'), at(25)))).toEqual(['2'])
    expect(docs(await w.get(GET(2, '?preferred_language=es'), at(25)))).toEqual(['3'])
    expect(docs(await w.get(GET(2), at(25)))).toEqual(['2', '3'])
  })

  test('G15 G16 with no document in the preferred or the owner language the earliest by created, then id serves', async () => {
    expect(docs(await w.get(GET(30, '?preferred_language=xx'), at(25)))).toEqual(['22'])
    expect(docs(await w.get(GET(30, '?preferred_language=de'), at(25)))).toEqual(['21'])
    expect(docs(await w.get(GET(30), at(25)))).toEqual(['21', '20', '22'])
  })

  test('Q2 a version is read at the response block: not found before it exists', async () => {
    expect((await w.get(GET(11), at(5))).status).toBe(404)
    const created = await w.get(GET(11), at(6))
    expect([created.status, created.json.version.created, created.json.version.active_since]).toEqual([
      200,
      iso(sec(6)),
      null,
    ])
    expect((await w.get(GET(1), at(1))).status).toBe(200)
    expect((await w.get(GET(9999))).status).toBe(404)
  })

  test('Q7 a bad id, a method parameter that does not exist and an empty language are 400', async () => {
    for (const id of ['abc', '0', '-1', '01', '1.5', '18446744073709551616'])
      expect((await w.get(GET(id))).status).toBe(400)
    for (const q of ['bogus=1', 'limit=1', 'sort=id', 'gf_data=ALL', 'preferred_language=']) {
      expect((await w.get(GET(11, `?${q}`))).status).toBe(400)
    }
  })

  test('Q6 the block height header selects the state and is echoed', async () => {
    expect((await w.get(GET(11))).json.block_height).toBe('50')
    expect((await w.get(GET(11), at(14))).json.block_height).toBe('14')
    expect((await w.get(GET(11), at(51))).status).toBe(400)
    expect((await w.get(GET(11), at(0))).status).toBe(400)
  })
})

describe('GF-QRY-2 list', () => {
  test('Q3 the versions of an ecosystem, newest first; ascending id is ascending version', async () => {
    const reply = await w.get(LIST('ecosystem_id=1'), at(25))
    expect(reply.status).toBe(200)
    expect(reply.json.block_height).toBe('25')
    expect(ids(reply)).toEqual(['11', '10'])
    for (const v of reply.json.versions) shapeVersion(v)
    expect(ids(await w.get(LIST('ecosystem_id=1&sort=id'), at(25)))).toEqual(['10', '11'])
    expect(ids(await w.get(LIST('ecosystem_id=1&sort=%2Bid'), at(25)))).toEqual(['10', '11'])
    expect(ids(await w.get(LIST('ecosystem_id=1&sort=-id'), at(25)))).toEqual(['11', '10'])
  })

  test('Q3 the versions of a corporation and of the network', async () => {
    expect(ids(await w.get(LIST('corporation_id=2'), at(25)))).toEqual(['21', '20'])
    expect(ids(await w.get(LIST('network=true'), at(25)))).toEqual(['2', '1'])
    expect(ids(await w.get(LIST('network=true'), at(4)))).toEqual(['1'])
    expect(ids(await w.get(LIST('corporation_id=1'), at(25)))).toEqual([])
    expect(ids(await w.get(LIST('corporation_id=3'), at(25)))).toEqual(['30'])
  })

  test('Q4 active_only keeps the version in force', async () => {
    expect(ids(await w.get(LIST('ecosystem_id=1&active_only=true'), at(25)))).toEqual(['11'])
    expect(ids(await w.get(LIST('ecosystem_id=1&active_only=true'), at(14)))).toEqual(['10'])
    expect(ids(await w.get(LIST('corporation_id=2&active_only=true'), at(25)))).toEqual(['20'])
    expect(ids(await w.get(LIST('network=true&active_only=true'), at(25)))).toEqual(['2'])
    expect(ids(await w.get(LIST('network=true&active_only=true'), at(19)))).toEqual(['1'])
    expect(ids(await w.get(LIST('ecosystem_id=1&active_only=false'), at(25)))).toEqual(['11', '10'])
  })

  test('Q3 every row is the object of GF-QRY-1 at the same block', async () => {
    for (const [q, h] of [
      ['ecosystem_id=1', 25],
      ['corporation_id=2', 25],
      ['network=true', 25],
      ['ecosystem_id=1', 14],
    ] as const) {
      for (const v of (await w.get(LIST(q), at(h))).json.versions) {
        expect((await w.get(GET(v.id), at(h))).json.version).toEqual(v)
      }
    }
  })

  test('G16 preferred_language applies to every listed version', async () => {
    const reply = await w.get(LIST('ecosystem_id=1&preferred_language=fr'), at(25))
    expect(reply.json.versions.map((v: { documents: { id: string }[] }) => v.documents.map((d) => d.id))).toEqual([
      ['13'],
      ['11'],
    ])
  })

  test('Q1 limit, min_id and max_id page the list on id', async () => {
    const all = await w.get(LIST('network=true&sort=id'), at(25))
    expect(ids(await w.get(LIST('network=true&limit=1'), at(25)))).toEqual(['2'])
    expect(ids(await w.get(LIST('ecosystem_id=1&sort=id&min_id=11'), at(25)))).toEqual(['11'])
    expect(ids(await w.get(LIST('ecosystem_id=1&sort=id&max_id=11'), at(25)))).toEqual(['10'])
    expect(ids(await w.get(LIST('ecosystem_id=1&min_id=11&max_id=11'), at(25)))).toEqual([])
    expect(ids(all)).toEqual(['1', '2'])
    for (const v of ['0', '1025', '-1', 'abc', ''])
      expect((await w.get(LIST(`network=true&limit=${v}`))).status).toBe(400)
    for (const v of ['version', 'ID', '+id', 'tu'])
      expect((await w.get(LIST(`network=true&sort=${v}`))).status).toBe(400)
  })

  test('Q3 exactly one subject is required', async () => {
    for (const q of [
      '',
      'ecosystem_id=1&corporation_id=2',
      'ecosystem_id=1&network=true',
      'corporation_id=2&network=true',
      'ecosystem_id=1&corporation_id=2&network=true',
      'network=false',
      'active_only=true',
      'preferred_language=en',
    ])
      expect((await w.get(q === '' ? '/v5/governance-framework/list' : LIST(q))).status).toBe(400)
  })

  test('Q7 malformed values and parameters of other methods are 400', async () => {
    for (const q of [
      'ecosystem_id=abc',
      'ecosystem_id=-1',
      'ecosystem_id=',
      'corporation_id=1.5',
      'network=1',
      'network=TRUE',
      'network=',
      'network=true&active_only=yes',
      'network=true&preferred_language=',
      'network=true&bogus=1',
      'network=true&cursor=abc',
      'network=true&gf_data=ALL',
    ])
      expect({ q, status: (await w.get(LIST(q))).status }).toEqual({ q, status: 400 })
  })

  test('Q3 an ecosystem or corporation that does not exist at the response block is 404', async () => {
    expect((await w.get(LIST('ecosystem_id=999'))).status).toBe(404)
    expect((await w.get(LIST('corporation_id=999'))).status).toBe(404)
    expect((await w.get(LIST('ecosystem_id=1'), at(1))).status).toBe(404)
    expect((await w.get(LIST('ecosystem_id=1'), at(2))).status).toBe(200)
  })
})
