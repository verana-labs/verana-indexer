import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { account, type GfWorld, iso, openGfWorld, sec } from '../../../helper/gf_world'
import { buildScenario } from './scenario'
import { shape } from './shape'

jest.setTimeout(120000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
}, 180000)
afterAll(async () => w?.close())

const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const ONE = (e: number, c: number) => `/v5/governance-framework/acceptance?ecosystem_id=${e}&corporation_id=${c}`
const MANY = (q: string) => `/v5/governance-framework/acceptances?${q}`
const rows = async (q: string, h = 50) => (await w.get(MANY(q), at(h))).json.acceptances as Record<string, unknown>[]
const pick = (list: Record<string, unknown>[], ...keys: string[]) => list.map((r) => keys.map((k) => r[k]))

describe('GF-QRY-3 get ecosystem acceptance', () => {
  test('AC6 the acceptance of a corporation with the derived fields at the response block', async () => {
    const reply = await w.get(ONE(1, 2), at(8))
    expect(reply.json).toEqual({
      block_height: '8',
      acceptance: {
        ecosystem_id: '1',
        corporation_id: '2',
        version: 1,
        accepted: iso(sec(8)),
        version_in_force: 1,
        current: true,
        in_grace: false,
      },
    })
    shape('EcosystemAcceptance', reply.json.acceptance)
  })

  test('AC6 an older version is in grace until the deadline of the ecosystem, judged at the block time', async () => {
    const state = async (h: number) => {
      const a = (await w.get(ONE(1, 2), at(h))).json.acceptance
      return [a.version, a.version_in_force, a.current, a.in_grace]
    }
    expect(await state(14)).toEqual([1, 1, true, false])
    expect(await state(16)).toEqual([1, 2, false, true])
    // the deadline is second 205, block 20 is at 200.5 and block 21 at 210.5
    expect(await state(20)).toEqual([1, 2, false, true])
    expect(await state(21)).toEqual([1, 2, false, false])
    expect(await state(25)).toEqual([2, 2, true, false])
  })

  test('AC6 404 when the corporation has no entry at the response block: not yet, never, or the controller', async () => {
    expect((await w.get(ONE(1, 2), at(7))).status).toBe(404)
    expect((await w.get(ONE(1, 3), at(17))).status).toBe(404)
    expect((await w.get(ONE(1, 3), at(18))).status).toBe(200)
    expect((await w.get(ONE(1, 1))).status).toBe(404)
    expect((await w.get(ONE(2, 2))).status).toBe(404)
    expect((await w.get(ONE(999, 2))).status).toBe(404)
    expect((await w.get(ONE(1, 999))).status).toBe(404)
  })

  test('Q7 both ids are required and well formed; no other parameter', async () => {
    const P = '/v5/governance-framework/acceptance'
    for (const q of [
      '',
      'ecosystem_id=1',
      'corporation_id=2',
      'ecosystem_id=abc&corporation_id=2',
      'ecosystem_id=1&corporation_id=-1',
      'ecosystem_id=&corporation_id=2',
      'ecosystem_id=1&corporation_id=2&at=2026-12-01T00:00:00Z',
      'ecosystem_id=1&corporation_id=2&limit=1',
    ])
      expect({ q, status: (await w.get(q === '' ? P : `${P}?${q}`)).status }).toEqual({ q, status: 400 })
    expect((await w.get(ONE(1, 2), at(51))).status).toBe(400)
  })
})

describe('GF-QRY-4 list acceptances, ECOSYSTEM', () => {
  test('AC9 AC10 AC11 the live entries with the row id of the entry and the derived fields', async () => {
    const reply = await w.get(MANY('kind=ECOSYSTEM&ecosystem_id=1'), at(19))
    expect(reply.json).toEqual({
      block_height: '19',
      acceptances: [
        {
          id: '2',
          kind: 'ECOSYSTEM',
          ecosystem_id: '1',
          corporation_id: '3',
          delegate: null,
          version: 2,
          accepted: iso(sec(18)),
          version_in_force: 2,
          current: true,
          in_grace: false,
          height: null,
          tx_hash: null,
          activity_id: null,
        },
        {
          id: '1',
          kind: 'ECOSYSTEM',
          ecosystem_id: '1',
          corporation_id: '2',
          delegate: null,
          version: 1,
          accepted: iso(sec(8)),
          version_in_force: 2,
          current: false,
          in_grace: true,
          height: null,
          tx_hash: null,
          activity_id: null,
        },
      ],
    })
    for (const r of reply.json.acceptances) shape('Acceptance', r)
  })

  test('AC4 a re-acceptance keeps the row id and replaces the row', async () => {
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1', 24), 'id', 'corporation_id', 'version')).toEqual([
      ['2', '3', 2],
      ['1', '2', 1],
    ])
    expect(
      pick(await rows('kind=ECOSYSTEM&ecosystem_id=1', 25), 'id', 'corporation_id', 'version', 'accepted')
    ).toEqual([
      ['2', '3', 2, iso(sec(18))],
      ['1', '2', 2, iso(sec(25))],
    ])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1', 28), 'id', 'accepted')).toEqual([
      ['2', iso(sec(28))],
      ['1', iso(sec(25))],
    ])
  })

  test('AC8 ecosystem_id, corporation_id and version filter; either key alone is enough', async () => {
    expect(pick(await rows('kind=ECOSYSTEM&corporation_id=2'), 'ecosystem_id', 'corporation_id')).toEqual([['1', '2']])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&corporation_id=3'), 'corporation_id')).toEqual([['3']])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&version=2', 19), 'corporation_id')).toEqual([['3']])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&version=1', 19), 'corporation_id')).toEqual([['2']])
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=1&version=9')).toEqual([])
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=999')).toEqual([])
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=1', 7)).toEqual([])
  })

  test('AC8 the grace of a row is the one of the ecosystem at the response block', async () => {
    expect(pick(await rows('kind=ECOSYSTEM&corporation_id=2', 20), 'current', 'in_grace')).toEqual([[false, true]])
    expect(pick(await rows('kind=ECOSYSTEM&corporation_id=2', 21), 'current', 'in_grace')).toEqual([[false, false]])
  })

  test('AC13 history: one row per acceptance event, with the block, transaction and activity id of the item', async () => {
    const got = await rows('kind=ECOSYSTEM&ecosystem_id=1&history=true')
    expect(pick(got, 'corporation_id', 'version', 'accepted', 'height')).toEqual([
      ['3', 2, iso(sec(28)), '28'],
      ['2', 2, iso(sec(25)), '25'],
      ['3', 2, iso(sec(18)), '18'],
      ['2', 1, iso(sec(8)), '8'],
    ])
    for (const r of got) {
      shape('Acceptance', r)
      expect([r.kind, r.ecosystem_id, r.delegate, r.version_in_force, r.current, r.in_grace]).toEqual([
        'ECOSYSTEM',
        '1',
        null,
        null,
        null,
        null,
      ])
      expect(r.activity_id).toBe(r.id)
      expect(r.tx_hash).toBe('D3A1')
    }
  })

  test('AC13 the version of a re-acceptance that did not change it comes from the event', async () => {
    const got = await rows('kind=ECOSYSTEM&corporation_id=3&history=true')
    expect(pick(got, 'version', 'height')).toEqual([
      [2, '28'],
      [2, '18'],
    ])
    expect(pick(await rows('kind=ECOSYSTEM&corporation_id=3&history=true&version=2'), 'height')).toEqual([
      ['28'],
      ['18'],
    ])
    expect(pick(await rows('kind=ECOSYSTEM&corporation_id=3&history=true&version=1'), 'height')).toEqual([])
  })

  test('AC13 history is read at the response block and filters on both keys, the version and the ecosystem', async () => {
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&history=true', 18), 'height')).toEqual([['18'], ['8']])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&corporation_id=2&history=true'), 'version')).toEqual([
      [2],
      [1],
    ])
    expect(pick(await rows('kind=ECOSYSTEM&ecosystem_id=1&history=true&version=1'), 'corporation_id')).toEqual([['2']])
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=2&history=true')).toEqual([])
  })
})

describe('GF-QRY-4 list acceptances, NETWORK', () => {
  const pairs = (list: Record<string, unknown>[]) =>
    pick(list, 'corporation_id', 'version', 'accepted', 'current', 'in_grace')

  test('AC11 one row per corporation, accepted = the now of its latest acceptance event, null from genesis', async () => {
    const reply = await w.get(MANY('kind=NETWORK'), at(25))
    expect(reply.json.acceptances).toEqual([
      {
        id: '3',
        kind: 'NETWORK',
        ecosystem_id: null,
        corporation_id: '3',
        delegate: null,
        version: 1,
        accepted: iso(sec(1)),
        version_in_force: 2,
        current: false,
        in_grace: true,
        height: null,
        tx_hash: null,
        activity_id: null,
      },
      expect.objectContaining({
        id: '2',
        corporation_id: '2',
        version: 2,
        accepted: iso(sec(22)),
        current: true,
        in_grace: false,
      }),
      expect.objectContaining({
        id: '1',
        corporation_id: '1',
        version: 1,
        accepted: null,
        current: false,
        in_grace: true,
      }),
    ])
    for (const r of reply.json.acceptances) shape('Acceptance', r)
  })

  test('AC12 A11 in grace needs no accepted version: not current and the block before the deadline of the last activation', async () => {
    expect(pairs(await rows('kind=NETWORK', 19))).toEqual([
      ['3', 1, iso(sec(1)), true, false],
      ['2', 1, iso(sec(1)), true, false],
      ['1', 1, null, true, false],
    ])
    expect(pairs(await rows('kind=NETWORK', 29))).toEqual([
      ['3', 1, iso(sec(1)), false, true],
      ['2', 2, iso(sec(22)), true, false],
      ['1', 1, null, false, true],
    ])
    // block 45 is at second 450.5, after the deadline at 295
    expect(pairs(await rows('kind=NETWORK', 45))).toEqual([
      ['3', 1, iso(sec(1)), false, false],
      ['2', 2, iso(sec(22)), true, false],
      ['1', 1, null, false, false],
    ])
  })

  test('AC8 corporation_id and version filter; an unknown corporation or version is an empty list', async () => {
    expect(pick(await rows('kind=NETWORK&corporation_id=2'), 'id')).toEqual([['2']])
    expect(pick(await rows('kind=NETWORK&version=1', 25), 'corporation_id')).toEqual([['3'], ['1']])
    expect(pick(await rows('kind=NETWORK&version=2', 25), 'corporation_id')).toEqual([['2']])
    expect(await rows('kind=NETWORK&corporation_id=999')).toEqual([])
    expect(await rows('kind=NETWORK&version=9')).toEqual([])
  })

  test('AC13 A9 history: the creation, every acceptance and the genesis row, newest first', async () => {
    const got = await rows('kind=NETWORK&history=true')
    expect(pick(got, 'corporation_id', 'version', 'accepted', 'height', 'tx_hash')).toEqual([
      ['2', 2, iso(sec(22)), '22', 'D3A1'],
      ['3', 1, iso(sec(1)), '1', 'D3A1'],
      ['2', 1, iso(sec(1)), '1', 'D3A1'],
      ['1', 1, null, '1', null],
    ])
    for (const r of got) {
      shape('Acceptance', r)
      expect([r.kind, r.ecosystem_id, r.delegate, r.version_in_force, r.current, r.in_grace]).toEqual([
        'NETWORK',
        null,
        null,
        null,
        null,
        null,
      ])
      expect(r.activity_id).toBe(r.id)
    }
    expect(pick(await rows('kind=NETWORK&history=true', 21), 'version')).toEqual([[1], [1], [1]])
    expect(pick(await rows('kind=NETWORK&history=true&corporation_id=2'), 'version')).toEqual([[2], [1]])
    expect(pick(await rows('kind=NETWORK&history=true&version=2'), 'corporation_id')).toEqual([['2']])
    expect(await rows('kind=NETWORK&history=true&version=9')).toEqual([])
  })

  test('A9 ecosystem_id outside ECOSYSTEM and delegate outside CORPORATION are 400, as the other bad requests', async () => {
    const bad = await w.get(MANY('kind=NETWORK&pending=true&history=true'))
    for (const q of [
      'kind=NETWORK&ecosystem_id=1',
      `kind=NETWORK&delegate=${account(7)}`,
      'kind=CORPORATION&corporation_id=1&ecosystem_id=1',
      `kind=ECOSYSTEM&ecosystem_id=1&delegate=${account(7)}`,
      'kind=NETWORK&ecosystem_id=1&history=true',
    ]) {
      const reply = await w.get(MANY(q))
      expect({ q, status: reply.status }).toEqual({ q, status: 400 })
      expect(Object.keys(reply.json).sort()).toEqual(Object.keys(bad.json).sort())
    }
  })

  test('A9 the filters a kind takes are served: corporation_id, version and history on every kind', async () => {
    for (const q of [
      'kind=NETWORK&corporation_id=2',
      'kind=NETWORK&version=1',
      'kind=ECOSYSTEM&corporation_id=2',
      'kind=ECOSYSTEM&ecosystem_id=1&corporation_id=2&version=1&history=true',
      'kind=CORPORATION&corporation_id=1',
      'kind=CORPORATION&corporation_id=1&version=1',
    ])
      expect({ q, status: (await w.get(MANY(q))).status }).toEqual({ q, status: 200 })
  })
})

describe('GF-QRY-4 pagination and errors', () => {
  const modes = [
    'kind=ECOSYSTEM&ecosystem_id=1',
    'kind=ECOSYSTEM&ecosystem_id=1&history=true',
    'kind=NETWORK',
    'kind=NETWORK&history=true',
  ]

  test.each(modes)('Q1 %s: id descending by default, ascending with sort=id, pages chain on max_id', async (q) => {
    const all = await rows(q)
    const ids = all.map((r) => BigInt(r.id as string))
    expect([...ids].sort((a, b) => (a < b ? 1 : -1))).toEqual(ids)
    expect(await rows(`${q}&sort=-id`)).toEqual(all)
    expect(await rows(`${q}&sort=id`)).toEqual([...all].reverse())
    expect(await rows(`${q}&sort=%2Bid`)).toEqual([...all].reverse())
    expect(await rows(`${q}&limit=2`)).toEqual(all.slice(0, 2))
    const mid = all[1].id as string
    expect(pick(await rows(`${q}&sort=id&min_id=${mid}`), 'id')).toEqual(
      pick([...all].reverse().slice(all.length - 2), 'id')
    )
    expect(pick(await rows(`${q}&max_id=${mid}`), 'id')).toEqual(pick(all.slice(2), 'id'))
    expect(await rows(`${q}&min_id=${mid}&max_id=${mid}`)).toEqual([])
    const paged: Record<string, unknown>[] = []
    let maxId = ''
    for (;;) {
      const page = await rows(`${q}&limit=2${maxId}`)
      paged.push(...page)
      if (page.length < 2) break
      maxId = `&max_id=${page[page.length - 1].id}`
    }
    expect(paged).toEqual(all)
    for (const v of ['version', 'ID', '+id', 'accepted', ''])
      expect((await w.get(MANY(`${q}&sort=${v}`))).status).toBe(400)
    for (const v of ['0', '1025', '-1', 'abc', '']) expect((await w.get(MANY(`${q}&limit=${v}`))).status).toBe(400)
  })

  test('AC8 kind is required and an enum name', async () => {
    for (const q of ['', 'ecosystem_id=1', 'kind=', 'kind=BOGUS', 'kind=1', 'kind=network'])
      expect((await w.get(q === '' ? '/v5/governance-framework/acceptances' : MANY(q))).status).toBe(400)
  })

  test('AC8 ECOSYSTEM needs ecosystem_id or corporation_id, NETWORK needs none', async () => {
    for (const q of ['kind=ECOSYSTEM', 'kind=ECOSYSTEM&history=true', 'kind=ECOSYSTEM&version=1'])
      expect((await w.get(MANY(q))).status).toBe(400)
    expect((await w.get(MANY('kind=NETWORK'))).status).toBe(200)
  })

  test('Q7 malformed values are 400', async () => {
    for (const q of [
      'kind=NETWORK&corporation_id=abc',
      'kind=NETWORK&corporation_id=',
      'kind=ECOSYSTEM&ecosystem_id=-1',
      'kind=NETWORK&version=1.5',
      'kind=NETWORK&version=',
      'kind=NETWORK&history=yes',
      'kind=NETWORK&history=',
      'kind=NETWORK&delegate=abc',
      'kind=NETWORK&bogus=1',
      'kind=NETWORK&cursor=abc',
    ])
      expect({ q, status: (await w.get(MANY(q))).status }).toEqual({ q, status: 400 })
  })

  test('AC14 pending of kind ECOSYSTEM lists the parties that did not accept the version in force', async () => {
    const reply = await w.get(MANY('kind=ECOSYSTEM&ecosystem_id=1&pending=true'))
    expect(reply.status).toBe(200)
    for (const r of reply.json.acceptances) shape('Acceptance', r)
    expect(await rows('kind=ECOSYSTEM&ecosystem_id=1&pending=false', 29)).toEqual(
      await rows('kind=ECOSYSTEM&ecosystem_id=1', 29)
    )
  })

  test('AC14 pending of kind NETWORK lists the corporations that did not accept the version in force', async () => {
    const pairs = (list: Record<string, unknown>[]) => pick(list, 'corporation_id', 'version', 'current', 'in_grace')
    expect(await rows('kind=NETWORK&pending=true', 19)).toEqual([])
    expect(pairs(await rows('kind=NETWORK&pending=true', 29))).toEqual([
      ['3', 1, false, true],
      ['1', 1, false, true],
    ])
    expect(pairs(await rows('kind=NETWORK&pending=true', 45))).toEqual([
      ['3', 1, false, false],
      ['1', 1, false, false],
    ])
    expect(pick(await rows('kind=NETWORK&pending=true&corporation_id=1', 29), 'id')).toEqual([['1']])
    expect(await rows('kind=NETWORK&pending=true&corporation_id=2', 29)).toEqual([])
    for (const r of await rows('kind=NETWORK&pending=true', 29)) shape('Acceptance', r)
    expect(await rows('kind=NETWORK&pending=false', 29)).toEqual(await rows('kind=NETWORK', 29))
  })

  test('AC14 pending with history or version is 400', async () => {
    for (const q of [
      'kind=NETWORK&pending=true&history=true',
      'kind=NETWORK&pending=true&version=1',
      'kind=ECOSYSTEM&ecosystem_id=1&pending=true&history=true',
    ])
      expect({ q, status: (await w.get(MANY(q))).status }).toEqual({ q, status: 400 })
  })

  test('AC11 kind CORPORATION needs the corporation or the delegate and answers an empty list without entries', async () => {
    expect((await w.get(MANY('kind=CORPORATION'))).status).toBe(400)
    for (const q of ['kind=CORPORATION&corporation_id=2', 'kind=CORPORATION&corporation_id=2&history=true']) {
      const reply = await w.get(MANY(q))
      expect({ q, status: reply.status }).toEqual({ q, status: 200 })
      expect(reply.json.acceptances).toEqual([])
    }
  })

  test('Q6 the response block is echoed and checked', async () => {
    for (const q of modes) expect((await w.get(MANY(q), at(9))).json.block_height).toBe('9')
    expect((await w.get(MANY('kind=NETWORK'), at(51))).status).toBe(400)
  })
})
