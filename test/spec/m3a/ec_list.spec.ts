// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-ES-QRY-2 List Ecosystems (L2012-2042)
import '../m1b/_env'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import {
  close,
  enc,
  type Fx,
  getAt,
  INCREASED,
  LAST,
  notAvailable,
  openFull,
  pages,
  shape,
  withoutA3,
} from './_fixture'
import { ecosystemJson } from './_model'
import { parseNs } from './_recording'

jest.setTimeout(240_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('ec_list')
})
afterAll(async () => {
  await close(fx)
})

const list = (q = '', h?: number) => getAt(fx, `/v5/ecosystem/list${q ? `?${q}` : ''}`, h)
const model = (h: number): any[] =>
  fx.w
    .ecoIds()
    .filter((id) => fx.w.ecoAt(id, h))
    .map((id) => ecosystemJson(fx.w, id, h))
const strip = (e: any): any => withoutA3(e, INCREASED.includes(e.id))
const ids = (rows: any[]): string[] => rows.map((r) => r.id)
const desc = (rows: any[]): any[] => [...rows].sort((a, b) => Number(b.id) - Number(a.id))

describe('ES-QRY-2 response and defaults (Q11, L2012-2042)', () => {
  it('answers {ecosystems, block_height} newest id first, every ecosystem as in ES-QRY-1', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'ecosystems'])
    expect(body.block_height).toBe(String(LAST))
    expect(ids(body.ecosystems)).toEqual(ids(desc(model(LAST))))
    for (const e of body.ecosystems) shape('Ecosystem', e)
    expect(body.ecosystems.map(strip)).toEqual(desc(model(LAST)).map(strip))
    expect(Object.hasOwn(body, 'next_cursor')).toBe(false)
  })

  it('the default limit is 64: all 19 ecosystems fit, and limit=3 returns the three newest', async () => {
    expect(expectOk(await list()).ecosystems.length).toBe(19)
    expect(ids(expectOk(await list('limit=3')).ecosystems)).toEqual(['19', '18', '17'])
  })

  it('an empty result is an empty array, not 404 (L821)', async () => {
    expectOk(await list())
    const body = expectOk(await list('corporation_id=999999'))
    expect(body.ecosystems).toEqual([])
    expect(body.block_height).toBe(String(LAST))
  })

  it('Q12: no versions are served (gf_data defaults to NONE and is a later parameter)', async () => {
    for (const e of expectOk(await list()).ecosystems) expect(Object.hasOwn(e, 'versions')).toBe(false)
  })
})

describe('ES-QRY-2 pagination and sort (Q2, Q3, Q41)', () => {
  it.each([
    ['sort=id', 'ascending'],
    ['sort=%2Bid', 'ascending with the plus sign'],
  ])('%s is %s', async (q) => {
    expect(ids(expectOk(await list(q)).ecosystems)).toEqual(ids(desc(model(LAST))).reverse())
  })

  it('sort=-id is the default', async () => {
    const a = expectOk(await list('sort=-id')).ecosystems
    expect(ids(a)).toEqual(ids(expectOk(await list()).ecosystems))
    expect(a.length).toBeGreaterThan(1)
  })

  it.each(['sort=name', 'sort=', 'sort=created', 'sort=ID'])('400 for %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it.each([
    'sort=tu',
    'sort=%2Btu',
    'sort=-tu',
  ])('%s is a sort of a later milestone, 400 "not available"', async (q) => {
    const res = await list(q)
    expectProblem(res, 400)
    expect(res.json.detail).toMatch(notAvailable('sort'))
  })

  it('400 for a cursor, always: there is no sort on tu in this version', async () => {
    expectProblem(await list('cursor=abc'), 400)
    expectProblem(await list('cursor=abc&sort=tu'), 400)
  })

  it('min_id is inclusive and max_id exclusive', async () => {
    expect(ids(expectOk(await list('min_id=5&max_id=9&sort=id')).ecosystems)).toEqual(['5', '6', '7', '8'])
  })

  it('max_id at or below min_id is an empty page', async () => {
    expectOk(await list())
    expect(expectOk(await list('min_id=9&max_id=5')).ecosystems).toEqual([])
    expect(expectOk(await list('min_id=5&max_id=5')).ecosystems).toEqual([])
  })

  it('pages with max_id from the last id read the whole list once, pinned by the block_height', async () => {
    const first = expectOk(await list('limit=7'))
    const out = [...first.ecosystems]
    let maxId = out[out.length - 1].id
    for (;;) {
      const page = expectOk(await getAt(fx, `/v5/ecosystem/list?limit=7&max_id=${maxId}`, Number(first.block_height)))
      out.push(...page.ecosystems)
      if (page.ecosystems.length < 7) break
      maxId = page.ecosystems[page.ecosystems.length - 1].id
    }
    expect(ids(out)).toEqual(ids(desc(model(LAST))))
  })

  it('pages oldest first with min_id from the last id plus one', async () => {
    const out: any[] = []
    let minId = '1'
    for (;;) {
      const page = expectOk(await list(`sort=id&limit=8&min_id=${minId}`)).ecosystems
      out.push(...page)
      if (page.length < 8) break
      minId = String(BigInt(page[page.length - 1].id) + 1n)
    }
    expect(ids(out)).toEqual(ids(desc(model(LAST))).reverse())
  })

  it.each(['limit=0', 'limit=1025', 'limit=-1', 'limit=abc', 'limit=1.5', 'limit='])('400 for %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it.each(['limit=1', 'limit=1024'])('%s is accepted', async (q) => {
    expect(expectOk(await list(q)).ecosystems.length).toBeGreaterThan(0)
  })

  it.each(['min_id=abc', 'max_id=abc', 'min_id=-1'])('400 for %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it('400 for an unknown parameter', async () => {
    expectOk(await list())
    expectProblem(await list('nope=1'), 400)
  })
})

describe('ES-QRY-2 filters (Q8, Q9, E30), evaluated at the response block', () => {
  const at1 = (q: string, h = LAST) => list(q, h)

  it('archived=true keeps the archived ones, false the others, absent both', async () => {
    // ecosystem 1 is archived at 92 and 93, ecosystem 14 at 785
    expect(ids(expectOk(await at1('archived=true', 92)).ecosystems)).toEqual(['1'])
    expect(ids(expectOk(await at1('archived=true', 785)).ecosystems)).toEqual(['14'])
    expect(expectOk(await at1('archived=true', 94)).ecosystems).toEqual([])
    expect(ids(expectOk(await at1('archived=false', 92)).ecosystems)).toEqual(
      ids(desc(model(92).filter((e) => !e.archived)))
    )
    expect(expectOk(await at1('archived=false', 92)).ecosystems.length).toBe(model(92).length - 1)
  })

  it.each([
    'archived=yes',
    'archived=1',
    'archived=TRUE',
    'archived=',
  ])('400 for a boolean that is not true or false: %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it('corporation_id is the owner of the current vs_id', async () => {
    const owners = [...new Set(model(LAST).map((e) => e.corporation_id))]
    expect(owners.length).toBeGreaterThan(3)
    for (const c of owners) {
      expect(ids(expectOk(await list(`corporation_id=${c}`)).ecosystems)).toEqual(
        ids(desc(model(LAST).filter((e) => e.corporation_id === c)))
      )
    }
  })

  it('vs_id is the current entry: ecosystem 1 is found under 14 and not under 13 after the move at 90', async () => {
    expect(ids(expectOk(await list('vs_id=13', 89)).ecosystems)).toEqual(['1'])
    expect(expectOk(await list('vs_id=13', 90)).ecosystems).toEqual([])
    expect(ids(expectOk(await list('vs_id=14', 90)).ecosystems)).toEqual(['1'])
  })

  it('vs_id shared by two ecosystems returns both (3 and 4 sit on one entry)', async () => {
    const shared = model(LAST).find((e) => model(LAST).filter((x) => x.vs_id === e.vs_id).length > 1)
    expect(shared).toBeDefined()
    const want = ids(desc(model(LAST).filter((e) => e.vs_id === shared.vs_id)))
    expect(want.length).toBeGreaterThan(1)
    expect(ids(expectOk(await list(`vs_id=${shared.vs_id}`)).ecosystems)).toEqual(want)
  })

  it('vid is the exact current identifier of vs_id, case-sensitive (A30)', async () => {
    const e = model(LAST).find((x) => x.id === '2') as any
    expect(ids(expectOk(await list(`vid=${enc(e.vid)}`)).ecosystems)).toEqual(
      ids(desc(model(LAST).filter((x) => x.vid === e.vid)))
    )
    expect(expectOk(await list(`vid=${enc(e.vid.toUpperCase())}`)).ecosystems).toEqual([])
    expect(expectOk(await list('vid=did:example:nobody')).ecosystems).toEqual([])
  })

  it('E15: include_former adds the ecosystems the string identifies through an open transition window', async () => {
    // block 90 moves ecosystem 1 from entry 13 to 14 with a window until 2027-06-13: the identifier entry 13 held then
    // still identifies ecosystem 1
    const former = fx.w.vidAt('13', 90) as string
    expect(former).toBeTruthy()
    expect(expectOk(await list(`vid=${enc(former)}`, 90)).ecosystems).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(former)}&include_former=true`, 90)).ecosystems)).toEqual(['1'])
    expect(ids(expectOk(await list(`vid=${enc(former)}&include_former=true`)).ecosystems)).toEqual(['1'])
    expect(expectOk(await list(`vid=${enc(former)}&include_former=false`)).ecosystems).toEqual([])
    // before the move the string is the current identifier
    expect(ids(expectOk(await list(`vid=${enc(former)}`, 89)).ecosystems)).toEqual(['1'])
  })

  it('E15: include_former also finds the ecosystem of an entry whose identifier was rotated, within its window', async () => {
    expectOk(await list())
    const rows = fx.w.rows.filter(
      (r) =>
        r.replaced_height !== null &&
        parseNs(r.transition_until as string) > fx.w.ns(r.replaced_height) &&
        fx.w.ecoIds().some((id) => fx.w.ecoAt(id, r.replaced_height as number)?.vs_id === r.vs_id)
    )
    expect(rows.length).toBeGreaterThanOrEqual(0)
    for (const r of rows) {
      const h = r.replaced_height as number
      const want = fx.w
        .ecoIds()
        .filter((id) => fx.w.ecoAt(id, h)?.vs_id === r.vs_id)
        .sort((a, b) => Number(b) - Number(a))
      const got = expectOk(await list(`vid=${enc(r.vid)}&include_former=true`, h)).ecosystems
      for (const id of want) expect(ids(got)).toContain(id)
    }
  })

  it('A21: include_former without vid is 400 (a parameter without the parameter it requires)', async () => {
    expectOk(await list())
    expectProblem(await list('include_former=true'), 400)
    expectProblem(await list('include_former=maybe&vid=x'), 400)
  })

  it('modified_after is strictly after: the ecosystem modified at t is out at t and in just before it', async () => {
    const e = model(LAST).find((x) => x.id === '2') as any
    const t = e.modified as string
    expect(ids(expectOk(await list(`modified_after=${enc(t)}`)).ecosystems)).not.toContain('2')
    const justBefore = `${new Date(Number(parseNs(t) / 1_000_000n) - 1).toISOString().slice(0, 23)}Z`
    expect(ids(expectOk(await list(`modified_after=${enc(justBefore)}`)).ecosystems)).toContain('2')
    expect(expectOk(await list('modified_after=2100-01-01T00:00:00Z')).ecosystems).toEqual([])
    expect(expectOk(await list('modified_after=2000-01-01T00:00:00Z')).ecosystems.length).toBe(19)
  })

  it.each([
    'modified_after=2026-12-15T19:31:41+01:00',
    'modified_after=2026-12-15',
    'modified_after=yesterday',
    'modified_after=1700000000',
  ])('Q4: 400 for a datetime that is not UTC RFC 3339: %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it('Q9: min_active_schemas is inclusive and max_active_schemas exclusive', async () => {
    const counts = model(LAST).map((e) => e.active_schemas)
    const hi = Math.max(...counts)
    expect(hi).toBeGreaterThan(1)
    const want = (min: number, max: number) =>
      ids(desc(model(LAST).filter((e) => e.active_schemas >= min && e.active_schemas < max)))
    expect(ids(expectOk(await list(`min_active_schemas=${hi}`)).ecosystems)).toEqual(want(hi, Infinity))
    expect(ids(expectOk(await list(`max_active_schemas=${hi}`)).ecosystems)).toEqual(want(0, hi))
    expect(ids(expectOk(await list('min_active_schemas=1&max_active_schemas=2')).ecosystems)).toEqual(want(1, 2))
    expect(ids(expectOk(await list('min_active_schemas=0&max_active_schemas=1')).ecosystems)).toEqual(want(0, 1))
    expect(expectOk(await list('min_active_schemas=3&max_active_schemas=3')).ecosystems).toEqual([])
  })

  it.each(['min_active_schemas=-1', 'min_active_schemas=abc', 'max_active_schemas=1.5'])('400 for %s', async (q) => {
    expectOk(await list())
    expectProblem(await list(q), 400)
  })

  it('filters combine with AND', async () => {
    const e = model(LAST).find((x) => x.id === '14') as any
    expect(
      ids(expectOk(await list(`corporation_id=${e.corporation_id}&archived=false&vs_id=${e.vs_id}`)).ecosystems)
    ).toEqual(['14'])
    expect(expectOk(await list(`corporation_id=${e.corporation_id}&archived=true`)).ecosystems).toEqual([])
  })

  it('a filter on an ecosystem archived and unarchived follows the history (14: 785 archived, 786 not)', async () => {
    expect(ids(expectOk(await list('archived=true', 785)).ecosystems)).toContain('14')
    expect(ids(expectOk(await list('archived=true', 786)).ecosystems)).not.toContain('14')
  })
})

describe('ES-QRY-2 parameters of later milestones answer 400 (A11, Q10)', () => {
  it.each([
    'participant_corporation_id=1',
    'q=abc',
    'trusted=true',
    'trust_data=summary',
    'trust_sections=identity',
    'trust_service_types=x',
    'gf_data=NONE',
    'preferred_language=en',
    'min_accreditations=1',
    'max_accreditations=1',
    'min_accreditations_ecosystem=1',
    'max_accreditations_holder=1',
    'min_participations=1',
    'max_participations=1',
    'min_tu=1',
    'max_tu=1',
    'min_issued=1',
    'max_verified=1',
    'min_ecosystem_slash_events=1',
  ])('%s', async (q) => {
    expectOk(await list())
    const res = await list(q)
    expectProblem(res, 400)
    expect(res.json.detail).toMatch(notAvailable(q.split('=')[0]))
  })
})

describe('ES-QRY-2 At-Block-Height (Q1, Q5)', () => {
  const heights = [76, 77, 89, 90, 91, 92, 94, 141, 187, 262, 500, 779, 785, 786, 817, 818, 918, 919, 951, 955, 961]

  it.each(heights)('the list at %i is the model of that height', async (h) => {
    const body = expectOk(await list('', h))
    expect(body.block_height).toBe(String(h))
    expect(body.ecosystems.map(strip)).toEqual(desc(model(h)).map(strip))
  })

  it('an empty list before the first ecosystem (75): 200, not 404', async () => {
    expectOk(await list('', 76))
    expect(expectOk(await list('', 75)).ecosystems).toEqual([])
  })

  it('400 above the last processed block', async () => {
    expectProblem(await list('', LAST + 1), 400)
    expectProblem(await get(fx.api, '/v5/ecosystem/list', at(0)), 400)
  })

  it('pages with the header read one consistent view', async () => {
    const all = await pages(fx.api, '/v5/ecosystem/list', 'ecosystems', '', at(90), 4)
    expect(ids(all)).toEqual(ids(desc(model(90))))
  })
})
