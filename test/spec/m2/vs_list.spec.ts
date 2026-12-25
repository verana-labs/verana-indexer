// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-2 List Verifiable Services (spec L1567-1596): Q6-Q9 of the digest, ruling A11
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { current, former } from './_expected'
import { close, enc, expectVs, type Fx, OBJECTS, open, shape } from './_fixture'
import type { VsState } from './_model'
import { parseNs } from './_recording'

jest.setTimeout(120_000)

let fx: Fx
const LIST = '/v5/verifiable-service/list'

beforeAll(async () => {
  fx = await open('vslist')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const list = (query = '', h?: number) => get(fx.api, `${LIST}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const ids = (body: any): string[] => body.verifiable_services.map((v: any) => v.id)
const entries = (h = 961): VsState[] => fx.m.vsIds(h).map((id) => fx.m.vsAt(id, h) as VsState)
const desc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(b) - Number(a))
const asc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(a) - Number(b))

// The page holds exactly these entries in this order, each as the model has it
async function expectPage(query: string, want: string[], h = 961, order: 'desc' | 'asc' = 'desc'): Promise<any> {
  const body = expectOk(await list(`${query}${query ? '&' : ''}limit=1024`, h))
  expect(ids(body)).toEqual(order === 'desc' ? desc(want) : asc(want))
  expect(body.block_height).toBe(String(h))
  for (const v of body.verifiable_services) expectVs(fx.m, v, v.id, h)
  return body
}

describe('Q8 L1592 response, order and bounds', () => {
  it('answers { verifiable_services, block_height } with the 64 newest entries by default, id descending', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'verifiable_services'])
    expect(body.block_height).toBe('961')
    expect(ids(body)).toEqual(desc(fx.m.vsIds(961)).slice(0, 64))
  })

  it('each entry is the VerifiableService object of Get at the response block (registry, model)', async () => {
    const body = expectOk(await list('limit=1024'))
    expect(body.verifiable_services).toHaveLength(145)
    for (const v of body.verifiable_services) {
      shape(OBJECTS.vs, v, 'M4')
      expectVs(fx.m, v, v.id, 961)
    }
  })

  it('limit takes 1 to 1024; 0, 1025 and non-numbers are 400', async () => {
    expect(ids(expectOk(await list('limit=1')))).toEqual(['145'])
    expect(expectOk(await list('limit=1024')).verifiable_services).toHaveLength(145)
    expect(expectOk(await list('limit=10')).verifiable_services).toHaveLength(10)
    for (const bad of ['0', '1025', '-1', 'abc', '1.5', '']) expectProblem(await list(`limit=${bad}`), 400)
  })

  it('sort id, %2Bid is ascending, -id descending; any other value is 400', async () => {
    const asc1 = ids(expectOk(await list('sort=id&limit=1024')))
    expect(asc1).toEqual(asc(fx.m.vsIds(961)))
    expect(ids(expectOk(await list('sort=%2Bid&limit=1024')))).toEqual(asc1)
    expect(ids(expectOk(await list('sort=-id&limit=1024')))).toEqual(desc(fx.m.vsIds(961)))
    for (const bad of ['name', 'vid', 'created', 'tu', '--id']) expectProblem(await list(`sort=${bad}`), 400)
  })

  it('min_id is inclusive and max_id exclusive, on the entry id', async () => {
    expect(ids(expectOk(await list('min_id=10&max_id=15&sort=id')))).toEqual(['10', '11', '12', '13', '14'])
    expect(ids(expectOk(await list('min_id=143')))).toEqual(['145', '144', '143'])
    expect(ids(expectOk(await list('max_id=4')))).toEqual(['3', '2', '1'])
  })

  it('a max_id not above min_id is an empty page, not an error', async () => {
    expect(expectOk(await list('min_id=10&max_id=10')).verifiable_services).toEqual([])
    expect(expectOk(await list('min_id=20&max_id=10')).verifiable_services).toEqual([])
  })

  it('400 for min_id, max_id that are not decimal ids', async () => {
    expectOk(await list('min_id=1'))
    for (const bad of ['abc', '-1', '1.5']) {
      expectProblem(await list(`min_id=${bad}`), 400)
      expectProblem(await list(`max_id=${bad}`), 400)
    }
  })

  it('the stable cursor recipe walks every entry once, in both directions', async () => {
    for (const sort of ['-id', 'id']) {
      const seen: string[] = []
      const first = expectOk(await list(`sort=${sort}&limit=40`))
      const pinned = first.block_height
      let page = first
      for (let i = 0; i < 6 && page.verifiable_services.length > 0; i++) {
        const got = ids(page)
        seen.push(...got)
        const last = got[got.length - 1]
        const q = sort === '-id' ? `max_id=${last}` : `min_id=${Number(last) + 1}`
        page = expectOk(await list(`sort=${sort}&limit=40&${q}`, Number(pinned)))
      }
      expect(seen).toEqual(sort === '-id' ? desc(fx.m.vsIds(961)) : asc(fx.m.vsIds(961)))
    }
  })
})

describe('Q6 L1574-1590 filters', () => {
  it('corporation_id: the entries the corporation owns', async () => {
    for (const corp of ['1', '4', '9', '12', '40', '56']) {
      const want = entries()
        .filter((s) => s.corporation_id === corp)
        .map((s) => s.id)
      expect(want.length).toBeGreaterThan(0)
      await expectPage(`corporation_id=${corp}`, want)
    }
  })

  it('corporation_id: an unknown corporation gives an empty list, not an error', async () => {
    expectOk(await list('corporation_id=1'))
    expect(expectOk(await list('corporation_id=9999')).verifiable_services).toEqual([])
  })

  it('vs_account: entries whose account is this one (entry 7; the account shared by 18 and 20-81)', async () => {
    const accounts = new Map<string, string[]>()
    for (const s of entries())
      if (s.vs_account) accounts.set(s.vs_account, [...(accounts.get(s.vs_account) ?? []), s.id])
    const shared = [...accounts.values()].find((l) => l.length > 10) as string[]
    expect(shared).toBeDefined()
    const single = [...accounts.entries()].find(([, l]) => l.length === 1) as [string, string[]]
    await expectPage(`vs_account=${[...accounts.entries()].find(([, l]) => l === shared)?.[0]}`, shared)
    await expectPage(`vs_account=${single[0]}`, single[1])
    expect(
      expectOk(await list(`vs_account=${(fx.m.vsAt('7', 961) as VsState).vs_account}`)).verifiable_services
    ).not.toHaveLength(0)
  })

  it('vid: the entry whose current vid is this exact string, compared exactly', async () => {
    const s = fx.m.vsAt('5', 961) as VsState
    expect(ids(expectOk(await list(`vid=${enc(s.vid)}`)))).toEqual(['5'])
    expect(expectOk(await list(`vid=${enc(s.vid.toUpperCase())}`)).verifiable_services).toEqual([])
    expect(expectOk(await list(`vid=${enc(s.vid.slice(0, -1))}`)).verifiable_services).toEqual([])
  })

  const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
  const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'

  it('Q9 L1583 include_former adds the entries for which vid is a former identifier inside its window', async () => {
    expect(expectOk(await list(`vid=${enc(OLD)}`, 114)).verifiable_services).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(OLD)}&include_former=true`, 114)))).toEqual(['16'])
    expect(ids(expectOk(await list(`vid=${enc(OLD)}&include_former=false`, 114)))).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(OLD)}&include_former=true`, 113)))).toEqual(['16'])
    expect(expectOk(await list(`vid=${enc(OLD)}&include_former=true`)).verifiable_services).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(NEW)}&include_former=true`, 114)))).toEqual(['16'])
  })

  it('Q9 the lookup agrees with the model at sampled blocks (current and FORMER matches, once per entry)', async () => {
    for (const vid of [OLD, NEW]) {
      for (const h of [105, 113, 114, 150, 180, 961]) {
        const want = new Set<string>()
        const c = current(fx.m, vid, h)
        if (c) want.add(c)
        for (const f of former(fx.m, vid, h)) want.add(f.vs_id)
        const body = expectOk(await list(`vid=${enc(vid)}&include_former=true&limit=1024`, h))
        expect(ids(body)).toEqual(desc([...want]))
        for (const v of body.verifiable_services) expectVs(fx.m, v, v.id, h)
      }
    }
  })

  it('400 for include_former without vid, and for a value that is not a boolean', async () => {
    expectOk(await list(`vid=${enc(OLD)}&include_former=true`, 114))
    expectProblem(await list('include_former=true'), 400)
    expectProblem(await list('include_former=false'), 400)
    expectProblem(await list(`vid=${enc(OLD)}&include_former=maybe`), 400)
  })

  it('vid_prefix: the current vid starts with the string, case-sensitive; former identifiers do not count', async () => {
    const cases = ['did:example:18f1843', 'did:example:18f18', 'did:example:council', 'did:example:']
    for (const p of cases) {
      const want = entries()
        .filter((s) => s.vid.startsWith(p))
        .map((s) => s.id)
      await expectPage(`vid_prefix=${enc(p)}`, want)
    }
    expect(expectOk(await list('vid_prefix=did:example:council-1')).verifiable_services.length).toBeGreaterThan(0)
    expect(expectOk(await list('vid_prefix=DID:EXAMPLE:')).verifiable_services).toEqual([])
    // the old string of entry 16 is a prefix of nothing once its row is replaced
    expect(expectOk(await list(`vid_prefix=${enc(OLD)}`)).verifiable_services).toEqual([])
    expect(ids(expectOk(await list(`vid_prefix=${enc(OLD)}`, 113)))).toEqual(['16'])
  })

  it('msg_type: the entries whose msg_types contain the name', async () => {
    const types = new Set<string>()
    for (const s of entries()) for (const t of s.msg_types) types.add(t)
    expect(types.size).toBeGreaterThan(0)
    for (const t of types) {
      const want = entries()
        .filter((s) => s.msg_types.includes(t))
        .map((s) => s.id)
      await expectPage(`msg_type=${t}`, want)
    }
  })

  it('msg_type: a valid name that no entry has gives an empty list', async () => {
    expectOk(await list('msg_type=MSG_TYPE_STORE_DIGEST'))
    const unused = ['MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE', 'MSG_TYPE_STORE_DIGEST'].filter(
      (t) => !entries().some((s) => s.msg_types.includes(t))
    )
    for (const t of unused) expect(expectOk(await list(`msg_type=${t}`)).verifiable_services).toEqual([])
  })

  it('400 on an unknown msg_type: a name that is not a MsgType, a code, a lower-case name', async () => {
    expectOk(await list('msg_type=MSG_TYPE_STORE_DIGEST'))
    for (const bad of ['MSG_TYPE_NOPE', '1', 'msg_type_store_digest', 'STORE_DIGEST', 'MSG_TYPE_UNSPECIFIED_X']) {
      expectProblem(await list(`msg_type=${bad}`), 400)
    }
  })

  it('modified_after: strictly after the item time of modified, by the model at the response block', async () => {
    const mods = entries().map((s) => ({
      id: s.id,
      ns: parseNs((fx.m.modifiedOf('vs', s.id, 961)?.time ?? s.created) as string),
    }))
    const times = [...new Set(mods.map((m) => m.ns))].sort((a, b) => (a < b ? -1 : 1))
    expect(times.length).toBeGreaterThan(3)
    for (const t of [times[0], times[Math.floor(times.length / 2)], times[times.length - 1]]) {
      const text = fx.m.timeOf(Array.from({ length: 961 }, (_, i) => i + 1).find((h) => fx.m.timeNs(h) === t) ?? 1)
      const want = mods.filter((m) => m.ns > t).map((m) => m.id)
      const body = expectOk(await list(`modified_after=${enc(text)}&limit=1024`))
      const got = ids(body)
      // an entry touched by an item of a later milestone may have a later modified than the M2 items give
      for (const id of want) expect(got).toContain(id)
      for (const id of got) if (!want.includes(id)) expect(fx.m.laterVs.has(id)).toBe(true)
      expect(got).toEqual(desc(got))
    }
    expect(expectOk(await list('modified_after=2999-01-01T00:00:00Z')).verifiable_services).toEqual([])
    expect(ids(expectOk(await list('modified_after=2000-01-01T00:00:00Z&limit=1024')))).toHaveLength(145)
  })

  it('modified_after is strict: an entry whose modified equals the time is left out', async () => {
    const mods = entries().map((s) => ({
      id: s.id,
      ns: parseNs((fx.m.modifiedOf('vs', s.id, 961)?.time ?? s.created) as string),
    }))
    // an entry last modified in a block whose predecessor is a block of the same recording
    const hit = mods.find((m) => {
      const h = Array.from({ length: 960 }, (_, i) => i + 2).find((x) => fx.m.timeNs(x) === m.ns)
      return h !== undefined && fx.m.timeNs(h - 1) < m.ns
    }) as (typeof mods)[number]
    const h = Array.from({ length: 960 }, (_, i) => i + 2).find((x) => fx.m.timeNs(x) === hit.ns) as number
    const on = ids(expectOk(await list(`modified_after=${enc(fx.m.timeOf(h))}&limit=1024`)))
    expect(on).not.toContain(hit.id)
    const before = ids(expectOk(await list(`modified_after=${enc(fx.m.timeOf(h - 1))}&limit=1024`)))
    expect(before).toContain(hit.id)
  })

  it('400 for modified_after that is not a UTC RFC 3339 time', async () => {
    expectOk(await list('modified_after=2026-12-15T19:32:19Z'))
    for (const bad of ['yesterday', '2026-12-15', '2026-12-15T19:32:19+01:00', '1760000000', '2026-12-15T19:32:19']) {
      expectProblem(await list(`modified_after=${enc(bad)}`), 400)
    }
  })

  it('filters combine with AND', async () => {
    const corp = '12'
    const want = entries()
      .filter((s) => s.corporation_id === corp && s.msg_types.length === 0)
      .map((s) => s.id)
    await expectPage(
      `corporation_id=${corp}&msg_type=MSG_TYPE_STORE_DIGEST`,
      entries()
        .filter((s) => s.corporation_id === corp && s.msg_types.includes('MSG_TYPE_STORE_DIGEST'))
        .map((s) => s.id)
    )
    expect(want.length).toBeGreaterThanOrEqual(0)
    const s16 = fx.m.vsAt('16', 961) as VsState
    expect(ids(expectOk(await list(`corporation_id=${s16.corporation_id}&vid=${enc(s16.vid)}`)))).toEqual(['16'])
    expect(expectOk(await list(`corporation_id=1&vid=${enc(s16.vid)}`)).verifiable_services).toEqual([])
  })
})

describe('Q43 At-Block-Height serves the list as of the block', () => {
  it('the list at heights over creation, update and rotation agrees with the model', async () => {
    for (const h of [1, 16, 17, 18, 50, 66, 67, 113, 114, 400, 863, 873, 918, 919, 961]) {
      await expectPage('', fx.m.vsIds(h), h)
    }
  })

  it('the corporation filter follows ownership through the history of one corporation', async () => {
    for (const h of [17, 40, 67, 400, 961]) {
      const want = entries(h)
        .filter((s) => s.corporation_id === '1')
        .map((s) => s.id)
      await expectPage('corporation_id=1', want, h)
    }
  })

  it('400 above the last processed block', async () => {
    expectOk(await list('', 961))
    expectProblem(await list('', 962), 400)
  })
})

describe('V12 the budget of every listed entry is proxied', () => {
  it('serves the node budget of a listed entry, and null for the others and when the node fails', async () => {
    const budget = {
      vs_id: '7',
      spend_limit: [{ denom: 'uvna', amount: '7000000' }],
      remaining_spend: [{ denom: 'uvna', amount: '6000000' }],
      expiration: null,
    }
    fx.node.budgets.set('7', budget)
    try {
      const body = expectOk(await list('corporation_id=4&limit=1024'))
      for (const v of body.verifiable_services) expect(v.budget).toEqual(v.id === '7' ? budget : null)
      fx.node.vsMode = 'error'
      const failed = expectOk(await list('corporation_id=4&limit=1024'))
      expect(ids(failed)).toEqual(ids(body))
      for (const v of failed.verifiable_services) expect(v.budget).toBeNull()
    } finally {
      fx.node.vsMode = 'ok'
      fx.node.budgets.delete('7')
    }
  })
})

describe('A11 and L181 trust parameters, unknown parameters', () => {
  const served = [
    'q=abc',
    'trusted=true',
    'trust_data=summary',
    'trust_data=full&trust_sections=services&trust_service_types=LinkedDomains',
  ]

  it.each(served)('%s is accepted', async (q) => {
    expectOk(await list(q))
  })

  it('trust_sections needs trust_data, trust_service_types needs trust_sections', async () => {
    expectProblem(await list('trust_sections=services'), 400)
    expectProblem(await list('trust_data=summary&trust_service_types=LinkedDomains'), 400)
  })

  it('400 for include_deleted (no entry is ever deleted) and for any unknown parameter', async () => {
    expectOk(await list('limit=1'))
    expectProblem(await list('include_deleted=true'), 400)
    expectProblem(await list('foo=1'), 400)
    expectProblem(await list('limit=1&limit=2'), 400)
  })

  it('400 for a malformed filter value', async () => {
    expectOk(await list('corporation_id=1'))
    for (const bad of ['abc', '-1', '1.5']) {
      expectProblem(await list(`corporation_id=${bad}`), 400)
    }
  })
})
