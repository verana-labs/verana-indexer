// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CO-QRY-2 List Corporations (spec L1884-1918): Q18-Q21 of the digest, ruling A11
import { DEFAULT_PROXY_CONCURRENCY } from '../../../src/core/proxy'
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { current, former } from './_expected'
import { close, enc, expectCorp, type Fx, OBJECTS, open, shape } from './_fixture'
import type { CorpState } from './_model'
import { parseNs } from './_recording'

jest.setTimeout(120_000)

let fx: Fx
const LIST = '/v5/corporation/list'

beforeAll(async () => {
  fx = await open('colist')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const list = (query = '', h?: number) => get(fx.api, `${LIST}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const ids = (body: any): string[] => body.corporations.map((c: any) => c.id)
const corps = (h = 961): CorpState[] => fx.m.corpIds(h).map((id) => fx.m.corpAt(id, h) as CorpState)
const desc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(b) - Number(a))
const asc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(a) - Number(b))

async function expectPage(query: string, want: string[], h = 961): Promise<any> {
  const body = expectOk(await list(`${query}${query ? '&' : ''}limit=1024`, h))
  expect(ids(body)).toEqual(desc(want))
  expect(body.block_height).toBe(String(h))
  for (const c of body.corporations) expectCorp(fx.m, c, c.id, h)
  return body
}

describe('Q21 L1913 response, order and bounds', () => {
  it('answers { corporations, block_height } with the 56 corporations, id descending, and no next_cursor', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'corporations'])
    expect(body.block_height).toBe('961')
    expect(ids(body)).toEqual(desc(fx.m.corpIds(961)))
    shape(OBJECTS.corpList, body)
  })

  it('every listed corporation is the Corporation object of Get at the response block', async () => {
    const body = expectOk(await list('limit=1024'))
    for (const c of body.corporations) {
      shape(OBJECTS.corp, c, 'M5b', ['versions', 'sponsor_corporation_id', 'sponsorship_active', 'delegate_count'])
      expectCorp(fx.m, c, c.id, 961)
    }
  })

  it('limit 1 to 1024 (default 64); other values are 400', async () => {
    expect(expectOk(await list('limit=1')).corporations).toHaveLength(1)
    expect(expectOk(await list('limit=1024')).corporations).toHaveLength(56)
    expect(expectOk(await list()).corporations).toHaveLength(56)
    for (const bad of ['0', '1025', '-1', 'abc', '1.5']) expectProblem(await list(`limit=${bad}`), 400)
  })

  it('sort id, %2Bid ascending and -id descending; other values 400 (tu is a column of M5b)', async () => {
    expect(ids(expectOk(await list('sort=id')))).toEqual(asc(fx.m.corpIds(961)))
    expect(ids(expectOk(await list('sort=%2Bid')))).toEqual(asc(fx.m.corpIds(961)))
    expect(ids(expectOk(await list('sort=-id')))).toEqual(desc(fx.m.corpIds(961)))
    for (const bad of ['created', 'vs_id']) expectProblem(await list(`sort=${bad}`), 400)
  })

  it('min_id is inclusive, max_id exclusive; an empty range is an empty page; malformed values are 400', async () => {
    expect(ids(expectOk(await list('min_id=10&max_id=14&sort=id')))).toEqual(['10', '11', '12', '13'])
    expect(expectOk(await list('min_id=9&max_id=9')).corporations).toEqual([])
    expect(expectOk(await list('min_id=20&max_id=10')).corporations).toEqual([])
    for (const bad of ['abc', '-1', '1.5']) {
      expectProblem(await list(`min_id=${bad}`), 400)
      expectProblem(await list(`max_id=${bad}`), 400)
    }
  })

  it('pages of 20 with max_id walk the 56 corporations once', async () => {
    const seen: string[] = []
    let page = expectOk(await list('limit=20'))
    const pinned = Number(page.block_height)
    while (page.corporations.length > 0) {
      seen.push(...ids(page))
      page = expectOk(await list(`limit=20&max_id=${ids(page).at(-1)}`, pinned))
    }
    expect(seen).toEqual(desc(fx.m.corpIds(961)))
  })
})

describe('Q18 L1893-1908 filters', () => {
  it('vs_id: the owner of the entry, also for an entry that is not its own entry (entry 12 belongs to corporation 9)', async () => {
    for (const vs of ['1', '4', '12', '16', '60', '140']) {
      await expectPage(`vs_id=${vs}`, [fx.m.ownerOf(vs)])
    }
    expect(fx.m.ownerOf('12')).toBe('9')
    expect(expectOk(await list('vs_id=9999')).corporations).toEqual([])
  })

  it('vs_id follows the entries that exist at the response block', async () => {
    expect(expectOk(await list('vs_id=12', 66)).corporations).toEqual([])
    expect(ids(expectOk(await list('vs_id=12', 67)))).toEqual(['9'])
  })

  it('vid: the owner of the entry whose current vid is this string, compared exactly', async () => {
    for (const vs of ['2', '5', '16', '100']) {
      const s = fx.m.vsAt(vs, 961) as any
      await expectPage(`vid=${enc(s.vid)}`, [s.corporation_id])
    }
    const s5 = fx.m.vsAt('5', 961) as any
    expect(expectOk(await list(`vid=${enc(s5.vid.toUpperCase())}`)).corporations).toEqual([])
    expect(expectOk(await list(`vid=${enc(s5.vid.slice(0, -1))}`)).corporations).toEqual([])
  })

  const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
  const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'

  it('Q20 include_former adds the owners of entries for which vid is a former identifier inside its window', async () => {
    expect(expectOk(await list(`vid=${enc(OLD)}`, 114)).corporations).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(OLD)}&include_former=true`, 114)))).toEqual(['12'])
    expect(expectOk(await list(`vid=${enc(OLD)}&include_former=false`, 114)).corporations).toEqual([])
    expect(ids(expectOk(await list(`vid=${enc(OLD)}`, 113)))).toEqual(['12'])
    expect(expectOk(await list(`vid=${enc(OLD)}&include_former=true`)).corporations).toEqual([])
    for (const h of [105, 113, 114, 180, 961]) {
      for (const vid of [OLD, NEW]) {
        const owners = new Set<string>()
        const c = current(fx.m, vid, h)
        if (c) owners.add(fx.m.ownerOf(c))
        for (const f of former(fx.m, vid, h)) owners.add(f.corporation_id)
        expect(ids(expectOk(await list(`vid=${enc(vid)}&include_former=true`, h)))).toEqual(desc([...owners]))
      }
    }
  })

  it('400 for include_former without vid, and for a value that is not a boolean', async () => {
    expectOk(await list(`vid=${enc(OLD)}&include_former=true`, 114))
    expectProblem(await list('include_former=true'), 400)
    expectProblem(await list(`vid=${enc(OLD)}&include_former=1`), 400)
  })

  it('policy_address: a comma-separated list of accounts, each matching at most one corporation', async () => {
    const [a, b, c] = [4, 9, 20].map((i) => (fx.m.corpAt(String(i), 961) as CorpState).policy_address)
    await expectPage(`policy_address=${a}`, ['4'])
    await expectPage(`policy_address=${a},${b},${c}`, ['4', '9', '20'])
    await expectPage(`policy_address=${enc(`${c},${a}`)}`, ['4', '20'])
  })

  it('policy_address: a valid account that no corporation has matches nothing, 64 entries are allowed', async () => {
    const known = corps().map((c) => c.policy_address)
    const a = known[3]
    await expectPage(`policy_address=${a},${makeAccount(7)}`, ['4'])
    expect(expectOk(await list(`policy_address=${makeAccount(7)}`)).corporations).toEqual([])
    const body = expectOk(await list(`policy_address=${known.slice(0, 56).join(',')}&limit=1024`))
    expect(body.corporations).toHaveLength(56)
    const sixtyFour = [...known, ...Array.from({ length: 8 }, (_, i) => makeAccount(100 + i))]
    expect(sixtyFour).toHaveLength(64)
    expect(expectOk(await list(`policy_address=${sixtyFour.join(',')}&limit=1024`)).corporations).toHaveLength(56)
    expect(expectOk(await list(`policy_address=${fx.m.councilAccount}`)).corporations).toEqual([])
  })

  it('400 for more than 64 entries, an invalid account, an empty entry, an empty value', async () => {
    const a = (fx.m.corpAt('4', 961) as CorpState).policy_address
    expectOk(await list(`policy_address=${a}`))
    const many = Array.from({ length: 65 }, () => a).join(',')
    expectProblem(await list(`policy_address=${many}`), 400)
    expectProblem(await list('policy_address=notanaccount'), 400)
    expectProblem(await list(`policy_address=${a},notanaccount`), 400)
    expectProblem(await list(`policy_address=${a},`), 400)
    expectProblem(await list('policy_address='), 400)
    expectProblem(await list(`policy_address=${a.slice(0, -1)}${a.endsWith('q') ? 'p' : 'q'}`), 400)
  })

  it('council_member: true keeps the three corporations of the council group, false the others', async () => {
    await expectPage('council_member=true', ['1', '2', '3'])
    await expectPage(
      'council_member=false',
      fx.m.corpIds(961).filter((i) => !['1', '2', '3'].includes(i))
    )
    expectProblem(await list('council_member=yes'), 400)
    await expectPage('council_member=true', ['1', '2', '3'], 17)
  })

  it('modified_after: strictly after the modified of the corporation (corporation 9 changed at 68 and 71)', async () => {
    const at68 = fx.m.timeOf(68)
    const at71 = fx.m.timeOf(71)
    const got68 = ids(expectOk(await list(`modified_after=${enc(at68)}&limit=1024`)))
    expect(got68).toContain('9')
    const got71 = ids(expectOk(await list(`modified_after=${enc(at71)}&limit=1024`)))
    expect(got71).not.toContain('9')
    const gotBefore = ids(expectOk(await list(`modified_after=${enc(fx.m.timeOf(67))}&limit=1024`)))
    expect(gotBefore).toContain('9')
    // the others, by the model
    const t = fx.m.timeNs(500)
    const text = fx.m.timeOf(500)
    const want = fx.m.corpIds(961).filter((id) => {
      const mod = fx.m.modifiedOf('corp', id, 961)?.time ?? (fx.m.corpAt(id, 961) as CorpState).created
      return parseNs(mod) > t
    })
    const got = ids(expectOk(await list(`modified_after=${enc(text)}&limit=1024`)))
    for (const id of want) expect(got).toContain(id)
    for (const id of got) if (!want.includes(id)) expect(fx.m.laterCorps.has(id)).toBe(true)
    expect(expectOk(await list('modified_after=2999-01-01T00:00:00Z')).corporations).toEqual([])
    expect(ids(expectOk(await list('modified_after=2000-01-01T00:00:00Z&limit=1024')))).toHaveLength(56)
  })

  it('400 for modified_after that is not a UTC RFC 3339 time', async () => {
    for (const bad of ['yesterday', '2026-12-15', '2026-12-15T19:32:19+01:00', '1760000000']) {
      expectProblem(await list(`modified_after=${enc(bad)}`), 400)
    }
  })

  it('filters combine with AND', async () => {
    expect(ids(expectOk(await list('council_member=true&vs_id=2')))).toEqual(['2'])
    expect(expectOk(await list('council_member=true&vs_id=4')).corporations).toEqual([])
    const a = (fx.m.corpAt('4', 961) as CorpState).policy_address
    expect(expectOk(await list(`policy_address=${a}&council_member=true`)).corporations).toEqual([])
    expect(ids(expectOk(await list(`policy_address=${a}&council_member=false&vs_id=4`)))).toEqual(['4'])
  })
})

describe('Q43 At-Block-Height serves the list as of the block', () => {
  it('the list at heights over creation, update_corporation and the whole recording agrees with the model', async () => {
    for (const h of [1, 16, 17, 18, 40, 67, 68, 70, 71, 113, 300, 600, 918, 919, 961]) {
      await expectPage('', fx.m.corpIds(h), h)
    }
  })

  it('400 above the last processed block', async () => {
    expectOk(await list('', 961))
    expectProblem(await list('', 962), 400)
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

  it('L1916 a cursor is 400 without sort=tu, and a cursor that no page issued is 400 with it', async () => {
    expectOk(await list('limit=1'))
    expectProblem(await list('cursor=abc'), 400)
    expectProblem(await list('cursor=abc&sort=tu'), 400)
  })

  it('400 for include_deleted (no corporation is ever deleted) and for any unknown parameter', async () => {
    expectOk(await list('limit=1'))
    expectProblem(await list('include_deleted=true'), 400)
    expectProblem(await list('foo=1'), 400)
  })

  it('400 for a malformed uint64 filter', async () => {
    expectOk(await list('vs_id=1'))
    for (const bad of ['abc', '-1', '1.5']) expectProblem(await list(`vs_id=${bad}`), 400)
  })
})

describe('N5 L1945 every listed corporation carries spendable_balance', () => {
  it('serves it on each row, with at most the default concurrency of node calls at a time, and null for a row the node fails on', async () => {
    const all = corps()
    fx.node.spendable.set(all[0].policy_address, [{ denom: 'uvna', amount: '9' }])
    fx.node.spendableDelayMs = 20
    fx.node.spendablePeak = 0
    try {
      const body = expectOk(await list('limit=1024'))
      expect(body.corporations).toHaveLength(all.length)
      for (const c of body.corporations) {
        const own = fx.node.spendable.get(c.policy_address)
        expect(c.spendable_balance).toEqual(own ?? [])
      }
      expect(all.length).toBeGreaterThan(DEFAULT_PROXY_CONCURRENCY)
      expect(fx.node.spendablePeak).toBeGreaterThan(1)
      expect(fx.node.spendablePeak).toBeLessThanOrEqual(DEFAULT_PROXY_CONCURRENCY)
      fx.node.spendableMode = 'error'
      const failed = expectOk(await list('limit=1024'))
      for (const c of failed.corporations) expect(c.spendable_balance).toBeNull()
    } finally {
      fx.node.spendableMode = 'ok'
      fx.node.spendableDelayMs = 0
      fx.node.spendable.clear()
    }
  })
})
