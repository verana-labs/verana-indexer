// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The pagination, sort and parameter rules every list method of the module shares (Pagination, `sort`, E7).
import { expectOk, expectProblem, type Fx, getAt } from './_fixture'

// Registers the shared tests of a list method inside the current describe. `path` takes no query, `field` is the
// response array, `extra` is a valid filter the cases add (or '').
export function paginationSuite(
  fx: () => Fx,
  path: string,
  field: string,
  extra: string | (() => string) = '',
  key = 'id'
): void {
  const q = (s: string) => [typeof extra === 'function' ? extra() : extra, s].filter(Boolean).join('&')
  const all = async (s = 'limit=1024'): Promise<any[]> => expectOk(await getAt(fx(), `${path}?${q(s)}`))[field]
  const ids = (rows: any[]) => rows.map((r) => BigInt(r[key]))

  it('P1 the default sort is -id: ids strictly decrease', async () => {
    const rows = await all()
    const v = ids(rows)
    for (let i = 1; i < v.length; i++) expect(v[i] < v[i - 1]).toBe(true)
  })

  it('P2 sort=id and sort=%2Bid are ascending, sort=-id is the default', async () => {
    const down = await all()
    const up = await all('limit=1024&sort=id')
    expect(up.map((r) => r[key])).toEqual(down.map((r) => r[key]).reverse())
    expect((await all('limit=1024&sort=%2Bid')).map((r) => r[key])).toEqual(up.map((r) => r[key]))
    expect((await all('limit=1024&sort=-id')).map((r) => r[key])).toEqual(down.map((r) => r[key]))
  })

  it('P3 limit caps the page and max_id (exclusive) walks the pages with no gap', async () => {
    const full = await all()
    if (full.length < 3) return
    const got: any[] = []
    let max = ''
    for (let guard = 0; guard < 500; guard++) {
      const page = await all(`limit=2${max ? `&max_id=${max}` : ''}`)
      expect(page.length).toBeLessThanOrEqual(2)
      got.push(...page)
      if (page.length < 2) break
      max = page[page.length - 1][key]
    }
    expect(got.map((r) => r[key])).toEqual(full.map((r) => r[key]))
  })

  it('P4 min_id is inclusive, max_id exclusive', async () => {
    const full = await all()
    if (full.length < 3) return
    const mid = full[Math.floor(full.length / 2)][key]
    const lo = await all(`limit=1024&min_id=${mid}`)
    expect(lo.map((r) => r[key])).toEqual(full.filter((r) => BigInt(r[key]) >= BigInt(mid)).map((r) => r[key]))
    const hi = await all(`limit=1024&max_id=${mid}`)
    expect(hi.map((r) => r[key])).toEqual(full.filter((r) => BigInt(r[key]) < BigInt(mid)).map((r) => r[key]))
  })

  it('P5 the default limit is 64 and 1024 is the largest', async () => {
    const dflt = await all('')
    const full = await all()
    expect(dflt.map((r) => r[key])).toEqual(full.slice(0, 64).map((r) => r[key]))
    expect(dflt.length).toBeLessThanOrEqual(64)
  })

  it.each(['limit=0', 'limit=1025', 'limit=abc', 'limit=-1', 'limit=1.5'])('P6 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it.each(['sort=name', 'sort=--id', 'sort=id,-id', 'sort=ID'])('P7 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it.each(['min_id=abc', 'max_id=abc', 'min_id=-1', 'max_id=1.5'])('P8 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it('B1 an unknown parameter is HTTP 400', async () => {
    expectProblem(await getAt(fx(), `${path}?${q('nonsense=1')}`), 400)
  })
}
