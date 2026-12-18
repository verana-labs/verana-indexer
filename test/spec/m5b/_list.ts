// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The AC-QRY-2 filters evaluated on the model, and the shared pagination cases of the list methods.
import type { Env, View } from './_derived'
import { expectOk, expectProblem, type Fx, getAt } from './_fixture'
import { dec, parseNs } from './_recording'

export interface Filter {
  corporation_id?: string
  vs_id?: string
  vid?: string
  schema_id?: string
  ecosystem_id?: string
  role?: string
  accreditation_state?: string
  onboarding_state?: string
  renewal_pending?: boolean
  validator_accreditation_id?: string
  validator_corporation_id?: string
  only_valid?: boolean
  barred?: boolean
  when?: string
  min_effective_until?: string
  max_effective_until?: string
  modified_after?: string
  include_deleted?: boolean
  // counter bounds by field name
  min?: Record<string, string>
  max?: Record<string, string>
}

export const DELETED = ['REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED']

export function query(f: Filter): string {
  const p: string[] = []
  for (const [k, v] of Object.entries(f)) {
    if (k === 'min' || k === 'max') {
      for (const [name, val] of Object.entries(v as Record<string, string>))
        p.push(`${k}_${name}=${encodeURIComponent(val)}`)
    } else if (v !== undefined) p.push(`${k}=${encodeURIComponent(String(v))}`)
  }
  return p.join('&')
}

const ns = (t: string): bigint => parseNs(t)

// The counter value of an entry for a bound: tu as a scaled integer, the others as numbers
function counterOf(c: Record<string, any>, name: string): bigint {
  return name === 'tu' ? dec(c.tu) : BigInt(c[name])
}
const boundOf = (name: string, text: string): bigint => (name === 'tu' ? dec(text) : BigInt(text))

// The ids of the list the model gives, newest first
export function expectedList(fx: Fx, env: Env, f: Filter): View[] {
  const d = fx.d
  const h = env.h
  const w = fx.w
  const includeDeleted =
    f.include_deleted === true || (f.accreditation_state !== undefined && DELETED.includes(f.accreditation_state))
  const out = d.views(h).filter((v) => {
    if (v.deleted && !includeDeleted) return false
    const s = v.st
    if (f.corporation_id !== undefined && v.corp !== f.corporation_id) return false
    if (f.vs_id !== undefined && s.vs_id !== f.vs_id) return false
    if (f.vid !== undefined && env.vid.get(s.vs_id) !== f.vid) return false
    if (f.schema_id !== undefined && s.schema_id !== f.schema_id) return false
    if (f.ecosystem_id !== undefined && d.ecoOfSchema(s.schema_id) !== f.ecosystem_id) return false
    if (f.role !== undefined && s.role !== f.role) return false
    if (f.accreditation_state !== undefined && v.state !== f.accreditation_state) return false
    if (f.onboarding_state !== undefined && s.onboarding_state !== f.onboarding_state) return false
    if (f.renewal_pending !== undefined && v.renewal_pending !== f.renewal_pending) return false
    if (f.validator_accreditation_id !== undefined && s.validator_accreditation_id !== f.validator_accreditation_id)
      return false
    if (f.validator_corporation_id !== undefined) {
      const wv = s.validator_accreditation_id === null ? undefined : d.view(s.validator_accreditation_id, h)
      if (wv === undefined || wv.corp !== f.validator_corporation_id) return false
    }
    if (f.only_valid === true && !v.active) return false
    if (f.barred !== undefined && v.barred !== f.barred) return false
    if (f.when !== undefined) {
      if (s.effective_from === null || ns(s.effective_from) > ns(f.when)) return false
      if (s.effective_until !== null && ns(s.effective_until) <= ns(f.when)) return false
    }
    if (
      f.min_effective_until !== undefined &&
      (s.effective_until === null || ns(s.effective_until) < ns(f.min_effective_until))
    )
      return false
    if (
      f.max_effective_until !== undefined &&
      (s.effective_until === null || ns(s.effective_until) >= ns(f.max_effective_until))
    )
      return false
    if (f.modified_after !== undefined) {
      const m = w.lastItemTime('ACCREDITATION', v.id, h)
      if (m === null || ns(m) <= ns(f.modified_after)) return false
    }
    if (f.min || f.max) {
      const c = d.accCounters(v, h)
      for (const [name, val] of Object.entries(f.min ?? {})) if (counterOf(c, name) < boundOf(name, val)) return false
      for (const [name, val] of Object.entries(f.max ?? {})) if (counterOf(c, name) >= boundOf(name, val)) return false
    }
    return true
  })
  return out.sort((a, b) => (BigInt(b.id) < BigInt(a.id) ? -1 : 1))
}

// Registers the shared pagination cases of a list inside the current describe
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
    const v = ids(await all())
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
    expect((await all(`limit=1024&min_id=${mid}`)).map((r) => r[key])).toEqual(
      full.filter((r) => BigInt(r[key]) >= BigInt(mid)).map((r) => r[key])
    )
    expect((await all(`limit=1024&max_id=${mid}`)).map((r) => r[key])).toEqual(
      full.filter((r) => BigInt(r[key]) < BigInt(mid)).map((r) => r[key])
    )
  })

  it('P5 the default limit is 64 and 1024 is the largest', async () => {
    const dflt = await all('')
    const full = await all()
    expect(dflt.map((r) => r[key])).toEqual(full.slice(0, 64).map((r) => r[key]))
  })

  it.each(['limit=0', 'limit=1025', 'limit=abc', 'limit=-1', 'limit=1.5'])('P6 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it.each(['sort=name', 'sort=--id', 'sort=id,-id', 'sort=ID', 'sort='])('P7 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it.each(['min_id=abc', 'max_id=abc', 'min_id=-1', 'max_id=1.5'])('P8 400 for %s', async (s) => {
    expectProblem(await getAt(fx(), `${path}?${q(s)}`), 400)
  })

  it('B1 an unknown parameter is HTTP 400', async () => {
    expectProblem(await getAt(fx(), `${path}?${q('nonsense=1')}`), 400)
  })
}
