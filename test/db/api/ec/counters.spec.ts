import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import type { ApiFixture } from '../harness'
import { openVsFixture } from '../vs/fixture'

jest.setTimeout(120000)

const ES = '/v5/ecosystem'
const CS = '/v5/credential-schema'
const CO = '/v5/corporation'
const ONE = 10n ** 18n
const dec = (n: bigint): string => `${n / ONE}.${(n % ONE).toString().padStart(18, '0')}`

let fx: ApiFixture
let last = 0
let ecoIds: string[] = []
let tuOf = new Map<string, bigint>()

const put = async (kind: string, id: string, metric: string, height: number, value: bigint): Promise<void> => {
  await fx.t.db('entity_metric_changes').insert({ kind, id, metric, height: String(height), value: value.toString() })
  await fx.t
    .db('entity_metric_current')
    .insert({ kind, id, metric, value: value.toString() })
    .onConflict(['kind', 'id', 'metric'])
    .merge()
}

beforeAll(async () => {
  fx = await openVsFixture()
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
  const list = await fx.get(`${ES}/list?limit=1024`)
  ecoIds = list.json.ecosystems.map((e: { id: string }) => e.id).slice(0, 6)
  // ecosystems 0..5 get tu 5, 3, 3, 0 (no row), 9, 3 (in units of 1e18); a smaller earlier value for the first
  const tu = [5n, 3n, 3n, 0n, 9n, 3n]
  await put('ECOSYSTEM', ecoIds[0], 'tu', Math.max(1, last - 1), 2n * ONE)
  for (const [i, v] of tu.entries()) {
    tuOf.set(ecoIds[i], v * ONE)
    if (v > 0n) await put('ECOSYSTEM', ecoIds[i], 'tu', last, v * ONE)
  }
  await put('ECOSYSTEM', ecoIds[1], 'accreditations', last, 4n)
  await put('ECOSYSTEM', ecoIds[2], 'accreditations', last, 1n)
  await put('ECOSYSTEM', ecoIds[2], 'participations', last, 7n)
  await put('ECOSYSTEM', ecoIds[4], 'ecosystem_slash_events', last, 2n)
  tuOf = new Map(tuOf)
}, 180000)
afterAll(async () => {
  await fx?.close()
})

const order = (r: { json: { ecosystems: { id: string }[] } }): string[] => r.json.ecosystems.map((e) => e.id)
const known = (r: { json: { ecosystems: { id: string }[] } }): string[] => order(r).filter((id) => ecoIds.includes(id))

// ids of the seeded ecosystems by tu descending, ties by id descending (the id sort direction of the page)
const byTu = (dir: 1 | -1): string[] =>
  [...ecoIds].sort((a, b) => {
    const d = (tuOf.get(a) ?? 0n) - (tuOf.get(b) ?? 0n)
    if (d !== 0n) return d < 0n ? -dir : dir
    return Number(BigInt(a) - BigInt(b)) * dir
  })

describe('F8-F14 ES-QRY-2 sort=tu', () => {
  test('sort=tu lists by tu ascending, ties by id ascending', async () => {
    const r = await fx.get(`${ES}/list?sort=tu&limit=1024`)
    expect(r.status).toBe(200)
    const ids = known(r)
    expect(ids).toEqual(byTu(1))
  })

  test('sort=-tu lists by tu descending, ties by id descending, and sort=%2Btu is ascending', async () => {
    const desc = await fx.get(`${ES}/list?sort=-tu&limit=1024`)
    expect(known(desc)).toEqual(byTu(-1))
    const asc = await fx.get(`${ES}/list?sort=%2Btu&limit=1024`)
    expect(known(asc)).toEqual(byTu(1))
  })

  test('a cursor continues the order across pages, and the last page carries a null cursor', async () => {
    const all = order(await fx.get(`${ES}/list?sort=-tu&limit=1024`))
    const got: string[] = []
    let cursor: string | null | undefined
    for (let guard = 0; guard < all.length + 2; guard++) {
      const r = await fx.get(`${ES}/list?sort=-tu&limit=3${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`)
      expect(r.status).toBe(200)
      got.push(...order(r))
      cursor = r.json.next_cursor
      if (cursor === null || cursor === undefined) break
    }
    expect(got).toEqual(all)
    expect(cursor).toBeNull()
  })

  test('a sort by id carries no next_cursor', async () => {
    const r = await fx.get(`${ES}/list?limit=2`)
    expect(Object.hasOwn(r.json, 'next_cursor')).toBe(false)
  })

  test('a cursor is bound to its sort, its filters and its block', async () => {
    const page = await fx.get(`${ES}/list?sort=-tu&limit=2`)
    const cursor = encodeURIComponent(page.json.next_cursor)
    expect((await fx.get(`${ES}/list?sort=tu&limit=2&cursor=${cursor}`)).status).toBe(400)
    expect((await fx.get(`${ES}/list?sort=-tu&limit=2&min_accreditations=1&cursor=${cursor}`)).status).toBe(400)
    expect(
      (await fx.get(`${ES}/list?sort=-tu&limit=2&cursor=${cursor}`, { 'At-Block-Height': String(last - 1) })).status
    ).toBe(400)
    expect((await fx.get(`${ES}/list?cursor=${cursor}`)).status).toBe(400)
    expect((await fx.get(`${ES}/list?sort=-tu&limit=2&cursor=garbage`)).status).toBe(400)
  })

  test('a sort column other than tu answers 400', async () => {
    for (const bad of ['tux', 'TU', '--tu', 'tu,id', 'name'])
      expect((await fx.get(`${ES}/list?sort=${encodeURIComponent(bad)}`)).status).toBe(400)
  })

  test('the order at an earlier block is the order of that block', async () => {
    const r = await fx.get(`${ES}/list?sort=-tu&limit=1024`, { 'At-Block-Height': String(last - 1) })
    expect(r.status).toBe(200)
    const first = r.json.ecosystems.find((e: { id: string }) => e.id === ecoIds[0])
    expect(first.tu).toBe(dec(2n * ONE))
  })
})

describe('C20 ES-QRY-2 bounds', () => {
  test('min_tu keeps the ecosystems at or above it and max_tu those strictly below it', async () => {
    const min = await fx.get(`${ES}/list?min_tu=${dec(5n * ONE)}&limit=1024`)
    expect(new Set(order(min))).toEqual(new Set(ecoIds.filter((id) => (tuOf.get(id) ?? 0n) >= 5n * ONE)))
    const max = await fx.get(`${ES}/list?max_tu=${dec(3n * ONE)}&limit=1024`)
    expect(order(max).filter((id) => ecoIds.includes(id))).toEqual(
      ecoIds.filter((id) => (tuOf.get(id) ?? 0n) < 3n * ONE)
    )
    const empty = await fx.get(`${ES}/list?min_tu=${dec(3n * ONE)}&max_tu=${dec(3n * ONE)}&limit=1024`)
    expect(order(empty)).toEqual([])
  })

  test('integer bounds on accreditations, participations and slash events', async () => {
    const acc = await fx.get(`${ES}/list?min_accreditations=2&limit=1024`)
    expect(known(acc)).toEqual([ecoIds[1]])
    const part = await fx.get(`${ES}/list?min_participations=7&max_participations=8&limit=1024`)
    expect(known(part)).toEqual([ecoIds[2]])
    const slash = await fx.get(`${ES}/list?min_ecosystem_slash_events=1&limit=1024`)
    expect(known(slash)).toEqual([ecoIds[4]])
  })

  test('a bound combines with sort=tu and with the cursor', async () => {
    const r = await fx.get(`${ES}/list?min_tu=${dec(3n * ONE)}&sort=-tu&limit=2`)
    expect(order(r)).toEqual(
      byTu(-1)
        .filter((id) => (tuOf.get(id) ?? 0n) >= 3n * ONE)
        .slice(0, 2)
    )
    const next = await fx.get(
      `${ES}/list?min_tu=${dec(3n * ONE)}&sort=-tu&limit=2&cursor=${encodeURIComponent(r.json.next_cursor)}`
    )
    expect(next.status).toBe(200)
  })

  test('a bound that is not a number, is negative, fractional, empty or beyond uint64 answers 400', async () => {
    for (const bad of ['abc', '-1', '1.5', '', '18446744073709551616'])
      expect((await fx.get(`${ES}/list?min_accreditations=${bad}`)).status).toBe(400)
    for (const bad of ['abc', '-1', '']) expect((await fx.get(`${ES}/list?max_tu=${bad}`)).status).toBe(400)
  })

  test('the bounds of exchanged credentials and the trust parameters are served', async () => {
    for (const n of ['min_issued', 'max_issued', 'min_verified', 'max_verified'])
      expect((await fx.get(`${ES}/list?${n}=0&limit=1`)).status).toBe(200)
    for (const n of ['q=ab', 'trusted=true', 'trust_data=summary'])
      expect((await fx.get(`${ES}/list?${n}`)).status).toBe(200)
    for (const n of ['q=a', 'trust_data=true', 'trusted=1']) expect((await fx.get(`${ES}/list?${n}`)).status).toBe(400)
  })

  test('there is no per-role participations pair', async () => {
    expect((await fx.get(`${ES}/list?min_participations_issuer=1`)).status).toBe(400)
  })
})

describe('C1 counters on the objects', () => {
  test('a list entry and a Get carry the counters as numbers, tu a decimal string and fiat_value', async () => {
    const list = await fx.get(`${ES}/list?limit=1024`)
    const o = list.json.ecosystems.find((e: { id: string }) => e.id === ecoIds[2])
    expect(o).toMatchObject({ accreditations: 1, participations: 7, tu: dec(3n * ONE), ecosystem_slash_events: 0 })
    expect(typeof o.fiat_value).toBe('string')
    const get = await fx.get(`${ES}/get/${ecoIds[2]}`)
    expect(get.json.ecosystem).toMatchObject({ accreditations: 1, participations: 7, tu: dec(3n * ONE) })
    expect(get.json.ecosystem.fiat_value).toBe(o.fiat_value)
  })

  test('an ecosystem without a metric row has every counter at 0 and tu 0', async () => {
    const o = (await fx.get(`${ES}/get/${ecoIds[3]}`)).json.ecosystem
    expect(o).toMatchObject({ accreditations: 0, accreditations_holder: 0, participations: 0, tu: dec(0n) })
  })

  test('a past block reads the last value at or below it', async () => {
    const o = (await fx.get(`${ES}/get/${ecoIds[0]}`, { 'At-Block-Height': String(last - 1) })).json.ecosystem
    expect(o.tu).toBe(dec(2n * ONE))
  })

  test('the schemas carry the counters and take the same bounds', async () => {
    const list = await fx.get(`${CS}/list?limit=1024`)
    const s = list.json.schemas[0]
    expect(typeof s.accreditations).toBe('number')
    expect(typeof s.participations).toBe('number')
    expect(s.tu).toMatch(/^\d+\.\d{18}$/)
    const bound = await fx.get(`${CS}/list?min_accreditations=1&limit=1024`)
    expect(bound.json.schemas.every((x: { accreditations: number }) => x.accreditations >= 1)).toBe(true)
    const none = await fx.get(`${CS}/list?min_accreditations=100000&limit=1024`)
    expect(none.json.schemas).toEqual([])
    expect((await fx.get(`${CS}/list?q=ab`)).json.detail).toBe('unknown parameter "q"')
  })
})

describe('CO-QRY-2 sort=tu and counters', () => {
  test('sort=tu follows the trust deposit tu, a corporation without a deposit counting 0', async () => {
    const deposits = (await fx.t.db('trust_deposit_v').whereNull('valid_to').select('entry_id', 'tu')) as {
      entry_id: string
      tu: string
    }[]
    const tu = new Map(deposits.map((d) => [d.entry_id, BigInt(d.tu.replace('.', ''))]))
    const r = await fx.get(`${CO}/list?sort=-tu&limit=1024`)
    expect(r.status).toBe(200)
    const ids = r.json.corporations.map((c: { id: string }) => c.id)
    const want = [...ids].sort((a, b) => {
      const d = (tu.get(b) ?? 0n) - (tu.get(a) ?? 0n)
      return d !== 0n ? (d < 0n ? -1 : 1) : Number(BigInt(b) - BigInt(a))
    })
    expect(ids).toEqual(want)
  })

  test('the cursor of a corporation list walks all pages', async () => {
    const all = (await fx.get(`${CO}/list?sort=tu&limit=1024`)).json.corporations.map((c: { id: string }) => c.id)
    const got: string[] = []
    let cursor: string | null | undefined
    for (let guard = 0; guard < all.length + 2; guard++) {
      const r = await fx.get(`${CO}/list?sort=tu&limit=2${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`)
      got.push(...r.json.corporations.map((c: { id: string }) => c.id))
      cursor = r.json.next_cursor
      if (cursor === null || cursor === undefined) break
    }
    expect(got).toEqual(all)
  })

  test('a corporation carries the fourteen counters and pending_validations, and no counter bound exists', async () => {
    const c = (await fx.get(`${CO}/list?limit=1`)).json.corporations[0]
    const names = ['accreditations', 'participations'].flatMap((f) => [
      f,
      ...['ecosystem', 'issuer_grantor', 'issuer', 'verifier_grantor', 'verifier', 'holder'].map((r) => `${f}_${r}`),
    ])
    expect(names).toHaveLength(14)
    for (const n of names) expect(typeof c[n]).toBe('number')
    expect(typeof c.pending_validations).toBe('number')
    expect(c).not.toHaveProperty('tu')
    expect((await fx.get(`${CO}/list?min_accreditations=1`)).status).toBe(400)
  })
})
