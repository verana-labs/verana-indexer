// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// STATS-QRY-2 Get Stats Range and STATS-QRY-5 List Most Active Entities, as suites over one dataset
import { expect, it } from '@jest/globals'
import { mostActive, mostActiveFrom, mostActiveUntil, rangeExpect, sumDeltas, totalFields } from './_expect'
import {
  ENTITY_KINDS,
  expectOk,
  expectProblem,
  type Fx,
  getAt,
  interestingHeights,
  keysOf,
  shape,
  spread,
  withoutId,
} from './_fixture'
import {
  bucketStart,
  GRANULARITIES,
  type Granularity,
  HOUR_NS,
  IDX,
  type Kind,
  nextBucket,
  renderNs,
  tiling,
} from './_recording'

const enc = encodeURIComponent
const idsOf = (eks: string[]): string[] => eks.map((e) => e.split(':')[1])

interface RangeArgs {
  from: bigint
  until: bigint
  kind: Kind
  ids?: string[]
  g?: Granularity
  result?: string
}

export function rangeQuery(a: RangeArgs): string {
  const q = [
    `timestamp_from=${enc(renderNs(a.from))}`,
    `timestamp_until=${enc(renderNs(a.until))}`,
    `entity_type=${a.kind}`,
  ]
  if (a.kind !== 'GLOBAL' && a.ids) q.push(`entity_ids=${a.ids.join(',')}`)
  if (a.g) q.push(`granularity=${a.g}`)
  if (a.result) q.push(`result_type=${a.result}`)
  return q.join('&')
}

// The whole span of the recording, to whole hours
export const spanOf = (fx: Fx): { from: bigint; until: bigint } => ({
  from: bucketStart('HOUR', fx.o.timeAt(fx.o.initialHeight)),
  until: bucketStart('HOUR', fx.o.timeAt(fx.o.lastHeight)) + HOUR_NS,
})

// Compares a response with the reference of the same query
export function expectRange(body: any, fx: Fx, a: RangeArgs, height: number, resultType = 'BUCKETS_AND_TOTAL'): void {
  const ids = a.kind === 'GLOBAL' ? [] : [...new Set(a.ids ?? [])]
  const want = rangeExpect(fx.o, a.kind, a.kind === 'GLOBAL' ? ['0'] : ids, a.g ?? null, a.from, a.until, height)
  expect(body.block_height).toBe(String(height))
  expect(body.timestamp_from).toBe(renderNs(a.from))
  expect(body.timestamp_until).toBe(renderNs(a.until))
  expect(body.entity_type).toBe(a.kind)
  expect(body.entity_ids).toEqual(ids)
  expect(body.result_type).toBe(resultType)
  if (want.granularity !== undefined) expect(body.granularity).toBe(want.granularity)
  else expect(body.granularity === null || ['HOUR', 'DAY', 'MONTH'].includes(body.granularity)).toBe(true)
  if (resultType !== 'TOTAL') expect(body.buckets.map(withoutId)).toEqual(want.buckets)
  else expect('buckets' in body).toBe(false)
  if (resultType !== 'BUCKETS') expect(body.total).toEqual(want.total)
  else expect('total' in body).toBe(false)
}

export function rangeSuite(fx: () => Fx): void {
  it('the buckets and totals of the whole span equal the reference for every kind (A9 A10 S23)', async () => {
    const { from, until } = spanOf(fx())
    const h = fx().o.lastHeight
    for (const kind of ENTITY_KINDS) {
      const ids = idsOf(keysOf(fx().o, kind, 3))
      // entity_ids is required for every kind but GLOBAL (L4914)
      if (kind !== 'GLOBAL' && ids.length === 0) continue
      const a: RangeArgs = { from, until, kind, ids }
      const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
      shape('StatsResponse', body, ['buckets', 'total'])
      for (const b of body.buckets) shape('StatsEntry', b)
      expectRange(body, fx(), a, h)
    }
  })

  it('an explicit granularity returns the rows whose timestamp is in [from, until), none floored (A9)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const wide = {
      from: bucketStart('MONTH', from),
      until: nextBucket('MONTH', bucketStart('MONTH', until - 1n)),
    }
    for (const g of GRANULARITIES) {
      for (const kind of ['GLOBAL', 'CORPORATION', 'ECOSYSTEM'] as Kind[]) {
        const ids = idsOf(keysOf(o, kind, 2))
        const a: RangeArgs = { ...(g === 'HOUR' ? { from, until } : wide), kind, ids, g }
        expectRange(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`)), fx(), a, o.lastHeight)
      }
    }
    // a DAY bucket that began before `from` is not returned, even though it overlaps the range
    const day = o.rowsAt('GLOBAL', 'DAY', o.lastHeight)[0]
    const a: RangeArgs = { from: day.start + HOUR_NS, until: day.start + 30n * HOUR_NS, kind: 'GLOBAL', g: 'DAY' }
    const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
    expect(body.buckets.map((b: any) => b.timestamp)).not.toContain(renderNs(day.start))
    expectRange(body, fx(), a, o.lastHeight)
  })

  it('result_type BUCKETS has no total and TOTAL has no buckets; the default is both (L4915)', async () => {
    const { from, until } = spanOf(fx())
    for (const kind of ['GLOBAL', 'CREDENTIAL_SCHEMA'] as Kind[]) {
      const ids = idsOf(keysOf(fx().o, kind, 2))
      if (kind !== 'GLOBAL' && ids.length === 0) continue
      const a: RangeArgs = { from, until, kind, ids }
      for (const result of ['BUCKETS', 'TOTAL', 'BUCKETS_AND_TOTAL']) {
        const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery({ ...a, result })}`))
        shape('StatsResponse', body, ['buckets', 'total'])
        expectRange(body, fx(), a, fx().o.lastHeight, result)
      }
    }
  })

  it('totals are one sum of the deltas of the tiled rows, per entity id and "global" for GLOBAL (S23)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery({ from, until, kind: 'GLOBAL' })}`))
    expect(Object.keys(body.total)).toEqual(['global'])
    expect(Object.keys(body.total.global).sort()).toEqual(Object.keys(totalFields(sumDeltas([]))).sort())
    // telescoping: from the origin, the totals of the level metrics are the last cumulative values
    const last = o.valueAt('GLOBAL', o.lastHeight)
    const rows = o.rangeRows('GLOBAL', null, from, until, o.lastHeight).map((r) => r.row)
    expect(rows.length).toBeGreaterThan(0)
    expect(body.total.global.delta_accreditations).toBe(Number(last[IDX.accreditations]))
    expect(body.total.global.delta_participations).toBe(Number(last[IDX.participations]))
    expect(body.total.global.delta_corporations).toBe(Number(last[IDX.corporations]))
    expect(body.total.global.delta_issued).toBe(Number(last[IDX.issued]))
  })

  it('the range at a past block holds only the changes up to that block (A1 S22)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    for (const h of spread(interestingHeights(o, 12), 8)) {
      for (const kind of ['GLOBAL', 'ECOSYSTEM', 'CORPORATION', 'ACCREDITATION'] as Kind[]) {
        const ids = idsOf(keysOf(o, kind, 3)).filter((id) => o.exists(`${kind}:${id}`, h))
        if (kind !== 'GLOBAL' && ids.length === 0) continue
        const a: RangeArgs = { from, until, kind, ids }
        expectRange(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`, h)), fx(), a, h)
      }
    }
  })

  it('single-hour ranges and unaligned bounds are tiled by the v4 walk (A9)', async () => {
    const o = fx().o
    const rows = o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)
    for (const row of spread(rows, 4)) {
      const cases: [bigint, bigint][] = [
        [row.start, row.start + HOUR_NS],
        [row.start + HOUR_NS / 2n, row.start + 2n * HOUR_NS],
        [row.start, row.start + HOUR_NS + HOUR_NS / 3n],
        [row.start + 1n, row.start + 2n],
        [row.start - HOUR_NS, row.start + 1n],
      ]
      for (const [from, until] of cases) {
        const a: RangeArgs = { from, until, kind: 'GLOBAL' }
        const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
        expectRange(body, fx(), a, o.lastHeight)
        for (const t of tiling(from, until)) expect(t.start % HOUR_NS === 0n).toBe(true)
      }
    }
  })

  it('a range with no row, before the origin or after the response block, is 200 with zero totals (A10 vi, S24)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const day = 24n * HOUR_NS
    const ids = idsOf(keysOf(o, 'CORPORATION', 1))
    if (ids.length === 0) return
    const ranges: [bigint, bigint][] = [
      [from - 40n * day, from - day],
      [until, until + 3n * day],
      [until + 40n * day, until + 80n * day],
    ]
    for (const [f, u] of ranges) {
      for (const kind of ['GLOBAL', 'CORPORATION'] as Kind[]) {
        const a: RangeArgs = { from: f, until: u, kind, ids }
        const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
        expect(body.buckets).toEqual([])
        const key = kind === 'GLOBAL' ? 'global' : ids[0]
        expect(body.total[key]).toEqual(totalFields(sumDeltas([])))
        expect(body.total[key].delta_tu).toBe('0.000000000000000000')
      }
    }
  })

  it('an existing entity with no row in the range has zero totals; ids repeat once and keep their order (A10 i ii)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const keys = keysOf(o, 'VERIFIABLE_SERVICE', 4)
    const ids = idsOf(keys)
    if (ids.length >= 2) {
      const order = [...ids].reverse()
      const dup = [order[0], order[1], order[0]]
      const a: RangeArgs = { from, until, kind: 'VERIFIABLE_SERVICE', ids: dup }
      const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
      expect(body.entity_ids).toEqual([order[0], order[1]])
      expectRange(body, fx(), a, o.lastHeight)
      // buckets are grouped by entity in the order of entity_ids, then by timestamp
      const seen: string[] = []
      for (const b of body.buckets) if (seen[seen.length - 1] !== b.entity_id) seen.push(b.entity_id)
      expect(new Set(seen).size).toBe(seen.length)
      for (const id of dup) expect(Object.keys(body.total)).toContain(id)
    }
    // an entity that exists but changed outside the range
    const first = o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0]
    for (const kind of ['ECOSYSTEM', 'CORPORATION'] as Kind[]) {
      const ek = keysOf(o, kind, 1)[0]
      if (!ek) continue
      const a: RangeArgs = {
        from: first.start - 10n * 24n * HOUR_NS,
        until: first.start - 9n * 24n * HOUR_NS,
        kind,
        ids: idsOf([ek]),
      }
      const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
      expect(body.buckets).toEqual([])
      expect(body.total[idsOf([ek])[0]]).toEqual(totalFields(sumDeltas([])))
    }
  })

  it('the range of an entity names the totals of its own scope only (S6)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    for (const kind of ENTITY_KINDS.slice(1)) {
      const eks = keysOf(o, kind, 3)
      if (eks.length === 0) continue
      const a: RangeArgs = { from, until, kind, ids: idsOf(eks), result: 'TOTAL' }
      const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
      // the order of the keys of a parsed object is not the order of the text, so compare as sets
      expect(Object.keys(body.total).sort()).toEqual([...idsOf(eks)].sort())
    }
  })

  it('400 for a range that is empty or reversed, a mismatch between entity_type and entity_ids, a missing required parameter', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const t = (x: bigint): string => enc(renderNs(x))
    const ok = `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=GLOBAL`
    const ids = idsOf(keysOf(o, 'ECOSYSTEM', 1))
    const bad = [
      `timestamp_from=${t(from)}&timestamp_until=${t(from)}&entity_type=GLOBAL`,
      `timestamp_from=${t(until)}&timestamp_until=${t(from)}&entity_type=GLOBAL`,
      `${ok}&entity_ids=1`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=ECOSYSTEM`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=ECOSYSTEM&entity_ids=`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=ECOSYSTEM&entity_ids=${ids[0] ?? '1'},x`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=ECOSYSTEM&entity_ids=x`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=ECOSYSTEM&entity_ids=01`,
      `timestamp_until=${t(until)}&entity_type=GLOBAL`,
      `timestamp_from=${t(from)}&entity_type=GLOBAL`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}`,
      '',
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/stats?${q}`), 400)
  })

  it('400 for a malformed enum or datetime, a numeric code, an unknown parameter, a pagination key (L116 L51 L819)', async () => {
    const { from, until } = spanOf(fx())
    const t = (x: bigint): string => enc(renderNs(x))
    const base = `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=GLOBAL`
    const bad = [
      `${base}&granularity=hour`,
      `${base}&granularity=1`,
      `${base}&granularity=YEAR`,
      `${base}&result_type=total`,
      `${base}&result_type=2`,
      `${base}&result_type=ALL`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=global`,
      `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=0`,
      `timestamp_from=${enc('2026-12-16T10:00:00+01:00')}&timestamp_until=${t(until)}&entity_type=GLOBAL`,
      `timestamp_from=${enc('2026-12-16T10:00:00')}&timestamp_until=${t(until)}&entity_type=GLOBAL`,
      `timestamp_from=${enc('2026-12-16')}&timestamp_until=${t(until)}&entity_type=GLOBAL`,
      `timestamp_from=${t(from)}&timestamp_until=${enc('2099-01-01T00:00:00+00:00')}&entity_type=GLOBAL`,
      `${base}&foo=1`,
      `${base}&limit=10`,
      `${base}&sort=-id`,
      `${base}&min_id=1`,
      `${base}&cursor=x`,
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/stats?${q}`), 400)
  })

  it('404 when an id of entity_ids names no entity at the response block (A19)', async () => {
    const o = fx().o
    const { from, until } = spanOf(fx())
    const t = (x: bigint): string => enc(renderNs(x))
    for (const kind of ENTITY_KINDS.slice(1)) {
      const base = `timestamp_from=${t(from)}&timestamp_until=${t(until)}&entity_type=${kind}`
      expectProblem(await getAt(fx(), `/v5/stats/stats?${base}&entity_ids=999999999`), 404)
      const real = idsOf(keysOf(o, kind, 1))
      if (real.length > 0)
        expectProblem(await getAt(fx(), `/v5/stats/stats?${base}&entity_ids=${real[0]},999999999`), 404)
      // an entity that is created after the response block does not exist at it
      const late = o.idsOf(kind).find((id) => (o.created.get(`${kind}:${id}`) as number) > o.initialHeight + 1)
      if (late) {
        const h = (o.created.get(`${kind}:${late}`) as number) - 1
        expectProblem(await getAt(fx(), `/v5/stats/stats?${base}&entity_ids=${late}`, h), 404)
        expectOk(await getAt(fx(), `/v5/stats/stats?${base}&entity_ids=${late}`, h + 1))
      }
    }
  })
}

export function mostActiveSuite(fx: () => Fx): void {
  const KINDS_RANKED: Kind[] = ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'VERIFIABLE_SERVICE', 'CORPORATION']

  it('the ranking with the defaults equals the reference at the last and at earlier blocks (A13 A1)', async () => {
    const o = fx().o
    for (const h of spread(interestingHeights(o, 10), 6)) {
      for (const kind of KINDS_RANKED) {
        const body = expectOk(await getAt(fx(), `/v5/stats/most-active?entity_type=${kind}`, h))
        shape('MostActiveEntities', body)
        expect(body.block_height).toBe(String(h))
        expect(body.entity_type).toBe(kind)
        expect(body.timestamp_from).toBe(renderNs(mostActiveFrom(o)))
        expect(body.timestamp_until).toBe(renderNs(mostActiveUntil(o, h)))
        expect(body.entities).toEqual(
          mostActive(o, kind, mostActiveFrom(o), mostActiveUntil(o, h), h, 6).map((e) => ({ ...e }))
        )
        for (const e of body.entities) {
          expect(typeof e.entity_id).toBe('string')
          expect(Object.keys(e).sort()).toEqual(['entity_id', 'issued', 'total', 'verified'])
          expect(e.total).toBe(e.issued + e.verified)
        }
      }
    }
  })

  it('limit 1 to 100 cuts the ranking, ties go by ascending id, an entity with no exchange is left out (L5014)', async () => {
    const o = fx().o
    for (const kind of KINDS_RANKED) {
      const full = mostActive(o, kind, mostActiveFrom(o), mostActiveUntil(o, o.lastHeight), o.lastHeight, 100)
      for (const limit of [1, 2, 3, 100]) {
        const body = expectOk(await getAt(fx(), `/v5/stats/most-active?entity_type=${kind}&limit=${limit}`))
        expect(body.entities).toEqual(full.slice(0, limit))
        expect(body.entities.length).toBeLessThanOrEqual(limit)
      }
      for (let i = 1; i < full.length; i++) {
        expect(full[i - 1].total >= full[i].total).toBe(true)
        if (full[i - 1].total === full[i].total)
          expect(Number(full[i - 1].entity_id) < Number(full[i].entity_id)).toBe(true)
      }
      for (const e of full) expect(e.total).toBeGreaterThan(0)
    }
  })

  it('an explicit whole-hour range sums the deltas of the rows it tiles (A9 A13)', async () => {
    const o = fx().o
    const first = mostActiveFrom(o)
    const last = mostActiveUntil(o, o.lastHeight)
    const ranges: [bigint, bigint][] = [
      [first, last],
      [first, first + HOUR_NS],
      [last - HOUR_NS, last],
      [first - 24n * HOUR_NS, last + 24n * HOUR_NS],
      [last, last + 5n * HOUR_NS],
    ]
    for (const [from, until] of ranges) {
      for (const kind of KINDS_RANKED) {
        const q = `entity_type=${kind}&timestamp_from=${enc(renderNs(from))}&timestamp_until=${enc(renderNs(until))}&limit=100`
        const body = expectOk(await getAt(fx(), `/v5/stats/most-active?${q}`))
        expect(body.timestamp_from).toBe(renderNs(from))
        expect(body.timestamp_until).toBe(renderNs(until))
        expect(body.entities).toEqual(mostActive(o, kind, from, until, o.lastHeight, 100))
      }
    }
  })

  it('400 for a missing or wrong entity_type, a range off the hour or reversed, a limit out of range, a pagination key', async () => {
    const o = fx().o
    const from = mostActiveFrom(o)
    const until = mostActiveUntil(o, o.lastHeight)
    const t = (x: bigint): string => enc(renderNs(x))
    const half = from + HOUR_NS / 2n
    const bad = [
      '',
      'entity_type=GLOBAL',
      'entity_type=ACCREDITATION',
      'entity_type=ecosystem',
      'entity_type=1',
      'entity_type=TRUST_DEPOSIT',
      `entity_type=CORPORATION&timestamp_from=${t(half)}`,
      `entity_type=CORPORATION&timestamp_until=${t(half + HOUR_NS)}`,
      `entity_type=CORPORATION&timestamp_from=${enc(renderNs(from + 1_000_000_000n))}`,
      `entity_type=CORPORATION&timestamp_from=${enc(renderNs(from).replace('Z', '.5Z'))}`,
      `entity_type=CORPORATION&timestamp_from=${t(until)}&timestamp_until=${t(from)}`,
      `entity_type=CORPORATION&timestamp_from=${t(from)}&timestamp_until=${t(from)}`,
      `entity_type=CORPORATION&timestamp_from=${enc('2026-12-16T10:00:00+01:00')}`,
      `entity_type=CORPORATION&timestamp_from=${enc('2026-12-16')}`,
      'entity_type=CORPORATION&limit=0',
      'entity_type=CORPORATION&limit=101',
      'entity_type=CORPORATION&limit=-1',
      'entity_type=CORPORATION&limit=x',
      'entity_type=CORPORATION&limit=1.5',
      'entity_type=CORPORATION&sort=-id',
      'entity_type=CORPORATION&min_id=1',
      'entity_type=CORPORATION&max_id=1',
      'entity_type=CORPORATION&cursor=abc',
      'entity_type=CORPORATION&foo=1',
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/most-active?${q}`), 400)
  })
}
