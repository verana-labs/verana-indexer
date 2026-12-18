// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// STATS-QRY-1 Get Stats, as a suite that a spec file registers over one dataset
import { expect, it } from '@jest/globals'
import {
  at,
  ENTITY_KINDS,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  interestingHeights,
  keysOf,
  RE,
  shape,
  spread,
  statsQuery,
  withoutId,
} from './_fixture'
import type { BucketRow } from './_recording'
import { DECIMAL_METRICS, GRANULARITIES, type Granularity, METRICS, renderNs, statsEntry } from './_recording'

export interface Sample {
  ek: string
  g: Granularity
  row: BucketRow
}

// Rows of a spread of entities of every kind at height H: up to `perKey` rows of each granularity
export function sampleRows(fx: Fx, height: number, perKind = 4, perKey = 3): Sample[] {
  const out: Sample[] = []
  for (const kind of ENTITY_KINDS) {
    for (const ek of keysOf(fx.o, kind, perKind)) {
      for (const g of GRANULARITIES) {
        for (const row of spread(fx.o.rowsAt(ek, g, height), perKey)) out.push({ ek, g, row })
      }
    }
  }
  return out
}

export const FIELDS = METRICS.flatMap((m) => [`cumulative_${m}`, `delta_${m}`])

// Counters are JSON numbers, trust unit sums and fiat_value decimal strings, deltas signed
export function expectEncodings(stats: any): void {
  for (const m of METRICS) {
    for (const p of ['cumulative_', 'delta_']) {
      const v = stats[`${p}${m}`]
      if (DECIMAL_METRICS.has(m)) {
        expect(typeof v).toBe('string')
        expect(v).toMatch(p === 'cumulative_' ? RE.dec18 : RE.sdec18)
      } else {
        expect(typeof v).toBe('number')
        expect(Number.isInteger(v)).toBe(true)
        if (p === 'cumulative_') expect(v).toBeGreaterThanOrEqual(0)
      }
    }
  }
  expect(stats.timestamp).toMatch(RE.wholeSecond)
  expect(stats.id).toMatch(RE.id)
  if (stats.entity_type === 'GLOBAL') expect(stats.entity_id).toBeNull()
  else expect(stats.entity_id).toMatch(RE.id)
}

export function getSuite(fx: () => Fx): void {
  it('every row of a sample at the last block equals the reference (S8 S9, A1 A4 A22)', async () => {
    const { o } = fx()
    const rows = sampleRows(fx(), o.lastHeight)
    expect(rows.length).toBeGreaterThan(0)
    for (const s of rows) {
      const res = await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`)
      const body = expectOk(res)
      expect(Object.keys(body).sort()).toEqual(['block_height', 'stats'])
      expect(body.block_height).toBe(String(o.lastHeight))
      expect(withoutId(body.stats)).toEqual(statsEntry(s.ek, s.g, s.row))
    }
  })

  it('a row has the registry fields, the encodings of S10 and the zero cells of the table (A4)', async () => {
    const { o } = fx()
    const rows = sampleRows(fx(), o.lastHeight, 3, 1)
    for (const s of rows) {
      const body = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`))
      shape('StatsEntry', body.stats)
      expect(Object.keys(body.stats).length).toBe(5 + 2 * METRICS.length)
      expectEncodings(body.stats)
    }
    // the cells that do not apply to the scope are the zero of their type, deltas too
    const global = expectOk(
      await getAt(
        fx(),
        `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0].start)}`
      )
    )
    expect(global.stats.entity_type).toBe('GLOBAL')
    for (const s of rows.filter((r) => r.ek !== 'GLOBAL')) {
      const stats = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`)).stats
      expect(stats.cumulative_fiat_value).toBe('0.000000000000000000')
      expect(stats.delta_fiat_value).toBe('0.000000000000000000')
      if (s.ek.startsWith('CORPORATION')) continue
      expect(stats.cumulative_network_slashed_tu).toBe('0.000000000000000000')
      expect(stats.cumulative_network_repaid_tu).toBe('0.000000000000000000')
      expect(stats.cumulative_network_slash_events).toBe(0)
    }
  })

  it('the lookup by id returns the row of its natural key, and the id is the same at every block (S22)', async () => {
    const { o } = fx()
    const rows = sampleRows(fx(), o.lastHeight, 2, 2)
    for (const s of rows) {
      const byKey = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`)).stats
      const byId = expectOk(await getAt(fx(), `/v5/stats/get?id=${byKey.id}`))
      expect(byId.stats).toEqual(byKey)
      // the row exists from its first change: its id does not move at the blocks after it
      for (const h of spread([s.row.firstHeight, s.row.lastHeight, o.lastHeight], 3)) {
        const early = await getAt(fx(), `/v5/stats/get?id=${byKey.id}`, h)
        expect(early.status).toBe(200)
        expect(early.json.stats.id).toBe(byKey.id)
        expect(early.json.block_height).toBe(String(h))
      }
    }
  })

  it('row ids are unique and follow the order of creation: block, granularity, entity type, entity id (A12)', async () => {
    const { o } = fx()
    const rows = sampleRows(fx(), o.lastHeight, 6, 4)
    const keyed = rows.map((s) => ({ s, order: o.rowOrder(s.ek, s.g, s.row) }))
    keyed.sort((a, b) => {
      for (let i = 0; i < 4; i++) if (a.order[i] !== b.order[i]) return a.order[i] - b.order[i]
      return 0
    })
    const ids: bigint[] = []
    for (const { s } of keyed) {
      const body = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`))
      ids.push(BigInt(body.stats.id))
    }
    expect(new Set(ids.map(String)).size).toBe(ids.length)
    for (let i = 1; i < ids.length; i++) expect(ids[i] > ids[i - 1]).toBe(true)
  })

  it('a bucket holds only the changes up to the response block; a bucket with none does not exist (A1 S22)', async () => {
    const { o } = fx()
    const probes: Sample[] = []
    for (const kind of ENTITY_KINDS) {
      for (const ek of keysOf(o, kind, 3)) {
        for (const g of GRANULARITIES) {
          for (const row of o.rowsAt(ek, g, o.lastHeight)) {
            if (row.lastHeight > row.firstHeight) probes.push({ ek, g, row })
          }
        }
      }
    }
    expect(probes.length).toBeGreaterThan(0)
    for (const s of spread(probes, 24)) {
      const inside = Math.floor((s.row.firstHeight + s.row.lastHeight) / 2)
      for (const h of spread([s.row.firstHeight, inside, s.row.lastHeight - 1, s.row.lastHeight], 4)) {
        const want = o.rowAt(s.ek, s.g, s.row.start, h)
        const res = await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`, h)
        expect(want).not.toBeNull()
        const body = expectOk(res)
        expect(body.block_height).toBe(String(h))
        expect(withoutId(body.stats)).toEqual(statsEntry(s.ek, s.g, want as BucketRow))
      }
      // one block before the first change the row does not exist yet
      const before = s.row.firstHeight - 1
      if (before >= o.initialHeight) {
        expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery(s.ek, s.g, s.row.start)}`, before), 404)
      }
    }
  })

  it('rows at the heights of the changes and of the segment starts equal the reference (S12 A5)', async () => {
    const { o } = fx()
    for (const h of interestingHeights(o, 12)) {
      for (const g of GRANULARITIES) {
        const rows = o.rowsAt('GLOBAL', g, h)
        if (rows.length === 0) continue
        const row = rows[rows.length - 1]
        const body = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', g, row.start)}`, h))
        expect(withoutId(body.stats)).toEqual(statsEntry('GLOBAL', g, row))
      }
    }
  })

  it('a key without a row is 404: an empty bucket, a bucket after the block, an unaligned time, an unknown entity', async () => {
    const { o } = fx()
    const rows = o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)
    const first = rows[0]
    const last = rows[rows.length - 1]
    const hour = 3600n * 1_000_000_000n
    expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', first.start - hour)}`), 404)
    expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', last.start + hour)}`), 404)
    // a day-aligned time for a month, a half hour for an hour: no row can exist
    expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', first.start + hour / 2n)}`), 404)
    const day = o.rowsAt('GLOBAL', 'DAY', o.lastHeight)[0]
    expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'DAY', day.start + hour)}`), 404)
    const month = o.rowsAt('GLOBAL', 'MONTH', o.lastHeight)[0]
    expectProblem(
      await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'MONTH', month.start + 86400n * 1_000_000_000n)}`),
      404
    )
    expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('ECOSYSTEM:999999', 'HOUR', first.start)}`), 404)
    expectProblem(await getAt(fx(), '/v5/stats/get?id=999999999999'), 404)
    // the same instant written with a zero fraction is the same key (Datetime rule)
    const frac = `granularity=HOUR&timestamp=${renderNs(first.start).replace('Z', '.000Z')}&entity_type=GLOBAL`
    expect(withoutId(expectOk(await getAt(fx(), `/v5/stats/get?${frac}`)).stats)).toEqual(
      statsEntry('GLOBAL', 'HOUR', first)
    )
  })

  it('a row of an entity before its creation is 404 and the entity row after it is served (A19)', async () => {
    const { o } = fx()
    for (const kind of ENTITY_KINDS.slice(1)) {
      for (const ek of keysOf(o, kind, 4)) {
        const created = o.created.get(ek) as number
        for (const g of GRANULARITIES) {
          const rows = o.rowsAt(ek, g, o.lastHeight)
          if (rows.length === 0) continue
          const h = rows[0].firstHeight - 1
          if (h >= o.initialHeight && h < created) {
            expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery(ek, g, rows[0].start)}`, h), 404)
          }
        }
      }
    }
  })

  it('400 when neither the id nor the full natural key is given (L4880)', async () => {
    const { o } = fx()
    const start = renderNs(o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0].start)
    const bad = [
      '',
      'granularity=HOUR',
      `granularity=HOUR&timestamp=${enc(start)}`,
      `timestamp=${enc(start)}&entity_type=GLOBAL`,
      `granularity=HOUR&entity_type=GLOBAL`,
      `entity_type=GLOBAL`,
      `granularity=HOUR&timestamp=${enc(start)}&entity_type=ECOSYSTEM`,
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/get?${q}`), 400)
  })

  it('400 when entity_id contradicts entity_type, or id is combined with a key (A11)', async () => {
    const { o } = fx()
    const start = renderNs(o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0].start)
    const base = `granularity=HOUR&timestamp=${enc(start)}`
    expectProblem(await getAt(fx(), `/v5/stats/get?${base}&entity_type=GLOBAL&entity_id=1`), 400)
    expectProblem(await getAt(fx(), `/v5/stats/get?${base}&entity_type=ECOSYSTEM`), 400)
    expectProblem(await getAt(fx(), `/v5/stats/get?${base}&entity_type=CORPORATION&entity_id=`), 400)
    expectProblem(await getAt(fx(), `/v5/stats/get?id=1&${base}&entity_type=GLOBAL`), 400)
    expectProblem(await getAt(fx(), `/v5/stats/get?id=1&granularity=HOUR`), 400)
    expectProblem(await getAt(fx(), `/v5/stats/get?id=1&entity_type=GLOBAL`), 400)
  })

  it('400 for a malformed enum, id, datetime or an unknown parameter (L819, L116, L77, L51)', async () => {
    const { o } = fx()
    const start = renderNs(o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0].start)
    const key = (over: Record<string, string>): string => {
      const p: Record<string, string> = { granularity: 'HOUR', timestamp: start, entity_type: 'GLOBAL', ...over }
      return Object.entries(p)
        .map(([k, v]) => `${k}=${enc(v)}`)
        .join('&')
    }
    const queries = [
      key({ granularity: 'hour' }),
      key({ granularity: '1' }),
      key({ granularity: 'WEEK' }),
      key({ entity_type: 'global' }),
      key({ entity_type: '0' }),
      key({ entity_type: 'TRUST_DEPOSIT' }),
      key({ timestamp: start.replace('Z', '+00:00') }),
      key({ timestamp: '2026-12-16T15:00:00+01:00' }),
      key({ timestamp: '2026-12-16T15:00:00' }),
      key({ timestamp: '2026-12-16' }),
      key({ timestamp: 'yesterday' }),
      key({ entity_type: 'ECOSYSTEM', entity_id: 'x' }),
      key({ entity_type: 'ECOSYSTEM', entity_id: '01' }),
      key({ entity_type: 'ECOSYSTEM', entity_id: '-1' }),
      key({ entity_type: 'ECOSYSTEM', entity_id: '1.5' }),
      key({ entity_type: 'ECOSYSTEM', entity_id: '18446744073709551616' }),
      `id=abc`,
      `id=01`,
      `id=-1`,
      `id=+1`,
      `id=1.5`,
      `id=18446744073709551616`,
      `${key({})}&foo=1`,
      `id=1&foo=1`,
      'limit=10&id=1',
    ]
    for (const q of queries) expectProblem(await getAt(fx(), `/v5/stats/get?${q}`), 400)
  })

  it('At-Block-Height: the response block is named, a height outside the indexed range is 400 (L298-312)', async () => {
    const { o } = fx()
    const row = o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)[0]
    const path = `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', row.start)}`
    for (const h of [o.initialHeight, o.lastHeight]) {
      const res = await get(fx().api, path, at(h))
      if (h >= row.firstHeight) expect(expectOk(res).block_height).toBe(String(h))
      else expectProblem(res, 404)
    }
    for (const v of ['0', String(o.lastHeight + 1), 'x', '01', '+5', '-1', '1.5', '']) {
      expectProblem(await get(fx().api, path, at(v)), 400)
    }
  })

  it('every kind has a row after its first change (S6)', async () => {
    const { o } = fx()
    for (const kind of ENTITY_KINDS) {
      const ek = keysOf(o, kind, 1)[0]
      const row = o.rowsAt(ek, 'HOUR', o.lastHeight)[0]
      if (!row) continue
      const body = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(ek, 'HOUR', row.start)}`))
      expect(body.stats.entity_type).toBe(kind)
    }
  })
}

const enc = encodeURIComponent
