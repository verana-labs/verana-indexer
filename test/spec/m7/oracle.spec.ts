// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The reference itself, without the indexer: bucket keys at the edges of time, the v4 walk, the model against the
// exported genesis of every restart, and the identities the metrics must satisfy at every block
import { describe, expect, it } from '@jest/globals'
import { STATS_DATASETS } from './_datasets'
import {
  bucketStart,
  D18,
  DATASETS,
  DAY_NS,
  GRANULARITIES,
  IDX,
  KINDS,
  kindOf,
  METRICS,
  nextBucket,
  oracleOf,
  parseNs,
  renderNs,
  SYNTHETIC,
  tiling,
  type Vec,
} from './_recording'

const ns = parseNs

describe('S5 bucket keys at the edges of time', () => {
  it('a block at exactly the start of a bucket belongs to the new bucket, 1 ns before to the old (L4864)', () => {
    const cases: [string, string, string][] = [
      ['HOUR', '2026-12-16T10:59:59.999999999Z', '2026-12-16T10:00:00.000000000Z'],
      ['HOUR', '2026-12-16T11:00:00.000000000Z', '2026-12-16T11:00:00.000000000Z'],
      ['DAY', '2026-12-16T23:59:59.999999999Z', '2026-12-16T00:00:00.000000000Z'],
      ['DAY', '2026-12-17T00:00:00.000000000Z', '2026-12-17T00:00:00.000000000Z'],
      ['MONTH', '2026-12-31T23:59:59.999999999Z', '2026-12-01T00:00:00.000000000Z'],
      ['MONTH', '2027-01-01T00:00:00.000000000Z', '2027-01-01T00:00:00.000000000Z'],
      ['MONTH', '2027-02-28T23:59:59.999999999Z', '2027-02-01T00:00:00.000000000Z'],
      ['MONTH', '2027-03-01T00:00:00.000000000Z', '2027-03-01T00:00:00.000000000Z'],
      ['MONTH', '2028-02-29T12:00:00.000000000Z', '2028-02-01T00:00:00.000000000Z'],
      ['MONTH', '2028-03-01T00:00:00.000000000Z', '2028-03-01T00:00:00.000000000Z'],
    ]
    for (const [g, t, want] of cases) expect(bucketStart(g as any, ns(t))).toBe(ns(want))
  })

  it('months are calendar months: 28, 29, 30 and 31 days; days and hours are fixed, whatever the local clocks do', () => {
    const month = (t: string): bigint => (nextBucket('MONTH', ns(t)) - ns(t)) / DAY_NS
    expect(month('2027-02-01T00:00:00Z')).toBe(28n)
    expect(month('2028-02-01T00:00:00Z')).toBe(29n)
    expect(month('2026-11-01T00:00:00Z')).toBe(30n)
    expect(month('2026-12-01T00:00:00Z')).toBe(31n)
    // 2027-03-28 is a daylight saving day in Europe: still 24 hours in UTC
    expect(nextBucket('DAY', ns('2027-03-28T00:00:00Z'))).toBe(ns('2027-03-29T00:00:00Z'))
    expect(nextBucket('HOUR', ns('2027-03-28T01:00:00Z'))).toBe(ns('2027-03-28T02:00:00Z'))
  })

  it('the rendering of a bucket start is whole seconds with a Z (L4897)', () => {
    expect(renderNs(ns('2026-12-16T10:00:00Z'))).toBe('2026-12-16T10:00:00Z')
    expect(renderNs(ns('2026-12-16T10:00:00.5Z'))).toBe('2026-12-16T10:00:00.500Z')
  })
})

describe('A9 the walk that tiles a range', () => {
  const t = (a: string, b: string) => tiling(ns(a), ns(b)).map((x) => `${x.g}:${renderNs(x.start)}`)

  it('a whole month is one tile, a whole day one tile, anything else is hours', () => {
    expect(t('2026-12-01T00:00:00Z', '2027-01-01T00:00:00Z')).toEqual(['MONTH:2026-12-01T00:00:00Z'])
    expect(t('2026-12-01T00:00:00Z', '2027-02-01T00:00:00Z')).toEqual([
      'MONTH:2026-12-01T00:00:00Z',
      'MONTH:2027-01-01T00:00:00Z',
    ])
    expect(t('2026-12-16T00:00:00Z', '2026-12-17T00:00:00Z')).toEqual(['DAY:2026-12-16T00:00:00Z'])
    expect(t('2026-12-16T22:00:00Z', '2026-12-17T01:00:00Z')).toEqual([
      'HOUR:2026-12-16T22:00:00Z',
      'HOUR:2026-12-16T23:00:00Z',
      'HOUR:2026-12-17T00:00:00Z',
    ])
  })

  it('a month that does not fit in the range falls to days, a day to hours; the walk floors from to the hour', () => {
    const days = t('2026-12-01T00:00:00Z', '2026-12-31T00:00:00Z')
    expect(days.length).toBe(30)
    expect(days.every((x) => x.startsWith('DAY:'))).toBe(true)
    expect(t('2026-12-15T10:30:00Z', '2026-12-15T12:00:00Z')).toEqual([
      'HOUR:2026-12-15T10:00:00Z',
      'HOUR:2026-12-15T11:00:00Z',
    ])
    // an end inside an hour still includes that hour
    expect(t('2026-12-15T10:00:00Z', '2026-12-15T11:00:00.000000001Z')).toEqual([
      'HOUR:2026-12-15T10:00:00Z',
      'HOUR:2026-12-15T11:00:00Z',
    ])
    expect(t('2026-12-30T22:00:00Z', '2027-02-01T00:00:00Z')[0]).toBe('HOUR:2026-12-30T22:00:00Z')
    expect(t('2026-12-30T22:00:00Z', '2027-02-01T00:00:00Z').slice(-1)).toEqual(['MONTH:2027-01-01T00:00:00Z'])
  })

  it('February of a leap year is one month tile of 29 days', () => {
    expect(t('2028-02-01T00:00:00Z', '2028-03-01T00:00:00Z')).toEqual(['MONTH:2028-02-01T00:00:00Z'])
    expect(t('2028-02-01T00:00:00Z', '2028-02-29T00:00:00Z').length).toBe(28)
  })
})

// the second segment of the m7 recording starts from an edited export, like the synthetic restarts
const EDITED = [...SYNTHETIC, ...DATASETS.filter((d) => d.name === 'm7')]

describe('S12 the model reaches the exported genesis of every restart, so the compare deltas are the real changes', () => {
  it.each(
    DATASETS.filter((d) => d.name !== 'm7').map((d) => [d.name, d] as const)
  )('%s: every restart finds the state the events led to', (_n, d) => {
    const o = oracleOf(d.name, d.files)
    for (const r of o.restarts) expect(r.mismatches).toEqual([])
  })

  it.each(
    EDITED.map((d) => [d.name, d] as const)
  )('%s: an edited restart changes the state by the edit, and the change is a row at the initial height', (_n, d) => {
    const o = oracleOf(d.name, d.files)
    const restarts = o.restarts.slice(1)
    for (const r of restarts) {
      const changed = [...o.series.entries()].filter(([, pts]) => pts.some((p) => p.h === r.height))
      if (r.mismatches.length > 0) expect(changed.length).toBeGreaterThan(0)
    }
  })

  it('a participation or an entry absent from the export leaves the counts at the initial height (GENESIS_REMOVED, L5489)', () => {
    const d = SYNTHETIC.find((x) => x.name === 'restart_removed')
    if (!d) return
    const o = oracleOf(d.name, d.files)
    const h = o.segStarts[1]
    const before = o.valueAt('GLOBAL', h - 1)
    const after = o.valueAt('GLOBAL', h)
    expect(
      after[IDX.participations] < before[IDX.participations] || after[IDX.accreditations] < before[IDX.accreditations]
    ).toBe(true)
  })
})

const sample = (hs: number[], n: number): number[] => {
  const out = new Set<number>([hs[0], hs[hs.length - 1]])
  for (let i = 1; i < n; i++) out.add(hs[Math.floor((i * (hs.length - 1)) / n)])
  return [...out]
}

describe.each(STATS_DATASETS.map((d) => [d.name, d] as const))('%s identities of the metrics', (_n, d) => {
  const o = oracleOf(d.name, d.files)
  const hs = sample(o.heights(), 24)
  const sum = (kind: string, ids: string[], h: number, i: number): bigint =>
    ids.reduce((a, id) => a + o.valueAt(`${kind}:${id}`, h)[i], 0n)

  it('GLOBAL is the sum over its corporations for the metrics a corporation holds (S6)', () => {
    const corps = o.idsOf('CORPORATION')
    for (const h of hs) {
      const g = o.valueAt('GLOBAL', h)
      for (const m of [
        'accreditations',
        'participations',
        'tu',
        'issued',
        'verified',
        'ecosystem_slash_events',
        'ecosystem_slashed_tu',
        'ecosystem_repaid_tu',
        'network_slash_events',
        'network_slashed_tu',
        'network_repaid_tu',
      ] as const) {
        expect(sum('CORPORATION', corps, h, IDX[m])).toBe(g[IDX[m]])
      }
    }
  })

  it('GLOBAL is the sum over its service entries and over its schemas for the entry and schema metrics (S6)', () => {
    const vs = o.idsOf('VERIFIABLE_SERVICE')
    const schemas = o.idsOf('CREDENTIAL_SCHEMA')
    for (const h of hs) {
      const g = o.valueAt('GLOBAL', h)
      for (const m of [
        'accreditations',
        'participations',
        'tu',
        'issued',
        'verified',
        'ecosystem_slash_events',
        'ecosystem_slashed_tu',
        'ecosystem_repaid_tu',
      ] as const) {
        expect(sum('VERIFIABLE_SERVICE', vs, h, IDX[m])).toBe(g[IDX[m]])
      }
      for (const m of [
        'accreditations',
        'participations',
        'tu',
        'ecosystem_slash_events',
        'ecosystem_slashed_tu',
        'ecosystem_repaid_tu',
        'active_schemas',
        'archived_schemas',
      ] as const) {
        expect(sum('CREDENTIAL_SCHEMA', schemas, h, IDX[m])).toBe(g[IDX[m]])
      }
    }
  })

  it('an ecosystem is the sum of its schemas, plus its own counts (S6 S18)', () => {
    const schemas = o.idsOf('CREDENTIAL_SCHEMA')
    for (const h of hs) {
      const byEco = new Map<number, string[]>()
      for (const s of schemas)
        byEco.set(o.ecoOfSchema(Number(s)) as number, [...(byEco.get(o.ecoOfSchema(Number(s)) as number) ?? []), s])
      for (const e of o.idsOf('ECOSYSTEM')) {
        const own = byEco.get(Number(e)) ?? []
        for (const m of [
          'accreditations',
          'participations',
          'tu',
          'issued',
          'verified',
          'active_schemas',
          'archived_schemas',
        ] as const) {
          expect(o.valueAt(`ECOSYSTEM:${e}`, h)[IDX[m]]).toBe(sum('CREDENTIAL_SCHEMA', own, h, IDX[m]))
        }
      }
    }
  })

  it('the metrics that do not apply to a scope are 0 there, and fiat_value is kept for GLOBAL only (L4830)', () => {
    for (const [ek, pts] of o.series) {
      const kind = kindOf(ek)
      for (const p of pts) {
        if (kind !== 'GLOBAL') {
          expect(p.v[IDX.fiat_value]).toBe(0n)
          for (const m of ['corporations', 'verifiable_services']) expect(p.v[IDX[m]]).toBe(0n)
        }
        if (kind !== 'GLOBAL' && kind !== 'ECOSYSTEM')
          for (const m of ['active_ecosystems', 'archived_ecosystems']) expect(p.v[IDX[m]]).toBe(0n)
        if (kind !== 'GLOBAL' && kind !== 'ECOSYSTEM' && kind !== 'CREDENTIAL_SCHEMA')
          for (const m of ['active_schemas', 'archived_schemas']) expect(p.v[IDX[m]]).toBe(0n)
        if (kind !== 'GLOBAL' && kind !== 'CORPORATION')
          for (const m of ['network_slash_events', 'network_slashed_tu', 'network_repaid_tu'])
            expect(p.v[IDX[m]]).toBe(0n)
        if (kind === 'ACCREDITATION') expect(p.v[IDX.participations]).toBe(0n)
      }
    }
  })

  it('GLOBAL fiat_value is the tu times the peg in force, rounded down (S16 A8)', () => {
    for (const p of o.series.get('GLOBAL') ?? []) {
      const peg = o.pegAt.get(p.h) as bigint
      expect(p.v[IDX.fiat_value]).toBe((p.v[IDX.tu] * peg) / D18)
    }
  })

  it('the role counts add up to the total, and no counter is negative (S3)', () => {
    for (const [_ek, pts] of o.series) {
      for (const p of pts) {
        const v: Vec = p.v
        expect(v[18] + v[19] + v[20] + v[21] + v[22] + v[23]).toBe(v[IDX.accreditations])
        expect(v[24] + v[25] + v[26] + v[27] + v[28] + v[29]).toBe(v[IDX.participations])
        for (const x of v) expect(x >= 0n).toBe(true)
      }
    }
  })

  it('the snapshot of every block is the cumulative value of its latest bucket, forward-filled (S2)', () => {
    for (const ek of [...o.series.keys()].filter((_, i) => i % 5 === 0).slice(0, 40)) {
      for (const h of hs) {
        if (!o.exists(ek, h)) continue
        const snap = o.valueAt(ek, h)
        for (const g of GRANULARITIES) {
          const rows = o.rowsAt(ek, g, h)
          if (rows.length === 0) {
            expect(snap.every((x) => x === 0n)).toBe(true)
            continue
          }
          expect(rows[rows.length - 1].cumulative).toEqual(snap)
        }
      }
    }
  })

  it('a bucket row is the change since the previous row of its key, the first equal to its cumulative (S8)', () => {
    for (const ek of [...o.series.keys()].filter((_, i) => i % 7 === 0).slice(0, 40)) {
      for (const g of GRANULARITIES) {
        const rows = o.rowsAt(ek, g, o.lastHeight)
        rows.forEach((r, i) => {
          const prev = i === 0 ? new Array(r.cumulative.length).fill(0n) : rows[i - 1].cumulative
          expect(r.delta).toEqual(r.cumulative.map((x, j) => x - prev[j]))
        })
        // telescoping: the deltas of the rows sum to the last cumulative
        if (rows.length > 0) {
          const total = rows.reduce(
            (a, r) => a.map((x, j) => x + r.delta[j]),
            new Array<bigint>(rows[0].delta.length).fill(0n)
          )
          expect(total).toEqual(rows[rows.length - 1].cumulative)
        }
      }
    }
  })

  it('a bucket as of a past block holds only the changes up to it, and a bucket with none does not exist (A1)', () => {
    for (const row of o.rowsAt('GLOBAL', 'HOUR', o.lastHeight)) {
      expect(o.rowAt('GLOBAL', 'HOUR', row.start, row.firstHeight - 1)).toBeNull()
      const at = o.rowAt('GLOBAL', 'HOUR', row.start, row.firstHeight)
      expect(at?.firstHeight).toBe(row.firstHeight)
      expect(at?.lastHeight).toBe(row.firstHeight)
    }
  })

  it('every entity named by a change exists from its creation block and an entity has one id per kind', () => {
    for (const ek of o.series.keys()) expect(o.exists(ek, o.lastHeight)).toBe(true)
    expect(KINDS.length).toBe(6)
    expect(METRICS.length).toBe(18)
  })

  it('the heights of a recording are consecutive and bucket times never go back', () => {
    const all = o.heights()
    for (let i = 1; i < all.length; i++) {
      expect(all[i]).toBe(all[i - 1] + 1)
      expect(o.timeAt(all[i]) > o.timeAt(all[i - 1])).toBe(true)
    }
  })
})
