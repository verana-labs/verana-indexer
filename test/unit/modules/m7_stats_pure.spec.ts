import { describe, expect, test } from '@jest/globals'
import type { MetricWriter } from '../../../src/core/types'
import { bucketStartNs, nextBucketNs, runsOf, tileRange } from '../../../src/modules/stats/buckets'
import { fiatOf } from '../../../src/modules/stats/fiat'
import { addCorporationCounted, repriceFiat } from '../../../src/modules/stats/m7_metrics'
import {
  cumulativeColumn,
  deltaColumn,
  KEY_METRICS,
  SCOPE_KINDS,
  STAT_METRIC_NAMES,
  STAT_METRICS,
} from '../../../src/modules/stats/metrics'
import { lit, rowsAtHeightSql, runsCondition } from '../../../src/modules/stats/rows_sql'
import { allowedKeys } from '../../helper/stats_keys'

const ns = (iso: string, extra = 0): bigint => BigInt(Date.parse(iso)) * BigInt(1_000_000) + BigInt(extra)

describe('buckets', () => {
  test('a block on an instant is in the bucket that starts there, one nanosecond before in the old one', () => {
    const edge = ns('2027-01-01T00:00:00Z')
    expect(bucketStartNs(edge, 'HOUR')).toBe(edge)
    expect(bucketStartNs(edge, 'DAY')).toBe(edge)
    expect(bucketStartNs(edge, 'MONTH')).toBe(edge)
    const before = edge - BigInt(1)
    expect(bucketStartNs(before, 'HOUR')).toBe(ns('2026-12-31T23:00:00Z'))
    expect(bucketStartNs(before, 'DAY')).toBe(ns('2026-12-31T00:00:00Z'))
    expect(bucketStartNs(before, 'MONTH')).toBe(ns('2026-12-01T00:00:00Z'))
  })

  test('months have their calendar length', () => {
    expect(nextBucketNs(ns('2028-02-01T00:00:00Z'), 'MONTH')).toBe(ns('2028-03-01T00:00:00Z'))
    expect(nextBucketNs(ns('2027-02-01T00:00:00Z'), 'MONTH')).toBe(ns('2027-03-01T00:00:00Z'))
    expect(nextBucketNs(ns('2026-12-01T00:00:00Z'), 'MONTH')).toBe(ns('2027-01-01T00:00:00Z'))
    expect(bucketStartNs(ns('2028-02-29T23:59:59.999999999Z'), 'MONTH')).toBe(ns('2028-02-01T00:00:00Z'))
  })

  test('sub-second digits are kept below the bucket', () => {
    const t = ns('2026-12-15T10:30:15.123456789Z', 789) - BigInt(789)
    expect(bucketStartNs(t, 'HOUR')).toBe(ns('2026-12-15T10:00:00Z'))
  })
})

// The v4 greedy walk, on Dates
function v4(from: Date, until: Date): { g: string; at: number }[] {
  const out: { g: string; at: number }[] = []
  let cur = new Date(Date.UTC(from.getUTCFullYear(), from.getUTCMonth(), from.getUTCDate(), from.getUTCHours()))
  while (cur < until) {
    const monthStart = cur.getUTCDate() === 1 && cur.getUTCHours() === 0
    const dayStart = cur.getUTCHours() === 0
    const nextMonth = new Date(Date.UTC(cur.getUTCFullYear(), cur.getUTCMonth() + 1, 1))
    const nextDay = new Date(Date.UTC(cur.getUTCFullYear(), cur.getUTCMonth(), cur.getUTCDate() + 1))
    if (monthStart && nextMonth <= until) {
      out.push({ g: 'MONTH', at: cur.getTime() })
      cur = nextMonth
    } else if (dayStart && nextDay <= until) {
      out.push({ g: 'DAY', at: cur.getTime() })
      cur = nextDay
    } else {
      out.push({ g: 'HOUR', at: cur.getTime() })
      cur = new Date(cur.getTime() + 3_600_000)
    }
  }
  return out
}

describe('tiling', () => {
  const walk = (from: string, until: string) =>
    tileRange(ns(from), ns(until)).map((t) => ({ g: t.granularity, at: Number(t.startNs / BigInt(1_000_000)) }))

  test('a whole month is one tile, a whole day is one tile, an hour is one tile', () => {
    expect(tileRange(ns('2026-12-01T00:00:00Z'), ns('2027-01-01T00:00:00Z')).map((t) => t.granularity)).toEqual([
      'MONTH',
    ])
    expect(tileRange(ns('2026-12-15T00:00:00Z'), ns('2026-12-16T00:00:00Z')).map((t) => t.granularity)).toEqual(['DAY'])
    expect(tileRange(ns('2026-12-15T10:00:00Z'), ns('2026-12-15T11:00:00Z')).map((t) => t.granularity)).toEqual([
      'HOUR',
    ])
  })

  test('the range of the spec: hours, days, months, days, hours', () => {
    const tiles = tileRange(ns('2026-11-29T22:00:00Z'), ns('2027-02-01T02:00:00Z'))
    const runs = runsOf(tiles)
    expect(runs.map((r) => [r.granularity, new Date(Number(r.fromNs / BigInt(1_000_000))).toISOString()])).toEqual([
      ['HOUR', '2026-11-29T22:00:00.000Z'],
      ['DAY', '2026-11-30T00:00:00.000Z'],
      ['MONTH', '2026-12-01T00:00:00.000Z'],
      ['HOUR', '2027-02-01T00:00:00.000Z'],
    ])
    expect(runs.at(-1)?.untilNs).toBe(ns('2027-02-01T02:00:00Z'))
  })

  test('a lower bound off the hour starts at its hour, and an upper bound inside an hour includes that hour', () => {
    const tiles = tileRange(ns('2026-12-15T10:30:00Z'), ns('2026-12-15T12:10:00Z'))
    expect(tiles.map((t) => t.startNs)).toEqual([
      ns('2026-12-15T10:00:00Z'),
      ns('2026-12-15T11:00:00Z'),
      ns('2026-12-15T12:00:00Z'),
    ])
  })

  test('an empty or reversed range has no tile', () => {
    expect(tileRange(ns('2026-12-15T10:00:00Z'), ns('2026-12-15T10:00:00Z'))).toEqual([])
    expect(tileRange(ns('2026-12-15T11:00:00Z'), ns('2026-12-15T10:00:00Z'))).toEqual([])
  })

  test('the walk equals the v4 walk on random ranges', () => {
    let seed = 7
    const next = () => {
      seed = (seed * 1664525 + 1013904223) % 4294967296
      return seed / 4294967296
    }
    for (let i = 0; i < 300; i++) {
      const from = Date.UTC(2026, 10, 25) + Math.floor(next() * 90 * 24) * 3_600_000 + Math.floor(next() * 3_600_000)
      const until = from + Math.floor(next() * 80 * 24 * 3_600_000)
      expect(walk(new Date(from).toISOString(), new Date(until).toISOString())).toEqual(
        v4(new Date(from), new Date(until))
      )
    }
  })

  test('the runs are consecutive tiles of one granularity', () => {
    const runs = runsOf(tileRange(ns('2026-12-14T23:00:00Z'), ns('2026-12-17T01:00:00Z')))
    expect(runs.map((r) => r.granularity)).toEqual(['HOUR', 'DAY', 'HOUR'])
    expect(runs[1].fromNs).toBe(ns('2026-12-15T00:00:00Z'))
    expect(runs[1].untilNs).toBe(ns('2026-12-17T00:00:00Z'))
  })
})

describe('the network fiat value', () => {
  const E18 = BigInt(10) ** BigInt(18)
  test('is the product rounded down to 10^-18', () => {
    expect(fiatOf(BigInt(3) * E18, (BigInt(25) * E18) / BigInt(10))).toBe((BigInt(75) * E18) / BigInt(10))
    // 0.000000000000000001 x 0.5 is below the last digit
    expect(fiatOf(BigInt(1), E18 / BigInt(2))).toBe(BigInt(0))
    expect(fiatOf(BigInt(3), E18 / BigInt(2))).toBe(BigInt(1))
  })

  test('keeps the digits of a 36-digit product exactly', () => {
    const tu = BigInt('123456789012345678901234567890123456')
    const peg = BigInt('987654321098765432')
    expect(fiatOf(tu, peg)).toBe(BigInt('121932631137021795212620027521262001'))
  })
})

describe('the metric set', () => {
  test('has the 18 metrics of the spec table, in order', () => {
    expect(STAT_METRIC_NAMES).toHaveLength(18)
    expect(STAT_METRIC_NAMES.slice(0, 4)).toEqual(['accreditations', 'participations', 'tu', 'fiat_value'])
    expect(new Set(STAT_METRIC_NAMES).size).toBe(18)
  })

  test('decimals are marked as the spec has them', () => {
    expect(STAT_METRICS.filter((m) => m.decimal).map((m) => m.name)).toEqual([
      'tu',
      'fiat_value',
      'ecosystem_slashed_tu',
      'ecosystem_repaid_tu',
      'network_slashed_tu',
      'network_repaid_tu',
    ])
  })

  test('column names', () => {
    expect([cumulativeColumn('tu'), deltaColumn('tu')]).toEqual(['c_tu', 'd_tu'])
    expect(KEY_METRICS).toEqual(['tu', 'ecosystem_slash_events', 'ecosystem_slashed_tu', 'ecosystem_repaid_tu'])
  })

  test('the closed world of the spec table names six scopes and the participation key', () => {
    const kinds = new Set([...allowedKeys()].map((k) => k.split('/')[0]))
    expect([...kinds].sort()).toEqual([...SCOPE_KINDS, 'PARTICIPATION_KEY'].sort())
    expect(allowedKeys().has('ACCREDITATION/tu')).toBe(false)
    expect(allowedKeys().has('PARTICIPATION_KEY/tu')).toBe(true)
    expect(allowedKeys().has('ECOSYSTEM/network_slashed_tu')).toBe(false)
    expect(allowedKeys().has('GLOBAL/fiat_value')).toBe(true)
    expect(allowedKeys().has('CORPORATION/fiat_value')).toBe(false)
    expect(allowedKeys().has('ACCREDITATION/participations')).toBe(false)
  })
})

describe('statement text', () => {
  test('only integers are written into it', () => {
    expect(lit(BigInt(12))).toBe('12')
    expect(() => lit('1; DROP TABLE x')).toThrow()
    expect(() => lit(1.5)).toThrow()
  })

  test('unknown metrics and entity types are refused', () => {
    expect(() => rowsAtHeightSql(5, ['nope'], 'true')).toThrow('unknown metric')
    expect(() => runsCondition([{ granularity: 'WEEK' as 'HOUR', fromNs: BigInt(0), untilNs: BigInt(1) }])).toThrow()
    expect(runsCondition([])).toBe('false')
  })
})

describe('the metric writer interface', () => {
  test('a writer of any kind receives the touches and the flags of the helpers', () => {
    const seen: string[] = []
    const writer: MetricWriter = {
      add: (ref) => void seen.push(`add ${ref.kind}/${ref.metric}`),
      touch: (ref) => void seen.push(`touch ${ref.kind}/${ref.id}`),
      flag: (name) => void seen.push(`flag ${name}`),
      flush: async () => undefined,
      read: async () => BigInt(0),
      reset: () => undefined,
    }
    addCorporationCounted({ metrics: writer })
    repriceFiat({ metrics: writer })
    expect(seen).toEqual(['add GLOBAL/corporations', 'touch GLOBAL/0', 'flag stats.fiat'])
  })
})
