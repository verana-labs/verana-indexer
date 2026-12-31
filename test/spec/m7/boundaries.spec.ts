// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Bucket keys at the edges of time: a block exactly on a boundary, the end of a month and of a year, a leap day, and
// a chain that was paused for days or for a whole month. The cases are the first segment of the m2 recording with its
// block times moved (the other timestamps of the recording move with them, but not those inside the transaction bytes).
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { afterAll, describe, expect, it } from '@jest/globals'
import { getSuite } from './_checks_get'
import { expectRange, mostActiveSuite, rangeQuery, rangeSuite } from './_checks_range'
import { snapshotSuite } from './_checks_snapshot'
import { eachDataset, expectOk, expectProblem, getAt, statsQuery, withoutId } from './_fixture'
import {
  bucketStart,
  DATASETS,
  DAY_NS,
  type Dataset,
  dirOf,
  type Granularity,
  HOUR_NS,
  NS,
  oracleOf,
  parseNs,
  rawNs,
  renderNs,
  retime,
  seg,
  snapshot,
  statsEntry,
} from './_recording'

const source = DATASETS.find((d) => d.name === 'm2') ? seg(dirOf('m2'), 1) : ''
const tmp = source ? mkdtempSync(path.join(tmpdir(), 'm7u5-')) : ''

interface Case {
  name: string
  // the instant the boundary block gets, and which block it is (the n-th block that changes the network totals)
  at: string
  nth: number
  // blocks from the one that starts the pause on are moved by this much more
  gap?: { afterBlocks: number; days: number }
}

const CASES: Case[] = [
  { name: 'midnight', at: '2027-03-15T00:00:00.000000000Z', nth: 6 },
  { name: 'month_end', at: '2027-03-01T00:00:00.000000000Z', nth: 6 },
  { name: 'leap_day', at: '2028-03-01T00:00:00.000000000Z', nth: 6 },
  { name: 'year_end', at: '2027-01-01T00:00:00.000000000Z', nth: 6 },
  { name: 'gap_days', at: '2027-03-15T00:00:00.000000000Z', nth: 6, gap: { afterBlocks: 40, days: 3 } },
  { name: 'gap_month', at: '2027-03-15T00:00:00.000000000Z', nth: 6, gap: { afterBlocks: 40, days: 47 } },
]

interface Built {
  ds: Dataset
  c: Case
  k: number
  target: bigint
}

function build(c: Case): Built | null {
  if (!source) return null
  const o = oracleOf('m2', DATASETS.find((d) => d.name === 'm2')?.files ?? [])
  const points = (o.series.get('GLOBAL') ?? [])
    .map((p) => p.h)
    .filter((h) => h > o.initialHeight + 2 && h < o.segStarts[1] - 150)
  const k = points[c.nth]
  const target = parseNs(c.at)
  const delta = target - o.timeAt(k)
  const sec = Number(delta / NS)
  const afterBlocks = c.gap?.afterBlocks ?? Number.MAX_SAFE_INTEGER
  const extra = c.gap ? BigInt(c.gap.days) * DAY_NS : 0n
  const file = retime(source, path.join(tmp, `${c.name}.jsonl.gz`), {
    blockNs: (h, orig) =>
      h === k ? target : h === k - 1 ? target - 1n : orig + delta + (h >= k + afterBlocks ? extra : 0n),
    attrSeconds: (h) => (h === 0 ? sec : sec + (h >= k + afterBlocks ? Number(extra / NS) : 0)),
  })
  return { ds: { name: `m2_${c.name}`, files: [file] }, c, k, target }
}

const built = CASES.map(build).filter((b): b is Built => b !== null)

afterAll(() => {
  if (tmp) rmSync(tmp, { recursive: true, force: true })
})

describe('the retimed recordings place the boundary block where it says', () => {
  it.each(
    built.map((b) => [b.ds.name, b] as const)
  )('%s: the block is on the boundary and the one before is 1 ns earlier', (_n, b) => {
    const o = oracleOf(b.ds.name, b.ds.files)
    expect(o.timeAt(b.k)).toBe(b.target)
    expect(o.timeAt(b.k - 1)).toBe(b.target - 1n)
    expect(o.timeAt(b.k - 2) < b.target - 1n).toBe(true)
    expect(rawNs(o.timeAt(b.k))).toBe(b.c.at)
  })
})

// The three granularities at the boundary block: it belongs to the new bucket (L4811)
describe.each(built.map((b) => [b.ds.name, b] as const))('%s', (_n, b) => {
  eachDataset('bound', [b.ds], (fx) => {
    it('a block at exactly the start of a bucket belongs to the new bucket, the block 1 ns before to the old one (S5)', async () => {
      const o = fx().o
      const gl = 'GLOBAL'
      for (const gran of ['HOUR', 'DAY', 'MONTH'] as Granularity[]) {
        const start = bucketStart(gran, b.target)
        const isStart = start === b.target
        const prevStart = bucketStart(gran, b.target - 1n)
        expect(isStart ? prevStart < start : prevStart === start).toBe(true)
        const row = o.rowAt(gl, gran, start, b.k)
        expect(row).not.toBeNull()
        // the boundary block is the first change of the new bucket only when it starts it
        if (isStart) {
          expect((row as any).firstHeight).toBe(b.k)
          expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery(gl, gran, start)}`, b.k - 1), 404)
        }
        const got = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(gl, gran, start)}`, b.k))
        expect(withoutId(got.stats)).toEqual(statsEntry(gl, gran, row as any))
        expect(got.stats.timestamp).toBe(renderNs(start))
        if (isStart) {
          // the old bucket ends before the boundary block: its row does not change at it
          const oldRow = o.rowAt(gl, gran, prevStart, b.k - 1)
          if (oldRow) {
            const old = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(gl, gran, prevStart)}`, b.k))
            expect(withoutId(old.stats)).toEqual(statsEntry(gl, gran, oldRow))
          }
        }
      }
    })

    it('the snapshot at the boundary block equals the cumulative values of the newest bucket of every granularity (S2)', async () => {
      const o = fx().o
      for (const h of [b.k - 1, b.k, b.k + 1]) {
        const snap = expectOk(await getAt(fx(), '/v5/stats/snapshot', h))
        expect(snap).toEqual(snapshot(o, 'GLOBAL', h))
        for (const gran of ['HOUR', 'DAY', 'MONTH'] as Granularity[]) {
          const rows = o.rowsAt('GLOBAL', gran, h)
          const latest = rows[rows.length - 1]
          const stats = expectOk(
            await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', gran, latest.start)}`, h)
          ).stats
          expect(stats.cumulative_corporations).toBe(snap.corporations)
          expect(stats.cumulative_tu).toBe(snap.tu)
          expect(stats.cumulative_accreditations).toBe(snap.accreditations)
        }
      }
    })

    it('a range across the boundary tiles months, days and hours by the v4 walk (A9)', async () => {
      const o = fx().o
      const month = bucketStart('MONTH', b.target)
      const nextMonthEnd = bucketStart('MONTH', month + 40n * DAY_NS)
      const cases: [bigint, bigint][] = [
        [b.target - 3n * HOUR_NS, b.target + 3n * HOUR_NS],
        [bucketStart('DAY', b.target) - 2n * DAY_NS, bucketStart('DAY', b.target) + 2n * DAY_NS],
        [month - 40n * DAY_NS, nextMonthEnd + DAY_NS],
        [bucketStart('MONTH', b.target - 5n * DAY_NS), bucketStart('MONTH', b.target + 25n * DAY_NS) + 1n],
      ]
      for (const [from, until] of cases) {
        const a = { from: bucketStart('HOUR', from), until, kind: 'GLOBAL' as const }
        expectRange(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`)), fx(), a, o.lastHeight)
        const explicit = { ...a, g: 'DAY' as Granularity }
        expectRange(
          expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(explicit)}`)),
          fx(),
          explicit,
          o.lastHeight
        )
      }
    })

    if (b.c.gap) {
      it('no row exists in the days of a pause, a range over them has no bucket and zero totals, the snapshot carries on (S24 rule 3)', async () => {
        const o = fx().o
        const pause = b.k + (b.c.gap?.afterBlocks ?? 0)
        const before = o.timeAt(pause - 1)
        const after = o.timeAt(pause)
        expect(after - before >= BigInt(b.c.gap?.days ?? 0) * DAY_NS).toBe(true)
        const from = bucketStart('HOUR', before) + HOUR_NS
        const until = bucketStart('HOUR', after)
        const a = { from, until, kind: 'GLOBAL' as const }
        const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
        expect(body.buckets).toEqual([])
        for (const v of Object.values<any>(body.total.global)) expect([0, '0.000000000000000000']).toContain(v)
        expectRange(body, fx(), a, o.lastHeight)
        for (const gran of ['HOUR', 'DAY', 'MONTH'] as Granularity[]) {
          const explicit = { ...a, g: gran }
          expect(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(explicit)}`)).buckets).toEqual([])
        }
        // the quiet hour has no row, and the value at the end of the pause is the one before it
        expectProblem(await getAt(fx(), `/v5/stats/get?${statsQuery('GLOBAL', 'HOUR', from)}`), 404)
        const snapBefore = expectOk(await getAt(fx(), '/v5/stats/snapshot', pause - 1))
        const snapAfter = expectOk(await getAt(fx(), '/v5/stats/snapshot', pause))
        expect(snapAfter.timestamp).toBe(renderNs(after))
        expect(snapBefore).toEqual(snapshot(o, 'GLOBAL', pause - 1))
        expect(snapAfter).toEqual(snapshot(o, 'GLOBAL', pause))
      })
    }

    if (b.c.name === 'leap_day') {
      it('February 2028 has 29 days: the month bucket ends on 1 March (S5)', async () => {
        const o = fx().o
        const feb = parseNs('2028-02-01T00:00:00.000000000Z')
        const mar = parseNs('2028-03-01T00:00:00.000000000Z')
        expect(mar - feb).toBe(29n * DAY_NS)
        const a = { from: feb, until: mar, kind: 'GLOBAL' as const }
        expectRange(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`)), fx(), a, o.lastHeight)
        const days = { from: feb, until: mar - DAY_NS, kind: 'GLOBAL' as const }
        expectRange(expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(days)}`)), fx(), days, o.lastHeight)
      })
    }

    if (b.c.name === 'year_end') {
      it('the last second of the year is in December and the first of the next in January (S5)', async () => {
        const o = fx().o
        const dec = parseNs('2026-12-01T00:00:00.000000000Z')
        const jan = parseNs('2027-01-01T00:00:00.000000000Z')
        expect(bucketStart('MONTH', jan - 1n)).toBe(dec)
        expect(bucketStart('MONTH', jan)).toBe(jan)
        const a = { from: dec, until: parseNs('2027-02-01T00:00:00.000000000Z'), kind: 'GLOBAL' as const }
        const body = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(a)}`))
        expectRange(body, fx(), a, o.lastHeight)
        const months = { ...a, g: 'MONTH' as Granularity }
        const monthly = expectOk(await getAt(fx(), `/v5/stats/stats?${rangeQuery(months)}`))
        expect(monthly.buckets.map((x: any) => x.timestamp)).toEqual(['2026-12-01T00:00:00Z', '2027-01-01T00:00:00Z'])
        expect(monthly.granularity).toBe('MONTH')
      })
    }
  })
})

// The same generic suites on two of the cases
for (const name of ['midnight', 'gap_days']) {
  const b = built.find((x) => x.c.name === name)
  if (b) {
    describe(`${b.ds.name} generic`, () => {
      eachDataset('boundg', [b.ds], (fx) => {
        getSuite(fx)
        rangeSuite(fx)
        snapshotSuite(fx)
        mostActiveSuite(fx)
      })
    })
  }
}
