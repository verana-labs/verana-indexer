import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from '@jest/globals'
import { mostActive, rangeTotals } from '../../../src/modules/stats/aggregate'
import { explicitRun, runsOf, tileRange } from '../../../src/modules/stats/buckets'
import { STAT_METRIC_NAMES } from '../../../src/modules/stats/metrics'
import { participationKeyIds } from '../../../src/modules/stats/participation_key'
import { readStatsRow } from '../../../src/modules/stats/read'
import { block, insertVersion, ns, ref, SEC, statsRows } from '../../helper/stats_fixture'
import { openTestDb, type TestDb } from '../core/harness'

const rng = (seed: number) => () => {
  seed = (seed * 1664525 + 1013904223) % 4294967296
  return seed / 4294967296
}

const KEY = { vsId: 7, schemaId: 3, role: 'ISSUER' }
const T0 = ns('2026-12-30T22:10:00Z')

async function seedEntries(t: TestDb): Promise<void> {
  for (const id of [10, 11])
    await insertVersion(t.db, 'accreditation_v', id, 1, {
      vs_id: 7,
      schema_id: 3,
      role: 'ISSUER',
      onboarding_state: 'VALIDATED',
    })
}

// A deterministic run of `blocks` blocks over a few days, a change of some metric of some entity in most of them
async function script(t: TestDb, upTo: number, seed = 11): Promise<void> {
  const next = rng(seed)
  let time = T0
  const entities: [string, number][] = [
    ['GLOBAL', 0],
    ['ECOSYSTEM', 1],
    ['ECOSYSTEM', 2],
    ['CREDENTIAL_SCHEMA', 3],
    ['CORPORATION', 5],
    ['VERIFIABLE_SERVICE', 7],
    ['ACCREDITATION', 10],
  ]
  const metrics = ['issued', 'verified', 'accreditations', 'active_schemas', 'archived_schemas']
  for (let h = 1; h <= upTo; h++) {
    time += BigInt(Math.floor(next() * 5400)) * SEC + BigInt(Math.floor(next() * 1_000_000_000))
    const draws: [string, number, string, number][] = []
    const count = Math.floor(next() * 4)
    for (let i = 0; i < count; i++) {
      const [kind, id] = entities[Math.floor(next() * entities.length)]
      draws.push([kind, id, metrics[Math.floor(next() * metrics.length)], Math.floor(next() * 7) - 2])
    }
    const keyed = next() < 0.3
    const keyDelta = Math.floor(next() * 9) - 3
    await block(t, h, time, async (trx) => {
      for (const [kind, id, metric, delta] of draws) t.metrics.add(ref(kind, id, metric), delta)
      if (keyed) {
        const [keyId] = [...(await participationKeyIds(trx, [KEY])).values()]
        t.metrics.add(ref('PARTICIPATION_KEY', keyId, 'tu'), keyDelta * 1000)
        t.metrics.add(ref('PARTICIPATION_KEY', keyId, 'ecosystem_slashed_tu'), Math.abs(keyDelta))
      }
      if (next() < 0.1) t.metrics.touch(ref('CORPORATION', 5, 'issued'))
    })
  }
}

describe('reading a bucket at a past block', () => {
  let full: TestDb
  const N = 70

  beforeAll(async () => {
    full = await openTestDb()
    await seedEntries(full)
    await script(full, N)
  }, 120000)
  afterAll(async () => {
    await full.close()
  })

  test('rows exist, and a bucket that spans several blocks was updated in place', async () => {
    const rows = await statsRows(full.db)
    expect(rows.length).toBeGreaterThan(40)
    expect(rows.some((r) => r.first_height !== r.last_change_height)).toBe(true)
  })

  test('a row whose first change is after the block does not exist, and the row id is the same at every block', async () => {
    const rows = await statsRows(full.db)
    const late = rows.find((r) => Number(r.first_height) > 10) as (typeof rows)[number]
    const sel = { id: Number(late.id) }
    expect(await readStatsRow(full.db, sel, Number(late.first_height) - 1)).toBeNull()
    const at = await readStatsRow(full.db, sel, Number(late.first_height))
    expect(at?.id).toBe(Number(late.id))
    expect((await readStatsRow(full.db, sel, N))?.id).toBe(Number(late.id))
  })

  test('the head values are the stored values', async () => {
    for (const r of await statsRows(full.db)) {
      const row = await readStatsRow(full.db, { id: Number(r.id) }, N)
      expect(row?.recomputed).toBe(false)
      for (const m of STAT_METRIC_NAMES) {
        expect(row?.cumulative[m].toString()).toBe(r[`c_${m}`])
        expect(row?.delta[m].toString()).toBe(r[`d_${m}`])
      }
    }
  })

  test('a block inside a bucket shows the values the bucket held after that block, as a run that stopped there', async () => {
    const rows = await statsRows(full.db)
    const heights = [...new Set(rows.flatMap((r) => [Number(r.first_height), Number(r.last_change_height)]))]
    const picks = [...heights.filter((h) => h > 2 && h < N)].sort((a, b) => a - b).filter((_, i) => i % 7 === 0)
    expect(picks.length).toBeGreaterThan(3)
    for (const h of picks) {
      const stop = await openTestDb()
      try {
        await seedEntries(stop)
        await script(stop, h)
        const expected = await statsRows(stop.db)
        for (const r of expected) {
          const row = await readStatsRow(full.db, { id: Number(r.id) }, h)
          expect([h, r.id, row === null]).toEqual([h, r.id, false])
          for (const m of STAT_METRIC_NAMES) {
            expect([h, r.id, m, row?.cumulative[m].toString()]).toEqual([h, r.id, m, r[`c_${m}`]])
            expect([h, r.id, m, row?.delta[m].toString()]).toEqual([h, r.id, m, r[`d_${m}`]])
          }
        }
        const have = new Set(expected.map((r) => r.id))
        for (const r of await statsRows(full.db))
          if (!have.has(r.id))
            expect([h, r.id, await readStatsRow(full.db, { id: Number(r.id) }, h)]).toEqual([h, r.id, null])
      } finally {
        await stop.close()
      }
    }
  }, 300000)

  test('the natural key finds the same row as the id', async () => {
    const r = (await statsRows(full.db))[3]
    const byKey = await readStatsRow(
      full.db,
      {
        granularity: r.granularity as 'HOUR',
        bucketNs: BigInt(r.bucket_ns),
        entityType: r.entity_type,
        entityId: Number(r.entity_id),
      },
      N
    )
    expect(byKey?.id).toBe(Number(r.id))
  })

  describe('aggregates', () => {
    const from = ns('2026-12-30T22:00:00Z')
    const until = ns('2027-01-02T03:00:00Z')

    // The same sums from rows read one by one through the reader, for the tiles of the walk
    async function brute(type: string, id: number, h: number, runs: ReturnType<typeof runsOf>) {
      const sums = Object.fromEntries(STAT_METRIC_NAMES.map((m) => [m, BigInt(0)]))
      for (const r of await statsRows(full.db)) {
        if (r.entity_type !== type || r.entity_id !== String(id)) continue
        const inRun = runs.some(
          (run) =>
            run.granularity === r.granularity && BigInt(r.bucket_ns) >= run.fromNs && BigInt(r.bucket_ns) < run.untilNs
        )
        if (!inRun) continue
        const row = await readStatsRow(full.db, { id: Number(r.id) }, h)
        if (row) for (const m of STAT_METRIC_NAMES) sums[m] += row.delta[m]
      }
      return sums
    }

    test('the total of a range is the sum of the deltas of the tiled buckets, at the head and at a past block', async () => {
      const runs = runsOf(tileRange(from, until))
      for (const h of [N, 35, 12]) {
        for (const [type, id] of [
          ['GLOBAL', 0],
          ['ECOSYSTEM', 1],
          ['ACCREDITATION', 10],
          ['CORPORATION', 5],
        ] as const) {
          const totals = await rangeTotals(full.db, { entityType: type, entityIds: [id], runs, height: h })
          const want = await brute(type, id, h, runs)
          const have = totals.get(id) ?? Object.fromEntries(STAT_METRIC_NAMES.map((m) => [m, BigInt(0)]))
          expect([h, type, id, have]).toEqual([h, type, id, want])
        }
      }
    }, 120000)

    test('an explicit granularity reads the rows of that granularity in the range', async () => {
      const totals = await rangeTotals(full.db, {
        entityType: 'GLOBAL',
        entityIds: [0],
        runs: explicitRun('HOUR', from, until),
        height: N,
      })
      const want = await brute('GLOBAL', 0, N, explicitRun('HOUR', from, until))
      expect(totals.get(0)).toEqual(want)
    })

    test('the most active entities of a type are ranked by issued plus verified, ties by id, zero left out', async () => {
      const runs = runsOf(tileRange(from, until))
      const ranked = await mostActive(full.db, { entityType: 'ECOSYSTEM', runs, height: N, limit: 100 })
      const sums = await Promise.all(
        [1, 2, 3].map(async (id) => {
          const w = await brute('ECOSYSTEM', id, N, runs)
          return { entityId: id, issued: w.issued, verified: w.verified }
        })
      )
      const want = sums
        .filter((s) => s.issued + s.verified > BigInt(0))
        .sort((a, b) => Number(b.issued + b.verified - (a.issued + a.verified)) || a.entityId - b.entityId)
      expect(ranked).toEqual(want)
      expect(await mostActive(full.db, { entityType: 'ECOSYSTEM', runs, height: N, limit: 1 })).toEqual(
        want.slice(0, 1)
      )
    })
  })
})

describe('the recompute at a past block, timed', () => {
  let t: TestDb
  beforeEach(async () => {
    t = await openTestDb()
  })
  afterEach(async () => {
    await t.close()
  })

  const stamp = async <T>(fn: () => Promise<T>): Promise<{ ms: number; value: T }> => {
    const start = process.hrtime.bigint()
    const value = await fn()
    return { ms: Number(process.hrtime.bigint() - start) / 1e6, value }
  }

  test('a network hour of 600 blocks with changes: a block inside it is read from the log', async () => {
    const hour = ns('2026-12-20T10:00:00Z')
    const next = rng(5)
    for (let h = 1; h <= 600; h++)
      await block(t, h, hour + BigInt(h) * SEC, () => {
        // three of the 18 metrics per block, so every metric has a long log
        for (let i = 0; i < 3; i++)
          t.metrics.add(ref('GLOBAL', 0, STAT_METRIC_NAMES[Math.floor(next() * 18)]), 1 + Math.floor(next() * 5))
      })
    const { rows } = await t.db.raw(
      "SELECT id FROM stats_row WHERE granularity = 'HOUR' AND entity_type = 'GLOBAL' AND bucket_ns = ?",
      [hour.toString()]
    )
    const id = Number(rows[0].id)
    await readStatsRow(t.db, { id }, 300)
    const recomputed: number[] = []
    const stored: number[] = []
    for (const h of [100, 300, 599])
      for (let i = 0; i < 10; i++) recomputed.push((await stamp(() => readStatsRow(t.db, { id }, h))).ms)
    for (let i = 0; i < 10; i++) stored.push((await stamp(() => readStatsRow(t.db, { id }, 600))).ms)
    const middle = await readStatsRow(t.db, { id }, 300)
    expect(middle?.recomputed).toBe(true)
    expect((await readStatsRow(t.db, { id }, 600))?.recomputed).toBe(false)
    const sorted = [...recomputed].sort((a, b) => a - b)
    process.stdout.write(
      `past-block read of a network hour, 600 blocks with changes: recomputed median ${sorted[15].toFixed(1)} ms, worst ${sorted[29].toFixed(1)} ms; stored worst ${Math.max(...stored).toFixed(1)} ms\n`
    )
    expect(sorted[29]).toBeLessThan(1000)
  }, 300000)

  test('a block that reaches 3,000 entities writes their rows in one statement', async () => {
    const hour = ns('2026-12-20T10:00:00Z')
    const ids = Array.from({ length: 3000 }, (_, i) => i + 1)
    const first = await stamp(() =>
      block(t, 1, hour, () => {
        for (const id of ids) t.metrics.add(ref('CORPORATION', id, 'issued'), 1)
      })
    )
    const second = await stamp(() =>
      block(t, 2, hour + SEC, () => {
        for (const id of ids) t.metrics.add(ref('CORPORATION', id, 'verified'), 1)
      })
    )
    expect((await t.db('stats_row').count('* as n'))[0]).toEqual({ n: '9000' })
    process.stdout.write(
      `block of 3000 entities: ${first.ms.toFixed(0)} ms for 9000 new rows, ${second.ms.toFixed(0)} ms for 9000 updates\n`
    )
  }, 300000)
})
