import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../src/api/framework/registry'
import { loadRegistry } from '../../src/core/registry'
import * as bucketWriter from '../../src/modules/stats/bucket_writer'
import { type ApiFixture, openApiFixture } from '../db/api/harness'
import { M7_DIR } from '../helper/recordings'

jest.setTimeout(1_800_000)

// biome-ignore lint/suspicious/noExplicitAny: tests read the bodies freely
type Json = any

const say = (line: string): void => {
  process.stdout.write(`${line}\n`)
}
const median = (xs: number[]): number => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)]

describe('the statistics at scale, over the m7 recording', () => {
  let fx: ApiFixture
  const writes: { height: number; ms: number }[] = []

  beforeAll(async () => {
    const real = bucketWriter.writeBuckets
    jest.spyOn(bucketWriter, 'writeBuckets').mockImplementation(async (...args) => {
      const start = process.hrtime.bigint()
      const result = await real(...args)
      writes.push({ height: args[1], ms: Number(process.hrtime.bigint() - start) / 1e6 })
      return result
    })
    fx = await openApiFixture({
      config: { requestTimeoutMs: 120_000 },
      registry: await loadRegistry(),
      routes: await loadRoutes(),
      files: ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M7_DIR, f)),
    })
  })
  afterAll(async () => {
    jest.restoreAllMocks()
    await fx?.close()
  })

  const timed = async <T>(fn: () => Promise<T>): Promise<{ ms: number; value: T }> => {
    const start = process.hrtime.bigint()
    const value = await fn()
    return { ms: Number(process.hrtime.bigint() - start) / 1e6, value }
  }

  test('the bucket writer on the busiest block of the recording', async () => {
    expect(writes.length).toBeGreaterThan(50)
    const { rows } = await fx.t.db.raw(
      'SELECT height::int AS height, count(*)::int AS changes FROM entity_metric_changes GROUP BY height ORDER BY count(*) DESC, height LIMIT 1'
    )
    const busiest = rows[0] as { height: number; changes: number }
    const own = writes.find((w) => w.height === busiest.height)
    const { rows: counts } = await fx.t.db.raw(
      'SELECT count(*)::int AS rows FROM stats_row WHERE first_height = ? OR last_change_height = ?',
      [busiest.height, busiest.height]
    )
    const ms = writes.map((w) => w.ms)
    say(
      `bucket writer: ${writes.length} blocks wrote, median ${median(ms).toFixed(1)} ms, max ${Math.max(...ms).toFixed(1)} ms; busiest block ${busiest.height} (${busiest.changes} log rows, ${counts[0].rows} statistics rows touched): ${own?.ms.toFixed(1)} ms`
    )
    expect(own).toBeDefined()
    expect(Math.max(...ms)).toBeLessThan(1000)
  })

  test('Get Indexer Snapshot of an entry with 10,000 accreditations', async () => {
    const db = fx.t.db
    const source = await db('accreditation_v').whereNull('valid_to').where('deleted', false).first()
    expect(source).toBeDefined()
    const vs = String(source.vs_id)
    const base = 50_000_000
    await db.raw(
      `INSERT INTO accreditation_v
       SELECT (jsonb_populate_record(null::accreditation_v, to_jsonb(a) || jsonb_build_object('entry_id', ?::bigint + g, 'id', ?::bigint + g, 'validator_accreditation_id', NULL))).*
       FROM accreditation_v a, generate_series(1, 10000) g
       WHERE a.entry_id = ? AND a.valid_to IS NULL`,
      [base, base, source.entry_id]
    )
    try {
      const first = await timed(() => fetch(`${fx.base}/v5/indexer/snapshot?vs_id=${vs}`))
      expect(first.value.status).toBe(200)
      const text = await first.value.text()
      const body: Json = JSON.parse(text)
      expect(body.accreditations.length).toBeGreaterThanOrEqual(10000)
      const again = await timed(async () => (await fetch(`${fx.base}/v5/indexer/snapshot?vs_id=${vs}`)).text())
      const stats = await timed(async () =>
        (await fetch(`${fx.base}/v5/stats/snapshot?entity_type=VERIFIABLE_SERVICE&entity_id=${vs}`)).text()
      )
      say(
        `indexer snapshot of entry ${vs}: ${body.accreditations.length} accreditations, ${(text.length / 1e6).toFixed(1)} MB, first ${first.ms.toFixed(0)} ms, second ${again.ms.toFixed(0)} ms; statistics snapshot of the same entry ${stats.ms.toFixed(0)} ms`
      )
    } finally {
      await db('accreditation_v')
        .where('entry_id', '>', base)
        .where('entry_id', '<=', base + 10000)
        .delete()
    }
  })

  test('Range and Most Active with 1,000 entities over a month of HOUR rows', async () => {
    const db = fx.t.db
    const source = await db('corporation_v').whereNull('valid_to').first()
    const base = 60_000_000
    const first = Number((await db('blocks').min('height as h').first())?.h)
    await db.raw(
      `INSERT INTO corporation_v
       SELECT (jsonb_populate_record(null::corporation_v, to_jsonb(c) || jsonb_build_object('entry_id', ?::bigint + g, 'id', ?::bigint + g))).*
       FROM corporation_v c, generate_series(1, 1000) g
       WHERE c.entry_id = ? AND c.valid_to IS NULL`,
      [base, base, source.entry_id]
    )
    const start = Date.UTC(2026, 10, 1) * 1_000_000
    const hour = 3_600_000_000_000
    const { rows: top } = await db.raw('SELECT coalesce(max(id), 0)::bigint AS id FROM stats_row')
    const seed = Number(top[0].id)
    // one row per entity and bucket: 720 hours, 30 days and the month of November 2026
    const insert = (granularity: string, step: number, count: number, offset: number): Promise<unknown> =>
      db.raw(
        `INSERT INTO stats_row (id, granularity, bucket_ns, entity_type, entity_id, first_height, last_change_height, d_issued, d_verified, c_issued, c_verified)
         SELECT ?::bigint + ?::bigint + 1 + (e - 1) * ?::bigint + b, ?, ?::bigint + b * ?::bigint, 'CORPORATION', ?::bigint + e, ?, ?, (e + b) % 7, (e * b) % 5, (e + b) % 7, (e * b) % 5
         FROM generate_series(1, 1000) e, generate_series(0, ?::int - 1) b`,
        [seed, offset, count, granularity, start, step, base, first, first, count]
      )
    await insert('HOUR', hour, 720, 0)
    await insert('DAY', 24 * hour, 30, 1_000_000)
    await insert('MONTH', 30 * 24 * hour, 1, 2_000_000)
    // plan on the statistics of the new rows, not on whatever autovacuum has left
    await db.raw('ANALYZE stats_row')
    try {
      const ids = Array.from({ length: 1000 }, (_, i) => base + 1 + i)
      const from = '2026-11-01T00:00:00Z'
      const until = '2026-12-01T00:00:00Z'
      const total = await timed(async () => {
        const res = await fetch(
          `${fx.base}/v5/stats/stats?entity_type=CORPORATION&timestamp_from=${from}&timestamp_until=${until}&granularity=HOUR&result_type=TOTAL&entity_ids=${ids.join(',')}`
        )
        return { status: res.status, body: (await res.json()) as Json }
      })
      expect(total.value.status).toBe(200)
      expect(Object.keys(total.value.body.total).length).toBe(1000)
      const hundred = await timed(async () => {
        const res = await fetch(
          `${fx.base}/v5/stats/stats?entity_type=CORPORATION&timestamp_from=${from}&timestamp_until=${until}&granularity=HOUR&entity_ids=${ids.slice(0, 100).join(',')}`
        )
        return { status: res.status, body: (await res.json()) as Json }
      })
      expect(hundred.value.status).toBe(200)
      expect(hundred.value.body.buckets.length).toBe(72000)
      const tiled = await timed(async () => {
        const res = await fetch(
          `${fx.base}/v5/stats/stats?entity_type=CORPORATION&timestamp_from=2026-11-02T03:00:00Z&timestamp_until=2026-11-29T21:00:00Z&result_type=TOTAL&entity_ids=${ids.join(',')}`
        )
        return { status: res.status, body: (await res.json()) as Json }
      })
      expect(tiled.value.status).toBe(200)
      const active = await timed(async () => {
        const res = await fetch(
          `${fx.base}/v5/stats/most-active?entity_type=CORPORATION&timestamp_from=2026-11-02T03:00:00Z&timestamp_until=2026-11-29T21:00:00Z&limit=100`
        )
        return { status: res.status, body: (await res.json()) as Json }
      })
      expect(active.value.status).toBe(200)
      const whole = await timed(async () => {
        const res = await fetch(
          `${fx.base}/v5/stats/most-active?entity_type=CORPORATION&timestamp_from=2026-11-01T00:00:00Z&timestamp_until=2026-12-01T00:00:00Z&limit=100`
        )
        return { status: res.status, body: (await res.json()) as Json }
      })
      expect(whole.value.status).toBe(200)
      expect(total.ms).toBeLessThan(500)
      expect(hundred.ms).toBeLessThan(6000)
      expect(tiled.ms).toBeLessThan(500)
      expect(active.ms).toBeLessThan(500)
      expect(whole.ms).toBeLessThan(500)
      say(
        `range, 1000 entities, 720 HOUR rows each (720,000 rows): TOTAL explicit HOUR ${total.ms.toFixed(0)} ms; 100 entities with 72,000 buckets ${hundred.ms.toFixed(0)} ms; month tiled by the walk (hours, days, hours) TOTAL ${tiled.ms.toFixed(0)} ms`
      )
      say(
        `most active, 1000 entities, limit 100: unaligned month (hour, day, hour tiles) ${active.ms.toFixed(0)} ms, whole month (one MONTH tile) ${whole.ms.toFixed(0)} ms`
      )
    } finally {
      await db('stats_row').where('entity_type', 'CORPORATION').where('entity_id', '>', base).delete()
      await db('corporation_v').where('entry_id', '>', base).delete()
    }
  })
})
