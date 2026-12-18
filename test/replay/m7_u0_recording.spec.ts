import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { bucketStartNs } from '../../src/modules/stats/buckets'
import { type Granularity, STAT_METRIC_NAMES } from '../../src/modules/stats/metrics'
import { readStatsRow } from '../../src/modules/stats/read'
import { scaledOf } from '../../src/modules/td/decimal'
import { syncRecording } from '../helper/api_harness'
import { M7_DIR } from '../helper/recordings'
import { statsRows } from '../helper/stats_fixture'
import { foldFromLog } from '../helper/stats_fold'
import { keysOutsideSpec } from '../helper/stats_keys'
import { oracleDifferences } from '../helper/stats_oracle'

const DIR = M7_DIR
const suite = describe

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m7_u0_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

const seg = (f: string) => path.join(DIR, f)

async function checkStatistics(name: string): Promise<{ rows: number; heights: number }> {
  const db = databaseOf(name)
  try {
    expect(await keysOutsideSpec(db)).toEqual([])
    const rows = await statsRows(db)
    expect(rows.length).toBeGreaterThan(0)

    // the rows are what the log and the block times give
    const fold = await foldFromLog(db)
    const byKey = new Map(rows.map((r) => [`${r.granularity}/${r.entity_type}/${r.entity_id}/${r.bucket_ns}`, r]))
    for (const f of fold) {
      const row = byKey.get(`${f.granularity}/${f.entityType}/${f.entityId}/${f.bucketNs}`)
      expect([f.granularity, f.entityType, f.entityId, row === undefined]).toEqual([
        f.granularity,
        f.entityType,
        f.entityId,
        false,
      ])
      // a block that reached the entity with no net change in the log may open or extend the row, inside the bucket
      for (const [seen, want, side] of [
        [row?.first_height, f.firstHeight, -1],
        [row?.last_change_height, f.lastChangeHeight, 1],
      ] as [string, number, number][]) {
        if (seen === String(want)) continue
        expect((Number(seen) - want) * side).toBeGreaterThan(0)
        const block = (await db('blocks').where('height', seen).first('time_ns')) as { time_ns: string }
        expect(bucketStartNs(BigInt(block.time_ns), f.granularity as Granularity).toString()).toBe(
          f.bucketNs.toString()
        )
      }
      for (const m of STAT_METRIC_NAMES) {
        expect([m, row?.[`c_${m}`]]).toEqual([m, f.cumulative[m].toString()])
        expect([m, row?.[`d_${m}`]]).toEqual([m, f.delta[m].toString()])
      }
    }
    // a row the log cannot explain is a touch: it changed nothing
    const seen = new Set(fold.map((f) => `${f.granularity}/${f.entityType}/${f.entityId}/${f.bucketNs}`))
    for (const r of rows)
      if (!seen.has(`${r.granularity}/${r.entity_type}/${r.entity_id}/${r.bucket_ns}`))
        for (const m of STAT_METRIC_NAMES) expect([r.id, m, r[`d_${m}`]]).toEqual([r.id, m, '0'])
    if (seen.size === rows.length) expect(rows.map((r) => Number(r.id))).toEqual(fold.map((_, i) => i + 1))

    // the rows at a past block are the rows as the run held them, so the head rows read back as stored and a block
    // inside the last bucket reads as the log
    const head = Number((await db('indexer_state').first('processed_height')).processed_height)
    for (const r of rows.filter((_, i) => i % 11 === 0)) {
      const read = await readStatsRow(db, { id: Number(r.id) }, head)
      expect(read?.recomputed).toBe(false)
      for (const m of STAT_METRIC_NAMES) expect(read?.cumulative[m].toString()).toBe(r[`c_${m}`])
    }
    const inside = rows.find((r) => Number(r.last_change_height) - Number(r.first_height) > 3)
    if (inside) {
      const mid = Math.floor((Number(inside.first_height) + Number(inside.last_change_height)) / 2)
      const read = await readStatsRow(db, { id: Number(inside.id) }, mid)
      expect(read?.recomputed).toBe(true)
      const log = (
        await db.raw(
          `SELECT value::text FROM entity_metric_changes WHERE kind = ? AND id = ? AND metric = 'issued' AND height <= ? ORDER BY height DESC LIMIT 1`,
          [inside.entity_type as string, inside.entity_id as string, mid]
        )
      ).rows as { value: string }[]
      expect(read?.cumulative.issued.toString()).toBe(log[0]?.value ?? '0')
    }

    // every network price row is the product of the network `tu` and the peg of its block
    const prices = (
      await db.raw(
        `SELECT f.height::text, f.value::text AS fiat,
         (SELECT t.value FROM entity_metric_changes t WHERE t.kind = 'GLOBAL' AND t.id = 0 AND t.metric = 'tu' AND t.height <= f.height
          ORDER BY t.height DESC LIMIT 1)::text AS tu,
         (SELECT s.peg FROM td_epoch_state s WHERE s.height <= f.height ORDER BY s.height DESC LIMIT 1)::text AS peg
       FROM entity_metric_changes f WHERE f.kind = 'GLOBAL' AND f.id = 0 AND f.metric = 'fiat_value' ORDER BY f.height`
      )
    ).rows as { height: string; fiat: string; tu: string; peg: string }[]
    expect(prices.length).toBeGreaterThan(0)
    for (const p of prices)
      expect([p.height, p.fiat]).toEqual([
        p.height,
        ((BigInt(p.tu) * scaledOf(p.peg)) / BigInt(10) ** BigInt(18)).toString(),
      ])

    // every metric equals the entity tables at several blocks
    const heights = [
      ...new Set([head, Math.floor(head / 2), Math.floor(head / 3), 50, 120, 200].filter((h) => h > 0 && h <= head)),
    ]
    for (const h of heights) expect([h, await oracleDifferences(db, h)]).toEqual([h, []])
    return { rows: rows.length, heights: heights.length }
  } finally {
    await db.destroy()
  }
}

suite('the statistics rows over the m7 recording', () => {
  test('the first segment', async () => {
    const name = nameOf('seg1')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    const seen = await checkStatistics(name)
    expect(seen.rows).toBeGreaterThan(50)
  }, 900000)

  test('a second run of the first segment gives the same table, ids included', async () => {
    const a = nameOf('seg1')
    const b = nameOf('seg1_again')
    await syncRecording(b, seg('seg1.jsonl.gz'))
    const da = databaseOf(a)
    const dbb = databaseOf(b)
    try {
      expect(await statsRows(dbb)).toEqual(await statsRows(da))
    } finally {
      await da.destroy()
      await dbb.destroy()
    }
  }, 900000)

  test('the restart segment: the seeds count what the export adds, and the rows still follow the log', async () => {
    const name = nameOf('seg1_seg2')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await syncRecording(name, seg('seg2.jsonl.gz'))
    await checkStatistics(name)
    const db = databaseOf(name)
    try {
      const initial = Number((await db('segments').orderBy('seq', 'desc').first('initial_height')).initial_height)
      expect(initial).toBe(399)
      const at = async (metric: string): Promise<string> => {
        const row = (await db('entity_metric_changes')
          .where({ kind: 'GLOBAL', id: '0', metric, height: String(initial) })
          .first('value')) as { value: string } | undefined
        const before = (await db('entity_metric_changes')
          .where({ kind: 'GLOBAL', id: '0', metric })
          .where('height', '<', String(initial))
          .orderBy('height', 'desc')
          .first('value')) as { value: string } | undefined
        return row ? (BigInt(row.value) - BigInt(before?.value ?? 0)).toString() : '0'
      }
      // the edited export adds one corporation with its service entry
      expect(await at('corporations')).toBe('1')
      expect(await at('verifiable_services')).toBe('1')
      expect(await at('active_ecosystems')).toBe('0')
    } finally {
      await db.destroy()
    }
  }, 900000)

  describe('retimed second segments, a block on the boundary', () => {
    const run = async (tag: string, ...files: string[]) => {
      const name = nameOf(tag)
      await syncRecording(name, seg('seg1.jsonl.gz'))
      for (const file of files) await syncRecording(name, path.join(DIR, 'synthetic', file))
      return name
    }
    const instant = (iso: string): bigint => BigInt(Date.parse(iso)) * BigInt(1_000_000)

    test('a slash at exactly midnight belongs to the new day, and the old day ends before it', async () => {
      const name = await run('day_midnight', 'time-day-midnight.jsonl.gz')
      await checkStatistics(name)
      const db = databaseOf(name)
      try {
        const rows = await statsRows(db)
        const day = (iso: string) =>
          rows.find(
            (r) => r.granularity === 'DAY' && r.entity_type === 'GLOBAL' && r.bucket_ns === instant(iso).toString()
          )
        const old = day('2026-12-17T00:00:00Z')
        const fresh = day('2026-12-18T00:00:00Z')
        expect(Number(old?.last_change_height)).toBeLessThan(406)
        expect(fresh?.first_height).toBe('406')
        const time = (await db('blocks').where('height', '406').first('time_ns')) as { time_ns: string }
        expect(time.time_ns).toBe(instant('2026-12-18T00:00:00Z').toString())
      } finally {
        await db.destroy()
      }
    }, 900000)

    test('a mint on the first instant of the year opens the new month and day', async () => {
      const name = await run('year_start', 'time-year-start.jsonl.gz')
      await checkStatistics(name)
      const db = databaseOf(name)
      try {
        const rows = await statsRows(db)
        const of = (g: string, iso: string) =>
          rows.find((r) => r.granularity === g && r.entity_type === 'GLOBAL' && r.bucket_ns === instant(iso).toString())
        expect(of('MONTH', '2027-01-01T00:00:00Z')?.first_height).toBe('411')
        expect(of('DAY', '2027-01-01T00:00:00Z')?.first_height).toBe('411')
        expect(Number(of('MONTH', '2026-12-01T00:00:00Z')?.last_change_height)).toBeLessThan(411)
        // the first row of the new month reads its change against the last one of December
        const jan = of('MONTH', '2027-01-01T00:00:00Z') as NonNullable<ReturnType<typeof of>>
        const dec = of('MONTH', '2026-12-01T00:00:00Z') as NonNullable<ReturnType<typeof of>>
        expect(BigInt(jan.c_tu as string) - BigInt(dec.c_tu as string)).toBe(BigInt(jan.d_tu as string))
      } finally {
        await db.destroy()
      }
    }, 900000)

    test.each([
      ['time-month-start', 'time-month-start.jsonl.gz'],
      ['time-year-end-edge', 'time-year-end-edge.jsonl.gz'],
      ['idle-after-month-start', 'time-month-start.jsonl.gz', 'idle-days-after-month-start.jsonl.gz'],
      ['idle-after-year-end', 'time-year-end-edge.jsonl.gz', 'idle-days-after-year-end-edge.jsonl.gz'],
    ])(
      '%s: the rows follow the log',
      async (tag, ...files) => {
        const name = await run(`t_${tag}`.replace(/-/g, '_'), ...files)
        await checkStatistics(name)
      },
      900000
    )
  })
})
