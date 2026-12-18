import { afterEach, beforeEach, describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../src/api/framework'
import { DeadlineError } from '../../../src/api/framework/errors'
import { getStatsRange } from '../../../src/api/stats/range'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import type { Db } from '../../../src/core/types'
import { mostActive, rangeTotals } from '../../../src/modules/stats/aggregate'
import { explicitRun, runsOf, tileRange } from '../../../src/modules/stats/buckets'
import { STAT_METRIC_NAMES } from '../../../src/modules/stats/metrics'
import { rowsAtHeightSql } from '../../../src/modules/stats/rows_sql'
import { insertVersion } from '../../helper/stats_fixture'
import { openTestDb, type TestDb } from '../core/harness'

jest.setTimeout(300_000)

let t: TestDb
beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const HOUR = BigInt(3_600_000_000_000)
const NOV = BigInt(Date.UTC(2026, 10, 1)) * BigInt(1_000_000)

// `entities` CORPORATION entities with `hours` HOUR rows each from 2026-11-01; the row of hour b first changed at block b + 1
async function seedHours(entities: number, hours: number): Promise<void> {
  await t.db.raw(
    `INSERT INTO stats_row (id, granularity, bucket_ns, entity_type, entity_id, first_height, last_change_height, c_issued, d_issued, c_verified, d_verified)
     SELECT (e - 1) * ?::bigint + b + 1, 'HOUR', ?::bigint + b * ?::bigint, 'CORPORATION', e, b + 1, b + 1, b + 1, 1, 2 * (b + 1), 2
     FROM generate_series(1, ?::int) e, generate_series(0, ?::int - 1) b`,
    [hours, NOV.toString(), HOUR.toString(), entities, hours]
  )
}

interface PlanNode {
  'Relation Name'?: string
  'Actual Rows'?: number
  'Actual Loops'?: number
  Plans?: PlanNode[]
}

const rowsScanned = (node: PlanNode, relation: string): number =>
  (node['Relation Name'] === relation ? (node['Actual Rows'] ?? 0) * (node['Actual Loops'] ?? 1) : 0) +
  (node.Plans ?? []).reduce((sum, child) => sum + rowsScanned(child, relation), 0)

// The statement a reader sends, with its rows read per table
async function planOf(run: (db: Db) => Promise<unknown>): Promise<PlanNode> {
  let captured = ''
  const spy = {
    raw: (sql: string, ...rest: unknown[]) => {
      captured = sql
      return (t.db.raw as (...a: unknown[]) => unknown)(sql, ...rest)
    },
  } as unknown as Db
  await run(spy)
  const plan = await t.db.raw(`EXPLAIN (ANALYZE, FORMAT JSON) ${captured}`)
  return (plan.rows[0]['QUERY PLAN'] as { Plan: PlanNode }[])[0].Plan
}

describe('bucket rows at a block', () => {
  test('closed buckets are read from their columns, the log serves only the bucket that holds the block', async () => {
    const entities = 50
    await seedHours(entities, 200)
    await t.db.raw('ANALYZE stats_row')
    const where = `r.entity_type = 'CORPORATION' AND r.bucket_ns >= ${NOV} AND r.bucket_ns < ${NOV + BigInt(200) * HOUR}`
    // block 100: hours 0 to 99 exist and the row of hour 99 is the last one; make it change again after the block
    await t.db.raw('UPDATE stats_row SET last_change_height = 150 WHERE first_height = 100')
    const sql = rowsAtHeightSql(100, STAT_METRIC_NAMES, where)
    const plan = await t.db.raw(`EXPLAIN (ANALYZE, FORMAT JSON) ${sql}`)
    const root = (plan.rows[0]['QUERY PLAN'] as { Plan: PlanNode }[])[0].Plan
    // one pass over the rows plus one probe of the previous bucket for each row that holds the block
    expect(rowsScanned(root, 'stats_row')).toBeLessThanOrEqual(200 * entities + 4 * entities)
    expect(rowsScanned(root, 'entity_metric_changes')).toBeLessThanOrEqual(2 * STAT_METRIC_NAMES.length * entities)
    const { rows } = await t.db.raw(
      `SELECT count(*)::int AS n, sum(c_issued) FILTER (WHERE first_height < 100)::int AS closed, sum(c_issued) FILTER (WHERE first_height = 100)::int AS holding
       FROM (${sql}) x`
    )
    // the closed rows keep their columns; the log has nothing for the row that holds the block
    expect(rows[0]).toEqual({ n: 100 * entities, closed: entities * ((99 * 100) / 2), holding: 0 })
  })
})

describe('totals over a range', () => {
  test('at a past block the walk starts at the bucket of that block, not at the end of the range', async () => {
    const entities = 100
    await seedHours(entities, 240)
    await ensureBlockPartitions(t.db as never, 1, 1000)
    await t.db.raw(`INSERT INTO blocks (height, time_ns, hash, tx_count, segment) VALUES (5, ?, 'AA', 0, 1)`, [
      (NOV + BigInt(4) * HOUR + BigInt(10)).toString(),
    ])
    await t.db.raw('ANALYZE stats_row')
    const ids = Array.from({ length: entities }, (_, i) => i + 1)
    const runs = explicitRun('HOUR', NOV, NOV + BigInt(240) * HOUR)
    let out: Awaited<ReturnType<typeof rangeTotals>> | undefined
    const root = await planOf(async (db) => {
      out = await rangeTotals(db, { entityType: 'CORPORATION', entityIds: ids, runs, height: 5 })
    })
    expect(out?.get(1)?.issued).toBe(BigInt(5))
    expect(out?.get(1)?.verified).toBe(BigInt(10))
    expect(rowsScanned(root, 'stats_row')).toBeLessThanOrEqual(entities * 4)
  })
})

describe('most active', () => {
  test('rows read from the statistics table stay bounded by the entities and runs', async () => {
    const entities = 200
    await seedHours(entities, 240)
    await t.db.raw('ANALYZE stats_row')
    const runs = runsOf(tileRange(NOV + BigInt(3) * HOUR, NOV + BigInt(150) * HOUR))
    let ranked: Awaited<ReturnType<typeof mostActive>> = []
    const root = await planOf(async (db) => {
      ranked = await mostActive(db, { entityType: 'CORPORATION', runs, height: 1000, limit: 5 })
    })
    expect(ranked).toHaveLength(5)
    expect(ranked.map((r) => r.entityId)).toEqual([1, 2, 3, 4, 5])
    expect(rowsScanned(root, 'stats_row')).toBeLessThanOrEqual(entities * (2 * runs.length + 3))
  })
})

describe('a range with buckets under a deadline', () => {
  const ctxOf = (signal: AbortSignal, db: Db): RouteCtx =>
    ({
      params: {
        entity_type: 'CORPORATION',
        entity_ids: [BigInt(1), BigInt(2)],
        timestamp_from: NOV,
        timestamp_until: NOV + BigInt(3000) * HOUR,
        granularity: 'HOUR',
        result_type: 'BUCKETS',
      },
      db,
      height: 5000,
      signal,
      config: { retryAfterSeconds: 7 },
    }) as unknown as RouteCtx

  test('the answer is complete when the deadline holds', async () => {
    for (const id of [1, 2]) await insertVersion(t.db, 'corporation_v', id, 1, {})
    await seedHours(2, 3000)
    const body = await getStatsRange(ctxOf(new AbortController().signal, t.db))
    const json = JSON.parse(body.text)
    expect(json.buckets).toHaveLength(6000)
    expect(json.block_height).toBe('5000')
  })

  test('a deadline that passes while it renders ends in the timeout answer, with no part of the buckets', async () => {
    for (const id of [1, 2]) await insertVersion(t.db, 'corporation_v', id, 1, {})
    await seedHours(2, 3000)
    const controller = new AbortController()
    const db = new Proxy(t.db, {
      get(target, prop) {
        const value = (target as unknown as Record<string | symbol, unknown>)[prop]
        if (prop !== 'raw')
          return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value
        // the deadline passes once the rows are in memory
        return async (...args: unknown[]) => {
          const result = await (value as (...a: unknown[]) => Promise<unknown>).apply(target, args)
          controller.abort()
          return result
        }
      },
    }) as unknown as Db
    const error = await getStatsRange(ctxOf(controller.signal, db)).then(
      () => null,
      (e: unknown) => e
    )
    expect(error).toBeInstanceOf(DeadlineError)
    expect((error as DeadlineError).status).toBe(503)
    expect((error as DeadlineError).retryAfterSeconds).toBe(7)
  })
})
