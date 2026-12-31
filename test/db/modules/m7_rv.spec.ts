import { afterEach, beforeEach, describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../src/api/framework'
import { getStatsRange } from '../../../src/api/stats/range'
import type { BlockCtx, Db, Trx } from '../../../src/core/types'
import { addParticipationCount } from '../../../src/modules/ac/derived/u2_counters'
import { rangeTotals } from '../../../src/modules/stats/aggregate'
import { registerStatsBlockEnd } from '../../../src/modules/stats/block_end'
import { explicitRun } from '../../../src/modules/stats/buckets'
import { block, insertVersion, ns, ref, rowOf } from '../../helper/stats_fixture'
import { openTestDb, type TestDb } from '../core/harness'

jest.setTimeout(600_000)

let t: TestDb
beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const HOUR = BigInt(3_600_000_000_000)
const NOV = BigInt(Date.UTC(2026, 10, 1)) * BigInt(1_000_000)

// `entities` CORPORATION entities with `hours` HOUR rows each, from 2026-11-01, no change after block 1
async function seedHourRows(entities: number, hours: number): Promise<void> {
  await t.db.raw(
    `INSERT INTO stats_row (id, granularity, bucket_ns, entity_type, entity_id, first_height, last_change_height, c_issued, d_issued)
     SELECT (e - 1) * ?::bigint + b + 1, 'HOUR', ?::bigint + b * ?::bigint, 'CORPORATION', e, 1, 1, (e + b) % 7, (e + b) % 7
     FROM generate_series(1, ?::int) e, generate_series(0, ?::int - 1) b`,
    [hours, NOV.toString(), HOUR.toString(), entities, hours]
  )
}

interface PlanNode {
  'Node Type': string
  'Relation Name'?: string
  'Actual Rows'?: number
  'Actual Loops'?: number
  Plans?: PlanNode[]
}

const rowsScanned = (node: PlanNode, relation: string): number =>
  (node['Relation Name'] === relation ? (node['Actual Rows'] ?? 0) * (node['Actual Loops'] ?? 1) : 0) +
  (node.Plans ?? []).reduce((sum, child) => sum + rowsScanned(child, relation), 0)

// Spec: Aggregation (L4869-4873), non-normative: the sum of the deltas is a database aggregate, so the rows read per entity
// stay bounded. Over one granularity the sum of the deltas of consecutive existing buckets is the last cumulative minus
// the one before the run, two probes per entity.
describe('RV-1: a range total reads every bucket of the range', () => {
  test('rows read from the statistics table stay near two per entity and run', async () => {
    const entities = 300
    await seedHourRows(entities, 240)
    await t.db.raw('ANALYZE stats_row')
    let captured = ''
    const spy = {
      raw: (sql: string, ...rest: unknown[]) => {
        captured = sql
        return (t.db.raw as (...a: unknown[]) => unknown)(sql, ...rest)
      },
    } as unknown as Db
    const from = NOV
    const until = NOV + BigInt(240) * HOUR
    const out = await rangeTotals(spy, {
      entityType: 'CORPORATION',
      entityIds: Array.from({ length: entities }, (_, i) => i + 1),
      runs: explicitRun('HOUR', from, until),
      height: 5,
    })
    expect(out.size).toBe(entities)
    const plan = await t.db.raw(`EXPLAIN (ANALYZE, FORMAT JSON) ${captured}`)
    const root = (plan.rows[0]['QUERY PLAN'] as { Plan: PlanNode }[])[0].Plan
    expect(rowsScanned(root, 'stats_row')).toBeLessThanOrEqual(entities * 4)
  })
})

// Spec: L821 and the A20 ruling, a read too costly is never a partial answer. The request deadline cancels the queries
// only; the application loops that follow are synchronous.
describe('RV-2: a range with buckets holds the event loop while it renders', () => {
  test('no gap longer than 250 ms between two timer ticks', async () => {
    const entities = 40
    for (let id = 1; id <= entities; id++) await insertVersion(t.db, 'corporation_v', id, 1, {})
    await seedHourRows(entities, 3600)
    await t.db.raw('ANALYZE stats_row')
    const ctx = {
      params: {
        entity_type: 'CORPORATION',
        entity_ids: Array.from({ length: entities }, (_, i) => BigInt(i + 1)),
        timestamp_from: NOV,
        timestamp_until: NOV + BigInt(3600) * HOUR,
        granularity: 'HOUR',
        result_type: 'BUCKETS',
      },
      db: t.db,
      height: 5,
      signal: new AbortController().signal,
      config: { retryAfterSeconds: 1 },
    } as unknown as RouteCtx
    let worst = 0
    let last = Date.now()
    const timer = setInterval(() => {
      const now = Date.now()
      worst = Math.max(worst, now - last)
      last = now
    }, 10)
    try {
      await getStatsRange(ctx)
      // the late tick is recorded once the loop is free again
      await new Promise((resolve) => setTimeout(resolve, 50))
    } finally {
      clearInterval(timer)
    }
    expect(worst).toBeLessThan(250)
  })
})

// The plan of the bucket writer must not depend on fresh statistics: the lookup of the previous bucket of a key has to use
// the natural key, not the scan index that has the entity id behind the bucket time.
describe('RV-3: the previous-bucket lookup walks the scan index on a table without statistics', () => {
  test('the writer statement uses the natural key index', async () => {
    registerStatsBlockEnd()
    for (const table of ['stats_row', 'entity_metric_current', 'entity_metric_changes'])
      await t.db.raw(`ALTER TABLE ${table} SET (autovacuum_enabled = false)`)
    const entities = 3000
    await seedHourRows(entities, 20)
    await t.db.raw(
      `INSERT INTO entity_metric_current (kind, id, metric, value) SELECT 'CORPORATION', e, 'issued', 20 FROM generate_series(1, ?::int) e`,
      [entities]
    )
    let captured: { sql: string; bindings: unknown } | undefined
    await t.db.transaction(async (trx) => {
      const proxied = new Proxy(trx, {
        get(target, prop) {
          if (prop === 'raw')
            return (sql: string, bindings?: unknown) => {
              if (/^\s*WITH hit AS/.test(sql)) captured = { sql, bindings }
              return (target.raw as (...a: unknown[]) => unknown)(sql, bindings)
            }
          const value = (target as unknown as Record<string | symbol, unknown>)[prop]
          return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value
        },
      }) as Trx
      for (let i = 1; i <= 200; i++) t.metrics.add(ref('CORPORATION', i, 'issued'), 1)
      await t.metrics.flush(proxied, 5, NOV + BigInt(20) * HOUR + BigInt(1000))
    })
    const cap = captured as { sql: string; bindings: unknown }
    const plan = await t.db.raw(`EXPLAIN (COSTS OFF) ${cap.sql}`, cap.bindings as never)
    const text = (plan.rows as { 'QUERY PLAN': string }[]).map((r) => r['QUERY PLAN']).join('\n')
    expect(text).not.toMatch(/Index Scan Backward using stats_row_scan_idx/)
  })
})

// Spec rule 1 (L4864) and the A7 ruling: an event that changes a metric makes a row, even when two events cancel in a block.
describe('RV-4: a participation that appears and ends in one block leaves no row', () => {
  test('its service entry has a row of delta zero', async () => {
    registerStatsBlockEnd()
    await insertVersion(t.db, 'verifiable_service_v', 4, 1, { id: 4, corporation_id: 1 })
    await insertVersion(t.db, 'credential_schema_v', 1, 1, { id: 1, ecosystem_id: 1 })
    const key = { vsId: 4, schemaId: 1, role: 'ISSUER' }
    const ctxOf = (trx: Trx): Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'> =>
      ({ trx, store: t.store, block: { height: 2 }, metrics: t.metrics }) as never
    await block(t, 2, ns('2026-12-15T10:00:00Z'), async (trx) => {
      await addParticipationCount(ctxOf(trx), key, 1)
      await addParticipationCount(ctxOf(trx), key, -1)
    })
    // control: a participation that only appears makes its row
    await insertVersion(t.db, 'verifiable_service_v', 5, 1, { id: 5, corporation_id: 1 })
    await block(t, 3, ns('2026-12-15T10:05:00Z'), async (trx) => {
      await addParticipationCount({ ...ctxOf(trx), block: { height: 3 } } as never, { ...key, vsId: 5 }, 1)
    })
    expect(await rowOf(t.db, 'HOUR', 'VERIFIABLE_SERVICE', 5, ns('2026-12-15T10:00:00Z'))).toBeDefined()
    expect(await rowOf(t.db, 'HOUR', 'VERIFIABLE_SERVICE', 4, ns('2026-12-15T10:00:00Z'))).toBeDefined()
  })
})
