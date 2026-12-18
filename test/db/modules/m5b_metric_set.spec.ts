import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { writeMetricDeltas } from '../../../src/core/metrics/metric_set'
import { EntityMetricWriter } from '../../../src/core/metrics/metric_writer'
import type { Trx } from '../../../src/core/types'
import { type MetricDelta, writeMetricRows } from '../../helper/m5b_metric_rows'
import { openEmptyDb } from '../core/harness'

type Empty = Awaited<ReturnType<typeof openEmptyDb>>

let a: Empty
let b: Empty

const migrate = async (db: Knex): Promise<void> => {
  await (await import(path.join(process.cwd(), 'src', 'migrations', 'm1a_core_004_entity_metrics'))).up(db)
}

beforeEach(async () => {
  a = await openEmptyDb()
  b = await openEmptyDb()
  await migrate(a.db)
  await migrate(b.db)
})
afterEach(async () => {
  await a.close()
  await b.close()
})

// A small deterministic generator
const rng = (seed: number) => () => {
  seed = (seed * 1664525 + 1013904223) % 4294967296
  return seed / 4294967296
}

const KINDS = ['GLOBAL', 'ECOSYSTEM', 'ACCREDITATION', 'CORPORATION']
const METRICS = ['accreditations', 'accreditations_issuer', 'tu']

function rowsOf(next: () => number, count: number): MetricDelta[] {
  const out: MetricDelta[] = []
  for (let i = 0; i < count; i++) {
    const delta = Math.floor(next() * 7) - 3
    out.push({
      ref: {
        kind: KINDS[Math.floor(next() * KINDS.length)],
        id: Math.floor(next() * 6),
        metric: METRICS[Math.floor(next() * METRICS.length)],
      },
      delta: next() < 0.1 ? BigInt(10) ** BigInt(30) * BigInt(delta) : delta,
    })
  }
  return out
}

const dump = async (db: Knex) => ({
  log: (
    await db.raw(
      'SELECT kind, id::text, metric, height::text, value::text FROM entity_metric_changes ORDER BY kind, id, metric, height'
    )
  ).rows,
  current: (
    await db.raw('SELECT kind, id::text, metric, value::text FROM entity_metric_current ORDER BY kind, id, metric')
  ).rows,
})

const inTrx = async <T>(db: Knex, fn: (trx: Trx) => Promise<T>): Promise<T> => db.transaction(fn)

async function viaAdd(db: Knex, height: number, rows: MetricDelta[]): Promise<void> {
  const writer = new EntityMetricWriter()
  for (const r of rows) writer.add(r.ref, r.delta)
  await inTrx(db, (trx) => writer.flush(trx, height))
}

describe('the set-based metric path', () => {
  test('rows of several blocks give the same log and current tables as add then flush', async () => {
    const next = rng(7)
    for (const height of [5, 6, 9, 12, 40]) {
      const rows = rowsOf(next, 400)
      await viaAdd(a.db, height, rows)
      await inTrx(b.db, (trx) => writeMetricRows(trx, height, rows))
    }
    const expected = await dump(a.db)
    expect(expected.log.length).toBeGreaterThan(50)
    expect(await dump(b.db)).toEqual(expected)
  })

  test('several deltas of one key in one block collapse into one row with the final value', async () => {
    const ref = { kind: 'ACCREDITATION', id: 4, metric: 'accreditations' }
    await inTrx(b.db, (trx) =>
      writeMetricRows(trx, 3, [
        { ref, delta: 1 },
        { ref, delta: 1 },
        { ref, delta: -1 },
        { ref, delta: 5 },
      ])
    )
    expect((await dump(b.db)).log).toEqual([
      { kind: 'ACCREDITATION', id: '4', metric: 'accreditations', height: '3', value: '6' },
    ])
    await inTrx(b.db, (trx) => writeMetricRows(trx, 8, [{ ref, delta: -2 }]))
    expect(await new EntityMetricWriter().read(b.db, ref, 7)).toBe(BigInt(6))
    expect(await new EntityMetricWriter().read(b.db, ref, 8)).toBe(BigInt(4))
  })

  test('a key that nets to zero writes no row, even when its rows fall in different chunks', async () => {
    const ref = { kind: 'GLOBAL', id: 0, metric: 'tu' }
    const filler = Array.from({ length: 6000 }, (_, i) => ({
      ref: { kind: 'CORPORATION', id: i + 1, metric: 'tu' },
      delta: 1,
    }))
    await inTrx(b.db, (trx) => writeMetricRows(trx, 2, [{ ref, delta: 7 }, ...filler, { ref, delta: -7 }]))
    const { log, current } = await dump(b.db)
    expect(log.length).toBe(6000)
    expect(current.find((r: { kind: string }) => r.kind === 'GLOBAL')).toBeUndefined()
  })

  test('the set path and add can be mixed in one block, in either order', async () => {
    const next = rng(11)
    const first = rowsOf(next, 200)
    const second = rowsOf(next, 200)
    await viaAdd(a.db, 4, [...first, ...second])

    // set then add (the applier flushes the writer at the end of the block)
    const writer = new EntityMetricWriter()
    await inTrx(b.db, async (trx) => {
      await writeMetricRows(trx, 4, first)
      for (const r of second) writer.add(r.ref, r.delta)
      await writer.flush(trx, 4)
    })
    const expected = await dump(a.db)
    // a key that nets to zero only across the two paths keeps a row holding 0, which reads the same as no row
    const nonZero = (rows: { value: string }[]) => rows.filter((r) => r.value !== '0')
    const setThenAdd = await dump(b.db)
    expect(nonZero(setThenAdd.log)).toEqual(nonZero(expected.log))
    expect(nonZero(setThenAdd.current)).toEqual(nonZero(expected.current))

    // add then set, on a fresh pair
    await b.db.raw('TRUNCATE entity_metric_changes, entity_metric_current')
    await inTrx(b.db, async (trx) => {
      const w = new EntityMetricWriter()
      for (const r of first) w.add(r.ref, r.delta)
      await w.flush(trx, 4)
      await writeMetricRows(trx, 4, second)
    })
    const addThenSet = await dump(b.db)
    expect(nonZero(addThenSet.log)).toEqual(nonZero(expected.log))
    expect(nonZero(addThenSet.current)).toEqual(nonZero(expected.current))
  })

  test('a SQL source with repeated keys, joined to a table, writes one delta per key', async () => {
    await a.db.raw('CREATE TABLE flips (entry_id int8, ancestor int8, sign int)')
    await a.db.raw('INSERT INTO flips VALUES (1, 10, 1), (2, 10, 1), (3, 10, -1), (4, 11, 1), (5, 11, -1)')
    const written = await inTrx(a.db, (trx) =>
      writeMetricDeltas(trx, 9, {
        sql: `SELECT 'ACCREDITATION'::text, ancestor::int8, 'accreditations'::text, sign::numeric FROM flips WHERE entry_id <> ?`,
        bindings: [5],
      })
    )
    expect(written).toBe(2)
    expect((await dump(a.db)).current).toEqual([
      { kind: 'ACCREDITATION', id: '10', metric: 'accreditations', value: '1' },
      { kind: 'ACCREDITATION', id: '11', metric: 'accreditations', value: '1' },
    ])
  })

  test('it refuses a number that is not a safe integer, as add does', async () => {
    await expect(
      inTrx(b.db, (trx) => writeMetricRows(trx, 1, [{ ref: { kind: 'GLOBAL', id: 0, metric: 'tu' }, delta: 2 ** 60 }]))
    ).rejects.toThrow(RangeError)
  })
})
