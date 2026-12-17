import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { openTestDb, type TestDb } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})

afterEach(async () => {
  await t.close()
})

const ref = (id: number, metric = 'children') => ({ kind: 'ECOSYSTEM', id, metric })

async function flushAt(height: number) {
  await t.db.transaction((trx) => t.metrics.flush(trx, height))
}

describe('metric log (R143, R144, R147)', () => {
  test('a key with no row reads 0', async () => {
    expect(await t.metrics.read(t.db, ref(1), 100)).toBe(0n)
  })

  test('several deltas of a block collapse into one row holding previous plus the sum', async () => {
    t.metrics.add(ref(1), 1)
    t.metrics.add(ref(1), 1)
    t.metrics.add(ref(1), -1)
    await flushAt(10)
    t.metrics.add(ref(1), 5n)
    await flushAt(12)

    const stored = await t.db('entity_metric_changes').orderBy('height')
    expect(stored.map((r) => [r.height, r.value])).toEqual([
      ['10', '1'],
      ['12', '6'],
    ])
  })

  test('deltas that net to zero write no row and no current value', async () => {
    t.metrics.add(ref(1), 1)
    t.metrics.add(ref(1), -1)
    t.metrics.add(ref(2), 0)
    t.metrics.add(ref(3), 2)
    await flushAt(10)
    expect((await t.db('entity_metric_changes')).map((r) => r.id)).toEqual(['3'])
    expect((await t.db('entity_metric_current')).map((r) => r.id)).toEqual(['3'])
  })

  test('read returns the latest row at or below the height', async () => {
    t.metrics.add(ref(1), 3)
    await flushAt(10)
    t.metrics.add(ref(1), 4)
    await flushAt(20)

    const at = (h: number) => t.metrics.read(t.db, ref(1), h)
    expect([await at(9), await at(10), await at(19), await at(20), await at(99)]).toEqual([0n, 3n, 3n, 7n, 7n])
  })

  test('keys are independent by kind, id and metric', async () => {
    t.metrics.add(ref(1), 1)
    t.metrics.add(ref(2), 2)
    t.metrics.add(ref(1, 'issued'), 3)
    t.metrics.add({ kind: 'GLOBAL', id: 1, metric: 'children' }, 4)
    await flushAt(10)

    expect(await t.metrics.read(t.db, ref(1), 10)).toBe(1n)
    expect(await t.metrics.read(t.db, ref(2), 10)).toBe(2n)
    expect(await t.metrics.read(t.db, ref(1, 'issued'), 10)).toBe(3n)
    expect(await t.metrics.read(t.db, { kind: 'GLOBAL', id: 1, metric: 'children' }, 10)).toBe(4n)
  })

  test('values past 2^53 stay exact', async () => {
    t.metrics.add(ref(1), 9007199254740993n)
    await flushAt(10)
    t.metrics.add(ref(1), 7n)
    await flushAt(11)
    expect(await t.metrics.read(t.db, ref(1), 11)).toBe(9007199254741000n)
  })

  test('a negative total is kept', async () => {
    t.metrics.add(ref(1), -2)
    await flushAt(10)
    expect(await t.metrics.read(t.db, ref(1), 10)).toBe(-2n)
  })

  test('the current table mirrors the latest value', async () => {
    t.metrics.add(ref(1), 3)
    await flushAt(10)
    t.metrics.add(ref(1), 4)
    await flushAt(20)
    expect(await t.db('entity_metric_current')).toMatchObject([
      { kind: 'ECOSYSTEM', id: '1', metric: 'children', value: '7' },
    ])
  })

  test('a second flush at the same height adds to the row of that height', async () => {
    t.metrics.add(ref(1), 3)
    await flushAt(10)
    t.metrics.add(ref(1), 4)
    await flushAt(10)
    expect(await t.metrics.read(t.db, ref(1), 10)).toBe(7n)
    expect(await t.db('entity_metric_changes')).toHaveLength(1)
  })

  test('flush clears the pending deltas, reset drops them', async () => {
    t.metrics.add(ref(1), 3)
    t.metrics.reset()
    await flushAt(10)
    expect(await t.db('entity_metric_changes')).toHaveLength(0)
    t.metrics.add(ref(1), 3)
    await flushAt(11)
    await flushAt(12)
    expect(await t.db('entity_metric_changes')).toHaveLength(1)
  })

  test('metric names with quotes and commas round trip', async () => {
    const odd = { kind: 'K"1', id: 1, metric: 'a,b\\c' }
    t.metrics.add(odd, 2)
    await flushAt(10)
    expect(await t.metrics.read(t.db, odd, 10)).toBe(2n)
  })

  test('many keys flush in one batch', async () => {
    for (let id = 1; id <= 12000; id++) t.metrics.add(ref(id), id)
    await flushAt(10)
    expect(await t.metrics.read(t.db, ref(11999), 10)).toBe(11999n)
    expect((await t.db('entity_metric_changes').count({ n: '*' }))[0].n).toBe('12000')
  })

  test('a rolled back flush leaves no row', async () => {
    t.metrics.add(ref(1), 3)
    await expect(
      t.db.transaction(async (trx) => {
        await t.metrics.flush(trx, 10)
        throw new Error('boom')
      })
    ).rejects.toThrow('boom')
    expect(await t.metrics.read(t.db, ref(1), 10)).toBe(0n)
  })
})
