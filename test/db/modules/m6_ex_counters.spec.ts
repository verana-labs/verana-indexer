import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { countersAt, whereCounters } from '../../../src/api/exchange/counters'
import { writeExchangeCounters } from '../../../src/modules/ex/counters'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const flushAt = (height: number) => t.db.transaction((trx) => t.metrics.flush(trx, height))

const count = (issuance: boolean, over: Partial<Parameters<typeof writeExchangeCounters>[1]> = {}) =>
  writeExchangeCounters(t, {
    issuance,
    ecosystemId: 1,
    schemaId: 3,
    corporationId: 4,
    entryId: 7,
    accreditationId: 9,
    ...over,
  })

describe('exchange counters', () => {
  test('an issuance adds to issued and a presentation to verified, in every scope', async () => {
    count(true)
    count(false, { accreditationId: 10 })
    await flushAt(10)
    const rows = await t.db('entity_metric_current').orderBy(['kind', 'id', 'metric'])
    expect(rows.map((r) => `${r.kind}/${r.id}/${r.metric}=${r.value}`)).toEqual([
      'ACCREDITATION/9/issued=1',
      'ACCREDITATION/10/verified=1',
      'CORPORATION/4/issued=1',
      'CORPORATION/4/verified=1',
      'CREDENTIAL_SCHEMA/3/issued=1',
      'CREDENTIAL_SCHEMA/3/verified=1',
      'ECOSYSTEM/1/issued=1',
      'ECOSYSTEM/1/verified=1',
      'GLOBAL/0/issued=1',
      'GLOBAL/0/verified=1',
      'VERIFIABLE_SERVICE/7/issued=1',
      'VERIFIABLE_SERVICE/7/verified=1',
    ])
  })

  test('an event that names no accreditation counts nowhere on an accreditation', async () => {
    count(true, { accreditationId: null })
    await flushAt(10)
    expect(await t.db('entity_metric_current').where('kind', 'ACCREDITATION')).toEqual([])
  })

  test('the reader gives the counters of a block and 0 for an untouched id', async () => {
    count(true)
    await flushAt(10)
    count(true)
    count(false)
    await flushAt(20)
    const at = async (h: number) => countersAt(t.db, 'CREDENTIAL_SCHEMA', [3, 8], h)
    expect(Object.fromEntries(await at(9))).toEqual({
      '3': { issued: 0, verified: 0 },
      '8': { issued: 0, verified: 0 },
    })
    expect((await at(10)).get('3')).toEqual({ issued: 1, verified: 0 })
    expect((await at(25)).get('3')).toEqual({ issued: 2, verified: 1 })
    expect((await at(25)).get('8')).toEqual({ issued: 0, verified: 0 })
  })

  test('the bounds keep counters from the minimum on and below the maximum, and a row with no counter is 0', async () => {
    for (let i = 0; i < 3; i++) count(true, { schemaId: 3 })
    count(true, { schemaId: 4 })
    await flushAt(10)
    const ids = async (params: Record<string, unknown>, height = 10): Promise<number[]> => {
      const rows = await t.db
        .from(t.db.raw('(select generate_series(1, 5) as id) as v'))
        .modify((b) => whereCounters(b, 'CREDENTIAL_SCHEMA', 'v.id', height, params))
        .select('v.id')
        .orderBy('v.id')
      return rows.map((r: { id: number }) => Number(r.id))
    }
    expect(await ids({ min_issued: 1n })).toEqual([3, 4])
    expect(await ids({ min_issued: 2n })).toEqual([3])
    expect(await ids({ max_issued: 1n })).toEqual([1, 2, 5])
    expect(await ids({ min_issued: 1n, max_issued: 3n })).toEqual([4])
    expect(await ids({ max_verified: 1n })).toEqual([1, 2, 3, 4, 5])
    expect(await ids({ min_issued: 1n }, 9)).toEqual([])
  })
})
