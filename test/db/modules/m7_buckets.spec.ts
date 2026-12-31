import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { writeMetricRows } from '../../../src/core/metrics/metric_set'
import { STAT_METRIC_NAMES } from '../../../src/modules/stats/metrics'
import { participationKeyIds } from '../../../src/modules/stats/participation_key'
import { touchAccreditationJoin } from '../../../src/modules/stats/touch'
import { block, insertVersion, ns, ref, rowOf, statsRows } from '../../helper/stats_fixture'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const HOUR = ns('2026-12-15T10:00:00Z')
const DAY = ns('2026-12-15T00:00:00Z')
const MONTH = ns('2026-12-01T00:00:00Z')

const add = (r: ReturnType<typeof ref>, d: number | bigint) => t.metrics.add(r, d)
const G = (metric: string) => ref('GLOBAL', 0, metric)

describe('the bucket writer', () => {
  test('a change makes one row per granularity, with delta equal to cumulative for the first bucket', async () => {
    await block(t, 5, ns('2026-12-15T10:30:15.123456789Z'), () => add(G('corporations'), 3))
    const rows = await statsRows(t.db)
    expect(rows.map((r) => [r.id, r.granularity, r.bucket_ns, r.entity_type, r.entity_id])).toEqual([
      ['1', 'HOUR', HOUR.toString(), 'GLOBAL', '0'],
      ['2', 'DAY', DAY.toString(), 'GLOBAL', '0'],
      ['3', 'MONTH', MONTH.toString(), 'GLOBAL', '0'],
    ])
    for (const r of rows) {
      expect([r.c_corporations, r.d_corporations]).toEqual(['3', '3'])
      expect([r.first_height, r.last_change_height]).toEqual(['5', '5'])
      expect([r.c_tu, r.d_tu]).toEqual(['0', '0'])
    }
  })

  test('every one of the 18 metrics has its columns', async () => {
    await block(t, 1, HOUR, () => {
      for (const [i, m] of STAT_METRIC_NAMES.entries()) add(G(m), i + 1)
    })
    const [row] = await statsRows(t.db)
    for (const [i, m] of STAT_METRIC_NAMES.entries())
      expect([row[`c_${m}`], row[`d_${m}`]]).toEqual([String(i + 1), String(i + 1)])
  })

  test('a block with no change writes no row, and the tick of time alone makes none', async () => {
    await block(t, 1, HOUR)
    await block(t, 2, HOUR + SEC())
    expect(await statsRows(t.db)).toEqual([])
  })

  test('a later change in the same bucket updates the row in place', async () => {
    await block(t, 5, HOUR + SEC(), () => add(G('corporations'), 3))
    await block(t, 9, HOUR + SEC(600), () => add(G('corporations'), 2))
    const rows = await statsRows(t.db)
    expect(rows).toHaveLength(3)
    const hour = rows[0]
    expect([hour.id, hour.first_height, hour.last_change_height, hour.c_corporations, hour.d_corporations]).toEqual([
      '1',
      '5',
      '9',
      '5',
      '5',
    ])
  })

  test('a new bucket has the change since the previous existing bucket of its key', async () => {
    await block(t, 5, ns('2026-12-15T10:30:00Z'), () => add(G('corporations'), 3))
    await block(t, 9, ns('2026-12-15T12:10:00Z'), () => add(G('corporations'), -1))
    const next = await rowOf(t.db, 'HOUR', 'GLOBAL', 0, ns('2026-12-15T12:00:00Z'))
    expect([next?.c_corporations, next?.d_corporations]).toEqual(['2', '-1'])
    const day = await rowOf(t.db, 'DAY', 'GLOBAL', 0, DAY)
    expect([day?.c_corporations, day?.d_corporations]).toEqual(['2', '2'])
    const nextDay = await rowOf(t.db, 'DAY', 'GLOBAL', 0, ns('2026-12-16T00:00:00Z'))
    expect(nextDay).toBeUndefined()
  })

  test('a gap of days leaves no row, and the next bucket reads against the last one that exists', async () => {
    await block(t, 5, ns('2026-12-01T01:00:00Z'), () => add(G('verified'), 4))
    await block(t, 900, ns('2026-12-10T05:00:00Z'), () => add(G('verified'), 1))
    const days = (await statsRows(t.db)).filter((r) => r.granularity === 'DAY')
    expect(days.map((r) => [r.bucket_ns, r.c_verified, r.d_verified])).toEqual([
      [ns('2026-12-01T00:00:00Z').toString(), '4', '4'],
      [ns('2026-12-10T00:00:00Z').toString(), '5', '1'],
    ])
  })

  test('a block exactly on a boundary belongs to the new bucket, one nanosecond before to the old', async () => {
    await block(t, 1, ns('2026-12-31T23:59:59.999999999Z'), () => add(G('issued'), 1))
    await block(t, 2, ns('2027-01-01T00:00:00Z'), () => add(G('issued'), 1))
    const rows = await statsRows(t.db)
    const by = (g: string) => rows.filter((r) => r.granularity === g).map((r) => [r.bucket_ns, r.c_issued, r.d_issued])
    expect(by('HOUR')).toEqual([
      [ns('2026-12-31T23:00:00Z').toString(), '1', '1'],
      [ns('2027-01-01T00:00:00Z').toString(), '2', '1'],
    ])
    expect(by('DAY')).toEqual([
      [ns('2026-12-31T00:00:00Z').toString(), '1', '1'],
      [ns('2027-01-01T00:00:00Z').toString(), '2', '1'],
    ])
    expect(by('MONTH')).toEqual([
      [ns('2026-12-01T00:00:00Z').toString(), '1', '1'],
      [ns('2027-01-01T00:00:00Z').toString(), '2', '1'],
    ])
  })

  test('a leap day and a 31-day month end', async () => {
    await block(t, 1, ns('2028-02-29T23:59:59.5Z'), () => add(G('issued'), 1))
    await block(t, 2, ns('2028-03-01T00:00:00Z'), () => add(G('issued'), 1))
    const months = (await statsRows(t.db)).filter((r) => r.granularity === 'MONTH').map((r) => r.bucket_ns)
    expect(months).toEqual([ns('2028-02-01T00:00:00Z').toString(), ns('2028-03-01T00:00:00Z').toString()])
  })

  test('the ids of the rows of one block follow granularity, entity type and id', async () => {
    await block(t, 1, HOUR, () => {
      add(ref('VERIFIABLE_SERVICE', 2, 'issued'), 1)
      add(ref('ECOSYSTEM', 9, 'issued'), 1)
      add(ref('ECOSYSTEM', 3, 'issued'), 1)
      add(ref('CORPORATION', 1, 'issued'), 1)
      add(G('issued'), 1)
    })
    const rows = await statsRows(t.db)
    expect(rows.map((r) => `${r.id}:${r.granularity}:${r.entity_type}:${r.entity_id}`)).toEqual(
      ['HOUR', 'DAY', 'MONTH'].flatMap((g, i) =>
        ['GLOBAL:0', 'ECOSYSTEM:3', 'ECOSYSTEM:9', 'CORPORATION:1', 'VERIFIABLE_SERVICE:2'].map(
          (e, j) => `${i * 5 + j + 1}:${g}:${e}`
        )
      )
    )
    await block(t, 2, HOUR + SEC(5), () => {
      add(ref('CORPORATION', 7, 'issued'), 1)
      add(ref('CREDENTIAL_SCHEMA', 4, 'issued'), 1)
    })
    const later = (await statsRows(t.db)).filter((r) => Number(r.id) > 15)
    expect(later.map((r) => `${r.id}:${r.granularity}:${r.entity_type}`)).toEqual([
      '16:HOUR:CREDENTIAL_SCHEMA',
      '17:HOUR:CORPORATION',
      '18:DAY:CREDENTIAL_SCHEMA',
      '19:DAY:CORPORATION',
      '20:MONTH:CREDENTIAL_SCHEMA',
      '21:MONTH:CORPORATION',
    ])
  })

  test('two runs of the same blocks give identical tables, ids included', async () => {
    const script = async (db: TestDb) => {
      await block(db, 1, ns('2026-12-15T10:00:00Z'), () => db.metrics.add(G('corporations'), 1))
      await block(db, 2, ns('2026-12-15T10:05:00Z'), () => {
        db.metrics.add(ref('ECOSYSTEM', 2, 'active_schemas'), 2)
        db.metrics.add(G('active_schemas'), 2)
      })
      await block(db, 7, ns('2026-12-16T00:00:00Z'), () => db.metrics.add(G('corporations'), 4))
    }
    const other = await openTestDb()
    try {
      await script(t)
      await script(other)
      expect(await statsRows(t.db)).toEqual(await statsRows(other.db))
    } finally {
      await other.close()
    }
  })

  test('a net-zero change leaves a row with delta zero, once the entity is touched', async () => {
    await block(t, 1, HOUR, () => add(ref('ECOSYSTEM', 3, 'active_ecosystems'), 1))
    await block(t, 2, HOUR + SEC(60), () => {
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), -1)
      add(ref('ECOSYSTEM', 3, 'archived_ecosystems'), 1)
      add(ref('ECOSYSTEM', 3, 'archived_ecosystems'), -1)
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), 1)
      t.metrics.touch(ref('ECOSYSTEM', 3, 'active_ecosystems'))
    })
    const hour = await rowOf(t.db, 'HOUR', 'ECOSYSTEM', 3, HOUR)
    expect([hour?.first_height, hour?.last_change_height, hour?.c_active_ecosystems]).toEqual(['1', '2', '1'])
    expect(await t.db('entity_metric_changes').where({ height: '2' }).count('* as n')).toEqual([{ n: '0' }])
  })

  test('without the touch a net-zero block writes nothing, and a touch alone makes a row at delta zero', async () => {
    await block(t, 1, HOUR, () => {
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), 1)
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), -1)
    })
    expect(await statsRows(t.db)).toEqual([])
    await block(t, 2, HOUR, () => {
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), 1)
      add(ref('ECOSYSTEM', 3, 'active_ecosystems'), -1)
      t.metrics.touch(ref('ECOSYSTEM', 3, 'active_ecosystems'))
    })
    const rows = await statsRows(t.db)
    expect(rows).toHaveLength(3)
    expect(rows.every((r) => r.entity_type === 'ECOSYSTEM' && r.d_active_ecosystems === '0')).toBe(true)
  })

  test('cancelling set-path writes touch the entity too', async () => {
    await block(t, 1, HOUR, async (trx) => {
      await writeMetricRows(trx, 1, [
        { ref: ref('CREDENTIAL_SCHEMA', 6, 'accreditations'), delta: 1 },
        { ref: ref('CREDENTIAL_SCHEMA', 6, 'accreditations'), delta: -1 },
      ])
    })
    const rows = await statsRows(t.db)
    expect(rows.map((r) => [r.granularity, r.entity_type, r.entity_id, r.d_accreditations])).toEqual([
      ['HOUR', 'CREDENTIAL_SCHEMA', '6', '0'],
      ['DAY', 'CREDENTIAL_SCHEMA', '6', '0'],
      ['MONTH', 'CREDENTIAL_SCHEMA', '6', '0'],
    ])
  })

  test('decimals are integers of 10^-18 and deltas can be negative', async () => {
    const big = BigInt(10) ** BigInt(30)
    await block(t, 1, HOUR, () => add(G('network_slashed_tu'), big))
    await block(t, 2, ns('2026-12-15T11:00:00Z'), () => add(G('network_slashed_tu'), -BigInt(3)))
    const next = await rowOf(t.db, 'HOUR', 'GLOBAL', 0, ns('2026-12-15T11:00:00Z'))
    expect([next?.c_network_slashed_tu, next?.d_network_slashed_tu]).toEqual([(big - BigInt(3)).toString(), '-3'])
  })
})

describe('accreditation entries read the participation through the key', () => {
  const key = { vsId: 7, schemaId: 3, role: 'ISSUER' }
  const entry = (id: number, from: number, extra: Record<string, unknown> = {}) =>
    insertVersion(t.db, 'accreditation_v', id, from, {
      vs_id: 7,
      schema_id: 3,
      role: 'ISSUER',
      onboarding_state: 'VALIDATED',
      ...extra,
    })

  test('a change on the key makes a row for every entry of the key, deleted ones included', async () => {
    await entry(10, 1)
    await entry(11, 1)
    await entry(12, 1, { deleted: true })
    await entry(13, 1, { vs_id: 8 })
    await block(t, 4, HOUR, async (trx) => {
      const [id] = [...(await participationKeyIds(trx, [key])).values()]
      add(ref('PARTICIPATION_KEY', id, 'tu'), 500)
      add(ref('PARTICIPATION_KEY', id, 'ecosystem_slash_events'), 1)
    })
    const rows = (await statsRows(t.db)).filter((r) => r.granularity === 'HOUR')
    expect(rows.map((r) => [r.entity_type, r.entity_id, r.key_id, r.c_tu, r.d_tu, r.c_ecosystem_slash_events])).toEqual(
      [
        ['ACCREDITATION', '10', '1', '500', '500', '1'],
        ['ACCREDITATION', '11', '1', '500', '500', '1'],
        ['ACCREDITATION', '12', '1', '500', '500', '1'],
      ]
    )
  })

  test('an entry created later gets the whole value of the key as its first delta, and none while the key is empty', async () => {
    await entry(10, 1)
    await block(t, 4, HOUR, async (trx) => {
      const [id] = [...(await participationKeyIds(trx, [key])).values()]
      add(ref('PARTICIPATION_KEY', id, 'tu'), 500)
    })
    await entry(14, 6)
    await entry(15, 6, { vs_id: 9 })
    await block(t, 6, HOUR + SEC(100), async (trx) => {
      await participationKeyIds(trx, [{ vsId: 9, schemaId: 3, role: 'ISSUER' }])
      touchAccreditationJoin(t.metrics, 14)
      touchAccreditationJoin(t.metrics, 15)
    })
    const late = await rowOf(t.db, 'HOUR', 'ACCREDITATION', 14, HOUR)
    expect([late?.first_height, late?.c_tu, late?.d_tu]).toEqual(['6', '500', '500'])
    expect(await rowOf(t.db, 'HOUR', 'ACCREDITATION', 15, HOUR)).toBeUndefined()
  })

  test('a change of an entry that adds no metric and has no mark makes no row', async () => {
    await entry(10, 1)
    await block(t, 4, HOUR, async (trx) => {
      const [id] = [...(await participationKeyIds(trx, [key])).values()]
      add(ref('PARTICIPATION_KEY', id, 'tu'), 500)
    })
    await t.db('accreditation_v').where({ entry_id: '10', valid_from: '1' }).update({ valid_to: '6' })
    await entry(10, 6)
    await block(t, 6, HOUR + SEC(100))
    expect((await rowOf(t.db, 'HOUR', 'ACCREDITATION', 10, HOUR))?.last_change_height).toBe('4')
  })

  test('the entry counters are its own keys', async () => {
    await entry(10, 1)
    await block(t, 3, HOUR, () => add(ref('ACCREDITATION', 10, 'accreditations'), 2))
    const row = await rowOf(t.db, 'HOUR', 'ACCREDITATION', 10, HOUR)
    expect([row?.c_accreditations, row?.c_tu]).toEqual(['2', '0'])
  })
})

function SEC(n = 1): bigint {
  return BigInt(n) * BigInt(1_000_000_000)
}
