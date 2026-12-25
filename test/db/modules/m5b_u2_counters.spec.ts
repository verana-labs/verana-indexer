import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { EntityMetricWriter } from '../../../src/core/metrics/metric_writer'
import { insertSeedClosure } from '../../../src/modules/ac/closure'
import {
  addChild,
  counterBody,
  countersTick,
  participationCountTargets,
  readMetrics,
  roleMetric,
  syncAccreditationCounters,
} from '../../../src/modules/ac/derived/u2_counters'
import { type NewShadowRow, upsertShadowRows } from '../../helper/m5b_shadow'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

// 1 <- 2 (issuer grantor) <- 3 (issuer); 4 is a root of another schema
const rows = (active: number[]): NewShadowRow[] => {
  const base: [number, number | null, string, number, number][] = [
    [1, null, 'ECOSYSTEM', 1, 1],
    [2, 1, 'ISSUER_GRANTOR', 2, 2],
    [3, 2, 'ISSUER', 3, 2],
    [4, null, 'ECOSYSTEM', 4, 3],
  ]
  return base.map(([id, validator, role, vs, corp]) => ({
    entry_id: id,
    vs_id: vs,
    schema_id: id === 4 ? 2 : 1,
    role,
    ecosystem_id: id === 4 ? 2 : 1,
    corporation_id: corp,
    validator_accreditation_id: validator,
    shadow_active: active.includes(id),
  }))
}

const seed = async (active: number[]): Promise<void> => {
  const nodes = rows(active)
  await t.db.transaction(async (trx) => {
    await upsertShadowRows(trx, nodes)
    await insertSeedClosure(
      trx,
      nodes.map((n) => ({ id: n.entry_id, validatorId: n.validator_accreditation_id }))
    )
  })
}

const flip = async (height: number, on: number[], off: number[]): Promise<number> => {
  await t.db('accreditation_shadow').whereIn('entry_id', on).update({ shadow_active: true })
  await t.db('accreditation_shadow').whereIn('entry_id', off).update({ shadow_active: false })
  return t.db.transaction((trx) => syncAccreditationCounters(trx, height))
}

const metrics = async (kind: string, id: number, names: string[], height = 1000, head = true) =>
  (await readMetrics(t.db, { kind, ids: [id], metrics: names }, height, head)).get(id) as Map<string, bigint>

describe('C2 the accreditation counters follow the shadow', () => {
  test('an entry that becomes active counts for itself above, in the schema, the ecosystem and the corporation', async () => {
    await seed([])
    expect(await flip(10, [3], [])).toBe(1)
    expect([...(await metrics('ACCREDITATION', 2, ['accreditations', 'accreditations_issuer']))]).toEqual([
      ['accreditations', 1n],
      ['accreditations_issuer', 1n],
    ])
    expect((await metrics('ACCREDITATION', 1, ['accreditations_issuer'])).get('accreditations_issuer')).toBe(1n)
    expect((await metrics('CREDENTIAL_SCHEMA', 1, ['accreditations'])).get('accreditations')).toBe(1n)
    expect((await metrics('ECOSYSTEM', 1, ['accreditations'])).get('accreditations')).toBe(1n)
    expect((await metrics('CORPORATION', 2, ['accreditations'])).get('accreditations')).toBe(1n)
    expect((await metrics('CORPORATION', 1, ['accreditations'])).get('accreditations')).toBe(0n)
    expect((await metrics('ACCREDITATION', 3, ['accreditations'])).get('accreditations')).toBe(0n)
  })

  test('an entry that stops being active takes its counts back, one log row per key at that block', async () => {
    await seed([2, 3])
    await t.db.transaction((trx) => syncAccreditationCounters(trx, 5))
    expect(await flip(9, [], [3])).toBe(1)
    expect((await metrics('ACCREDITATION', 1, ['accreditations'])).get('accreditations')).toBe(1n)
    expect((await metrics('ACCREDITATION', 2, ['accreditations'])).get('accreditations')).toBe(0n)
    const at5 = await metrics('ACCREDITATION', 2, ['accreditations'], 5, false)
    expect(at5.get('accreditations')).toBe(1n)
    const log = await t
      .db('entity_metric_changes')
      .where({ kind: 'ACCREDITATION', id: '2', metric: 'accreditations' })
      .orderBy('height')
    expect(log.map((r) => [String(r.height), String(r.value)])).toEqual([
      ['5', '1'],
      ['9', '0'],
    ])
  })

  test('a block with no flip writes nothing and costs no update', async () => {
    await seed([2])
    await t.db.transaction((trx) => syncAccreditationCounters(trx, 5))
    const before = (await t.db('entity_metric_changes').count('* as n').first()) as { n: string }
    expect(await t.db.transaction((trx) => syncAccreditationCounters(trx, 6))).toBe(0)
    const after = (await t.db('entity_metric_changes').count('* as n').first()) as { n: string }
    expect(after.n).toBe(before.n)
  })

  test('a flip on and back off inside one block writes no row', async () => {
    await seed([])
    await t.db.transaction(async (trx) => {
      await trx('accreditation_shadow').where({ entry_id: 3 }).update({ shadow_active: true })
      await syncAccreditationCounters(trx, 7)
      await trx('accreditation_shadow').where({ entry_id: 3 }).update({ shadow_active: false })
      await syncAccreditationCounters(trx, 7)
    })
    const log = await t.db('entity_metric_changes').where('metric', 'like', 'accreditations%')
    expect(log.filter((r) => String(r.height) === '7').every((r) => String(r.value) === '0')).toBe(true)
    expect((await metrics('GLOBAL', 0, ['accreditations'])).get('accreditations')).toBe(0n)
  })

  test('counted follows shadow_active after the sync', async () => {
    await seed([1, 4])
    await t.db.transaction((trx) => syncAccreditationCounters(trx, 3))
    const counted = await t.db('accreditation_shadow').orderBy('entry_id').select('entry_id', 'counted')
    expect(counted.map((r) => [Number(r.entry_id), r.counted])).toEqual([
      [1, true],
      [2, false],
      [3, false],
      [4, true],
    ])
  })

  test('the tick is due at every block and runs the sync', async () => {
    await seed([3])
    expect(await countersTick.nextDue(t.db as never)).toBe(0n)
    expect((await metrics('GLOBAL', 0, ['accreditations'])).get('accreditations')).toBe(0n)
    await t.db.transaction((trx) => countersTick.run({ trx } as never, 4, 0n, 0n))
    expect((await metrics('GLOBAL', 0, ['accreditations'])).get('accreditations')).toBe(1n)
  })
})

describe('C3 children and participation counts', () => {
  test('a child adds to its validator by total and by role, and a removal takes it back', async () => {
    const ctx = { metrics: new EntityMetricWriter() }
    addChild(ctx, 2, 'ISSUER', 1)
    addChild(ctx, 2, 'ISSUER', 1)
    addChild(ctx, 2, 'HOLDER', 1)
    addChild(ctx, 2, 'ISSUER', -1)
    await t.db.transaction((trx) => ctx.metrics.flush(trx, 8))
    const m = await metrics('ACCREDITATION', 2, ['children', 'children_issuer', 'children_holder'])
    expect([m.get('children'), m.get('children_issuer'), m.get('children_holder')]).toEqual([2n, 1n, 1n])
  })

  test('an entry with no validator adds nothing', async () => {
    const ctx = { metrics: new EntityMetricWriter() }
    addChild(ctx, null, 'ISSUER', 1)
    addChild(ctx, 3, 'ECOSYSTEM', 1)
    await t.db.transaction((trx) => ctx.metrics.flush(trx, 8))
    expect(await t.db('entity_metric_changes').count('* as n').first()).toEqual({ n: '0' })
  })

  test('role metric names are lower case', () => {
    expect(roleMetric('participations', 'VERIFIER_GRANTOR')).toBe('participations_verifier_grantor')
    expect(roleMetric('children', 'ECOSYSTEM')).toBe('children_ecosystem')
  })

  test('participation counts go to the schema, its ecosystem and the vs corporation', () => {
    expect(participationCountTargets(2, 5, { vsId: 7, schemaId: 3, role: 'ISSUER' })).toEqual([
      { kind: 'CREDENTIAL_SCHEMA', id: 3 },
      { kind: 'ECOSYSTEM', id: 2 },
      { kind: 'CORPORATION', id: 5 },
      { kind: 'VERIFIABLE_SERVICE', id: 7 },
      { kind: 'GLOBAL', id: 0 },
    ])
  })
})

describe('C4 the body of counters', () => {
  test('counters are numbers and tu is a decimal string with 18 digits', () => {
    const values = new Map<string, bigint>([
      ['accreditations', 3n],
      ['tu', 1500000000000000000n],
      ['ecosystem_slash_events', 2n],
    ])
    expect(counterBody(values, ['accreditations', 'tu', 'ecosystem_slash_events'])).toEqual({
      accreditations: 3,
      tu: '1.500000000000000000',
      ecosystem_slash_events: 2,
    })
  })

  test('a missing metric is 0', () => {
    expect(counterBody(new Map(), ['accreditations', 'tu'])).toEqual({
      accreditations: 0,
      tu: '0.000000000000000000',
    })
  })
})
