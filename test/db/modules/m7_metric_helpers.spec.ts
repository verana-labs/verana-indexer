import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { BlockCtx, SeedCtx, SeedRecord, Trx } from '../../../src/core/types'
import {
  addCorporationCreated,
  addEcosystemCreated,
  addNetworkRepay,
  addNetworkSlash,
  addSchemaCreated,
  addVerifiableServiceRegistered,
  moveEcosystem,
  moveSchema,
  repriceFiat,
} from '../../../src/modules/stats/m7_metrics'
import { seedStatsMetrics } from '../../../src/modules/stats/seed'
import {
  addEcosystemRepaidTu,
  addEcosystemSlashedTu,
  addParticipationTu,
  addSlashEvent,
} from '../../../src/modules/stats/walk'
import { block, insertVersion, ns, rowOf, statsRows } from '../../helper/stats_fixture'
import { keysOutsideSpec } from '../../helper/stats_keys'
import { oracleDifferences } from '../../helper/stats_oracle'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const mc = () => ({ metrics: t.metrics })
const E18 = BigInt(10) ** BigInt(18)
const H0 = ns('2026-12-15T10:00:00Z')
const at = (n: number): bigint => H0 + BigInt(n) * BigInt(60_000_000_000)

const current = async (kind: string, id: number, metric: string): Promise<string> => {
  const row = (await t
    .db('entity_metric_current')
    .where({ kind, id: String(id), metric })
    .first('value')) as { value: string } | undefined
  return row ? String(row.value) : '0'
}

const ctxOf = (trx: Trx, height: number): Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'> =>
  ({ trx, store: t.store, block: { height }, metrics: t.metrics }) as never

const entity = (table: string, id: number, from: number, values: Record<string, unknown> = {}) =>
  insertVersion(t.db, `${table}_v`, id, from, table === 'participation_trust_deposit' ? values : { id, ...values })

const peg = (height: number, value: string) =>
  t.db('td_epoch_state').insert({
    height: String(height),
    time_ns: String(at(height)),
    kind: height === 1 ? 'GENESIS' : 'CLOSE',
    peg: value,
    gas: '0',
    epoch_origin: '0',
    last_closed_epoch: null,
    peg_epoch: null,
    peg_height: String(height),
    peg_time_ns: String(at(height)),
  })

describe('the helpers of the metrics the statistics own', () => {
  test('a corporation created without an identifier counts no service entry', async () => {
    await block(t, 1, at(0), async () => addCorporationCreated(mc(), false))
    expect(await current('GLOBAL', 0, 'verifiable_services')).toBe('0')
    await block(t, 2, at(1), async () => addCorporationCreated(mc(), true))
    expect(await current('GLOBAL', 0, 'verifiable_services')).toBe('1')
  })

  test('every written key is in the spec table, and the covered metrics equal the entity state at every block', async () => {
    await peg(1, '2.000000000000000000')
    // 1: two corporations, each with its own service entry, and a third entry; an ecosystem, two schemas
    await block(t, 1, at(0), async () => {
      await entity('corporation', 1, 1)
      await entity('corporation', 2, 1)
      await entity('verifiable_service', 1, 1, { corporation_id: 1 })
      await entity('verifiable_service', 2, 1, { corporation_id: 2 })
      await entity('verifiable_service', 3, 1, { corporation_id: 1 })
      await entity('ecosystem', 1, 1, { archived: false })
      await entity('credential_schema', 1, 1, { ecosystem_id: 1, archived: false })
      await entity('credential_schema', 2, 1, { ecosystem_id: 1, archived: false })
      addCorporationCreated(mc(), true)
      addCorporationCreated(mc(), true)
      addVerifiableServiceRegistered(mc())
      addEcosystemCreated(mc(), 1)
      addSchemaCreated(mc(), 1, 1)
      addSchemaCreated(mc(), 2, 1)
    })
    // 2: a schema is archived, the ecosystem too
    await block(t, 2, at(1), async () => {
      await t.db('credential_schema_v').where({ entry_id: '2' }).update({ valid_to: '2' })
      await entity('credential_schema', 2, 2, { ecosystem_id: 1, archived: true })
      await t.db('ecosystem_v').where({ entry_id: '1' }).update({ valid_to: '2' })
      await entity('ecosystem', 1, 2, { archived: true })
      moveSchema(mc(), 2, 1, true)
      moveEcosystem(mc(), 1, true)
    })
    // 3: a participation of entry 3 in schema 1 gets 5 tu
    const ref = { vsId: 3, schemaId: 1, role: 'ISSUER' }
    await block(t, 3, at(2), async (trx) => {
      await entity('participation_trust_deposit', 1, 3, {
        vs_id: 3,
        schema_id: 1,
        role: 'ISSUER',
        tu: '5.000000000000000000',
      })
      t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'participations' }, 1)
      for (const [kind, id] of [
        ['ECOSYSTEM', 1],
        ['CREDENTIAL_SCHEMA', 1],
        ['CORPORATION', 1],
        ['VERIFIABLE_SERVICE', 3],
      ] as const) {
        t.metrics.add({ kind, id, metric: 'participations' }, 1)
        t.metrics.add({ kind, id, metric: 'participations_issuer' }, 1)
      }
      t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'participations_issuer' }, 1)
      await addParticipationTu(ctxOf(trx, 3), ref, BigInt(5) * E18)
    })
    // 4: a slash of 2, a repay of 1 on the participation; a network slash and a repay on corporation 2
    await block(t, 4, at(3), async (trx) => {
      await t.db('participation_trust_deposit_v').where({ entry_id: '1' }).update({ valid_to: '4' })
      await entity('participation_trust_deposit', 1, 4, {
        vs_id: 3,
        schema_id: 1,
        role: 'ISSUER',
        tu: '4.000000000000000000',
      })
      await addParticipationTu(ctxOf(trx, 4), ref, -BigInt(2) * E18)
      await addEcosystemSlashedTu(ctxOf(trx, 4), ref, BigInt(2) * E18)
      await addParticipationTu(ctxOf(trx, 4), ref, BigInt(1) * E18)
      await addEcosystemRepaidTu(ctxOf(trx, 4), ref, BigInt(1) * E18)
      await addSlashEvent(ctxOf(trx, 4), ref)
      addNetworkSlash(mc(), 2, BigInt(7) * E18)
      addNetworkRepay(mc(), 2, BigInt(3) * E18)
      const sanction = (id: number, kind: string, values: Record<string, unknown>) =>
        t.db('td_sanction').insert({ id, kind, origin: 'TX', height: 4, time_ns: 0, ...values })
      const part = { vs_id: 3, schema_id: 1, role: 'ISSUER', corporation_id: 1 }
      await sanction(1, 'ECOSYSTEM_SLASH', { ...part, tu_amount: '2.000000000000000000' })
      await sanction(2, 'REPAYMENT', { ...part, debt_tu: '1.000000000000000000' })
      await sanction(3, 'NETWORK_SLASH', { corporation_id: 2, tu_amount: '7.000000000000000000' })
      await sanction(4, 'REPAYMENT', { corporation_id: 2, debt_tu: '3.000000000000000000' })
    })
    // 5: the peg moves with no change of tu
    await block(t, 5, at(4), async () => {
      await peg(5, '3.500000000000000000')
      repriceFiat(mc())
    })
    // 6: a close that leaves the product as it is writes nothing
    await block(t, 6, at(5), async () => {
      await peg(6, '3.500000000000000000')
      repriceFiat(mc())
    })

    expect(await keysOutsideSpec(t.db)).toEqual([])
    for (let h = 1; h <= 6; h++) expect([h, await oracleDifferences(t.db, h)]).toEqual([h, []])

    expect(await current('GLOBAL', 0, 'corporations')).toBe('2')
    expect(await current('GLOBAL', 0, 'verifiable_services')).toBe('3')
    expect(await current('GLOBAL', 0, 'archived_ecosystems')).toBe('1')
    expect(await current('GLOBAL', 0, 'active_ecosystems')).toBe('0')
    expect(await current('ECOSYSTEM', 1, 'active_schemas')).toBe('1')
    expect(await current('ECOSYSTEM', 1, 'archived_schemas')).toBe('1')
    expect(await current('GLOBAL', 0, 'tu')).toBe((BigInt(4) * E18).toString())
    expect(await current('GLOBAL', 0, 'fiat_value')).toBe((BigInt(14) * E18).toString())
    expect(await current('GLOBAL', 0, 'network_slash_events')).toBe('1')
    expect(await current('CORPORATION', 2, 'network_slashed_tu')).toBe((BigInt(7) * E18).toString())
    expect(await current('CORPORATION', 2, 'network_repaid_tu')).toBe((BigInt(3) * E18).toString())
    expect(await current('ECOSYSTEM', 1, 'network_slashed_tu')).toBe('0')
    expect(await current('VERIFIABLE_SERVICE', 3, 'ecosystem_slashed_tu')).toBe((BigInt(2) * E18).toString())
    expect(await current('CORPORATION', 1, 'ecosystem_repaid_tu')).toBe((BigInt(1) * E18).toString())

    // the network fiat value has a row for the bucket of the repricing block, and none for the unchanged product
    const rows = await statsRows(t.db)
    const globalHour = rows.find((r) => r.granularity === 'HOUR' && r.entity_type === 'GLOBAL') as (typeof rows)[number]
    expect([globalHour.first_height, globalHour.last_change_height]).toEqual(['1', '5'])
    expect(globalHour.c_fiat_value).toBe((BigInt(14) * E18).toString())
    expect(
      await t
        .db('entity_metric_changes')
        .where({ kind: 'GLOBAL', metric: 'fiat_value' })
        .orderBy('height')
        .select('height', 'value')
    ).toEqual([
      { height: '3', value: (BigInt(10) * E18).toString() },
      { height: '4', value: (BigInt(8) * E18).toString() },
      { height: '5', value: (BigInt(14) * E18).toString() },
    ])
  })

  test('the closed-world check names every key outside the spec table', async () => {
    await block(t, 1, at(0), () => {
      t.metrics.add({ kind: 'ACCREDITATION', id: 1, metric: 'tu' }, 1)
      t.metrics.add({ kind: 'ECOSYSTEM', id: 1, metric: 'network_slashed_tu' }, 1)
      t.metrics.add({ kind: 'GLOBAL', id: 4, metric: 'issued' }, 1)
      t.metrics.add({ kind: 'CORPORATION', id: 1, metric: 'fiat_value' }, 1)
      t.metrics.add({ kind: 'GLOBAL', id: 0, metric: 'issued' }, 1)
    })
    expect((await keysOutsideSpec(t.db)).filter((l) => l.startsWith('entity_metric_changes')).sort()).toEqual([
      'entity_metric_changes: ACCREDITATION/tu',
      'entity_metric_changes: CORPORATION/fiat_value',
      'entity_metric_changes: ECOSYSTEM/network_slashed_tu',
      'entity_metric_changes: GLOBAL/issued with an id',
    ])
  })

  test('an archive and an unarchive in one block cancel in the log and still make a row of delta zero', async () => {
    await block(t, 1, at(0), () => addEcosystemCreated(mc(), 4))
    await block(t, 2, at(1), () => {
      moveEcosystem(mc(), 4, true)
      moveEcosystem(mc(), 4, false)
    })
    expect(await t.db('entity_metric_changes').where({ height: '2' }).count('* as n')).toEqual([{ n: '0' }])
    const row = await rowOf(t.db, 'HOUR', 'ECOSYSTEM', 4, H0)
    expect([row?.last_change_height, row?.c_active_ecosystems, row?.d_active_ecosystems]).toEqual(['2', '1', '1'])
  })

  test('a slash and a repay of equal amounts leave a row on every scope of the participation', async () => {
    await entity('verifiable_service', 3, 1, { corporation_id: 1 })
    await entity('credential_schema', 1, 1, { ecosystem_id: 1 })
    const ref = { vsId: 3, schemaId: 1, role: 'ISSUER' }
    await block(t, 2, at(0), async (trx) => {
      await addParticipationTu(ctxOf(trx, 2), ref, BigInt(1))
    })
    await block(t, 3, at(1), async (trx) => {
      await addParticipationTu(ctxOf(trx, 3), ref, -BigInt(1))
      await addParticipationTu(ctxOf(trx, 3), ref, BigInt(1))
    })
    const row = await rowOf(t.db, 'HOUR', 'VERIFIABLE_SERVICE', 3, H0)
    expect([row?.last_change_height, row?.c_tu, row?.d_tu]).toEqual(['3', '1', '1'])
  })

  test('the helpers add nothing for a zero amount and call no scope outside their table', async () => {
    await block(t, 1, at(0), () => {
      addNetworkRepay(mc(), 9, BigInt(0))
      addNetworkSlash(mc(), 9, BigInt(0))
    })
    const keys = (await t.db('entity_metric_changes').select('kind', 'metric').orderBy(['kind', 'metric'])) as {
      kind: string
      metric: string
    }[]
    expect(keys).toEqual([
      { kind: 'CORPORATION', metric: 'network_slash_events' },
      { kind: 'GLOBAL', metric: 'network_slash_events' },
    ])
  })
})

describe('the seeds of the count metrics', () => {
  const seedCtx = (trx: Trx, initialHeight: number, records: Record<string, SeedRecord[]>): SeedCtx =>
    ({
      trx,
      genesis: { chainId: 'c', initialHeight, genesisTimeNs: at(0), kind: 'FIRST', vprId: '1' },
      store: t.store,
      items: t.items,
      metrics: t.metrics,
      log: { debug() {}, info() {}, warn() {}, error() {} },
      seeded: (type: string) => records[type] ?? [],
    }) as never

  const rec = (entityType: string, key: number, fields: Record<string, unknown> = {}): SeedRecord => ({
    entityType,
    key: String(key),
    fields: { id: key, ...fields },
  })

  const seeds = {
    CORPORATION: [rec('CORPORATION', 1), rec('CORPORATION', 2)],
    VERIFIABLE_SERVICE: [rec('VERIFIABLE_SERVICE', 1), rec('VERIFIABLE_SERVICE', 2), rec('VERIFIABLE_SERVICE', 3)],
    ECOSYSTEM: [rec('ECOSYSTEM', 1, { archived: false }), rec('ECOSYSTEM', 2, { archived: true })],
    CREDENTIAL_SCHEMA: [
      rec('CREDENTIAL_SCHEMA', 1, { ecosystem_id: 1, archived: false }),
      rec('CREDENTIAL_SCHEMA', 2, { ecosystem_id: 2, archived: true }),
      rec('CREDENTIAL_SCHEMA', 3, { ecosystem_id: 2, archived: false }),
    ],
  }

  test('a first genesis counts every record at the initial height, archived ones as archived', async () => {
    await block(t, 1, at(0), (trx) => seedStatsMetrics({}, seedCtx(trx, 1, seeds)))
    expect(await current('GLOBAL', 0, 'corporations')).toBe('2')
    expect(await current('GLOBAL', 0, 'verifiable_services')).toBe('3')
    expect(await current('GLOBAL', 0, 'active_ecosystems')).toBe('1')
    expect(await current('GLOBAL', 0, 'archived_ecosystems')).toBe('1')
    expect(await current('ECOSYSTEM', 2, 'archived_ecosystems')).toBe('1')
    expect(await current('ECOSYSTEM', 2, 'active_schemas')).toBe('1')
    expect(await current('ECOSYSTEM', 2, 'archived_schemas')).toBe('1')
    expect(await current('CREDENTIAL_SCHEMA', 2, 'archived_schemas')).toBe('1')
    const row = await rowOf(t.db, 'HOUR', 'GLOBAL', 0, H0)
    expect([row?.first_height, row?.c_corporations, row?.d_corporations]).toEqual(['1', '2', '2'])
    expect(await keysOutsideSpec(t.db)).toEqual([])
  })

  test('a restart counts the new records and the entities whose archived flag moved, and no removal', async () => {
    await entity('corporation', 1, 1)
    await entity('verifiable_service', 1, 1, { corporation_id: 1 })
    await entity('ecosystem', 1, 1, { archived: false })
    await entity('ecosystem', 2, 1, { archived: false })
    await entity('credential_schema', 1, 1, { ecosystem_id: 1, archived: false })
    await entity('credential_schema', 2, 1, { ecosystem_id: 2, archived: false })
    await block(t, 10, at(10), (trx) => seedStatsMetrics({}, seedCtx(trx, 10, seeds)))
    expect(await current('GLOBAL', 0, 'corporations')).toBe('1')
    expect(await current('GLOBAL', 0, 'verifiable_services')).toBe('2')
    // ecosystem 2 became archived: one moves; schema 2 became archived, schema 3 is new
    expect(await current('GLOBAL', 0, 'active_ecosystems')).toBe('-1')
    expect(await current('GLOBAL', 0, 'archived_ecosystems')).toBe('1')
    expect(await current('GLOBAL', 0, 'active_schemas')).toBe('0')
    expect(await current('GLOBAL', 0, 'archived_schemas')).toBe('1')
    expect(await current('CREDENTIAL_SCHEMA', 3, 'active_schemas')).toBe('1')
    const row = await rowOf(t.db, 'HOUR', 'GLOBAL', 0, H0)
    expect(row?.first_height).toBe('10')
  })

  test('a restart with nothing changed writes no row', async () => {
    await entity('corporation', 1, 1)
    await entity('corporation', 2, 1)
    for (const id of [1, 2, 3]) await entity('verifiable_service', id, 1, { corporation_id: 1 })
    await entity('ecosystem', 1, 1, { archived: false })
    await entity('ecosystem', 2, 1, { archived: true })
    await entity('credential_schema', 1, 1, { ecosystem_id: 1, archived: false })
    await entity('credential_schema', 2, 1, { ecosystem_id: 2, archived: true })
    await entity('credential_schema', 3, 1, { ecosystem_id: 2, archived: false })
    await block(t, 10, at(10), (trx) => seedStatsMetrics({}, seedCtx(trx, 10, seeds)))
    expect(await statsRows(t.db)).toEqual([])
  })
})
