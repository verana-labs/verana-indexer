import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { Batch, DecodedMsg, EntityDef, Fields, HandlerCtx } from '../../../src/core/types'
import { accreditationUnit } from '../../../src/modules/ac/accreditation'
import { closureRowsOf, completeClosure, insertEntryClosure, insertSeedClosure } from '../../../src/modules/ac/closure'
import { closurePart } from '../../../src/modules/ac/derived/closure_part'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { ancestorsOf, closureDifference, descendantsOf } from '../../helper/m5b_closure'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const MSG: DecodedMsg = { typeUrl: '/verana.ac.v1.Msg', value: {}, inner: null }

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = { int8: 0n, int4: 0, bool: false, text: '', 'int8[]': [], 'text[]': [] }
  const out: Fields = { modified: 0n }
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

beforeEach(async () => {
  t = await openTestDb({}, [ACCREDITATION, PARTICIPATION_TRUST_DEPOSIT, VERIFIABLE_SERVICE, CREDENTIAL_SCHEMA])
  await t.db.transaction(async (trx) => {
    await t.store.newEntry(trx, VERIFIABLE_SERVICE, '7')
    await t.store.write(trx, VERIFIABLE_SERVICE, 7, 1, blankRow(VERIFIABLE_SERVICE, { id: 7, corporation_id: 70 }))
    await t.store.newEntry(trx, CREDENTIAL_SCHEMA, '3')
    await t.store.write(
      trx,
      CREDENTIAL_SCHEMA,
      3,
      1,
      blankRow(CREDENTIAL_SCHEMA, { id: 3, ecosystem_id: 2, root_accreditation_ids: [] })
    )
  })
})
afterEach(async () => {
  await t.close()
})

async function run(type: string, height: number, attrs: Record<string, string>, value: Fields = {}): Promise<void> {
  const event = chainEvent(type, attrs, { module: 'ac', seq: 0 })
  const batch: Batch = txBatch({ ...MSG, value }, { txHash: `AB${height}`, events: [event] })
  const handler = accreditationUnit.handlers[`ac/${type}`]
  await t.db.transaction(async (trx) => {
    const ctx: HandlerCtx = handlerCtx(t, trx, height, timeAt(height), batch, event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const now = (height: number) => ({ now: iso(timeAt(height)) })
const root = (id: number) =>
  run(
    'create_root_accreditation',
    10 + id,
    {
      accreditation_id: String(id),
      schema_id: '3',
      vs_id: '7',
      role: 'ECOSYSTEM',
      effective_from: iso(timeAt(10 + id)),
      ...now(10 + id),
    },
    { validation_fees: '1' }
  )
const issuer = (id: number, validator: number) =>
  run(
    'self_create_accreditation',
    10 + id,
    {
      accreditation_id: String(id),
      schema_id: '3',
      vs_id: '7',
      role: 'ISSUER',
      validator_accreditation_id: String(validator),
      effective_from: iso(timeAt(10 + id)),
      ...now(10 + id),
    },
    { validation_fees: '1' }
  )
const onboard = (id: number, validator: number) =>
  run(
    'start_onboarding',
    10 + id,
    {
      accreditation_id: String(id),
      schema_id: '3',
      vs_id: '7',
      role: 'ISSUER',
      validator_accreditation_id: String(validator),
      ...now(10 + id),
    },
    { validation_fees: '1' }
  )

const rows = async () =>
  ((await t.db('accreditation_ancestors').orderBy(['entry_id', 'depth']).select()) as Record<string, string>[]).map(
    (r) => [Number(r.entry_id), Number(r.ancestor_id), Number(r.depth)]
  )

describe('the closure table', () => {
  test('every creation event writes the validator and its ancestors, to depth 10', async () => {
    await root(1)
    await issuer(2, 1)
    await onboard(3, 2)
    for (let id = 4; id <= 11; id++) await issuer(id, id - 1)
    expect((await ancestorsOf(t.db, 1)).length).toBe(0)
    expect(await ancestorsOf(t.db, 2)).toEqual([{ entryId: 2, ancestorId: 1, depth: 1 }])
    const eleven = await ancestorsOf(t.db, 11)
    expect(eleven.map((r) => [r.ancestorId, r.depth])).toEqual([
      [10, 1],
      [9, 2],
      [8, 3],
      [7, 4],
      [6, 5],
      [5, 6],
      [4, 7],
      [3, 8],
      [2, 9],
      [1, 10],
    ])
    expect((await descendantsOf(t.db, 1)).map((r) => [r.entryId, r.depth])).toEqual(
      Array.from({ length: 10 }, (_, i) => [i + 2, i + 1])
    )
    expect(await closureDifference(t.db)).toEqual({ missing: 0, extra: 0 })
  })

  test('a deleted ancestor stays in the closure, and a later entry below it still lists it', async () => {
    await root(1)
    await issuer(2, 1)
    await issuer(3, 2)
    await run('revoke_accreditation', 20, { accreditation_id: '2', vs_id: '7', schema_id: '3', role: 'ISSUER' })
    expect((await t.store.get(t.db, ACCREDITATION, 2, 20))?.fields.deleted).toBe(true)
    await issuer(30, 2)
    expect((await ancestorsOf(t.db, 30)).map((r) => r.ancestorId)).toEqual([2, 1])
    expect((await ancestorsOf(t.db, 3)).map((r) => r.ancestorId)).toEqual([2, 1])
    expect(await closureDifference(t.db)).toEqual({ missing: 0, extra: 0 })
  })

  test('insertEntryClosure ignores a missing validator, a self reference and a repeat', async () => {
    await t.db.transaction(async (trx) => {
      expect(await insertEntryClosure(trx, 5, null)).toBe(0)
      expect(await insertEntryClosure(trx, 5, 5)).toBe(0)
      expect(await insertEntryClosure(trx, 6, 5)).toBe(1)
      expect(await insertEntryClosure(trx, 6, 5)).toBe(0)
      // a cycle: 5 below 6 adds only the validator, never the entry itself
      expect(await insertEntryClosure(trx, 5, 6)).toBe(1)
    })
    expect(await rows()).toEqual([
      [5, 6, 1],
      [6, 5, 1],
    ])
  })

  test('seeded entries get their rows in any order, from the set and from the entries the index holds', async () => {
    await root(1)
    await issuer(2, 1)
    // 12 below 11 below 10 (held) below 2 (held); 11 listed before 12 and 10 absent from the set
    await issuer(10, 2)
    await t.db('accreditation_ancestors').delete()
    const links = [
      { id: 12, validatorId: 11 },
      { id: 11, validatorId: 10 },
      { id: 13, validatorId: null },
    ]
    const wanted = await closureRowsOf(t.db, links)
    expect(wanted.filter((r) => r.entryId === 12).map((r) => [r.ancestorId, r.depth])).toEqual([
      [11, 1],
      [10, 2],
      [2, 3],
      [1, 4],
    ])
    await t.db.transaction(async (trx) => {
      expect(await insertSeedClosure(trx, links)).toBe(wanted.length)
      expect(await insertSeedClosure(trx, links)).toBe(0)
    })
  })

  test('a walk stops at a visited id, so a cycle in the export cannot loop', async () => {
    const wanted = await closureRowsOf(t.db, [
      { id: 1, validatorId: 2 },
      { id: 2, validatorId: 3 },
      { id: 3, validatorId: 1 },
    ])
    expect(wanted.filter((r) => r.entryId === 1).map((r) => r.ancestorId)).toEqual([2, 3])
  })

  test('rebuilding from the entries reproduces the table, and finds a missing row', async () => {
    await root(1)
    await issuer(2, 1)
    await issuer(3, 2)
    await issuer(4, 3)
    const before = await rows()
    await t.db('accreditation_ancestors').delete()
    expect(await closureDifference(t.db)).toEqual({ missing: 6, extra: 0 })
    expect(await completeClosure(t.db)).toBe(6)
    expect(await rows()).toEqual(before)
    await t.db('accreditation_ancestors').where({ entry_id: '4', ancestor_id: '1' }).delete()
    expect(await closureDifference(t.db)).toEqual({ missing: 1, extra: 0 })
    await t.db.raw(`INSERT INTO accreditation_ancestors VALUES (4, 9, 4)`)
    expect(await closureDifference(t.db)).toEqual({ missing: 1, extra: 1 })
  })

  test('the closure part seeds the rows of the seeded records and completes the table on a restart', async () => {
    await root(1)
    await issuer(2, 1)
    await t.db('accreditation_ancestors').delete()
    await t.db.transaction(async (trx) => {
      const seeded = (type: string) =>
        type === 'ACCREDITATION'
          ? [
              { entityType: 'ACCREDITATION', key: '1', fields: { id: 1, validator_accreditation_id: null } },
              { entityType: 'ACCREDITATION', key: '2', fields: { id: 2, validator_accreditation_id: 1 } },
              { entityType: 'ACCREDITATION', key: '3', fields: { id: 3, validator_accreditation_id: 2 } },
            ]
          : []
      await closurePart.seedEffects?.({}, { trx, seeded } as never)
    })
    expect(await rows()).toEqual([
      [2, 1, 1],
      [3, 2, 1],
      [3, 1, 2],
    ])
    await t.db('accreditation_ancestors').delete()
    await t.db.transaction(async (trx) => {
      await closurePart.onRestart?.({ trx } as never, {} as never)
    })
    expect(await rows()).toEqual([[2, 1, 1]])
  })
})
