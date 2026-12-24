import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { persistedFields } from '../../../../src/core/store/entity_table'
import type { Batch, ChainEvent, DecodedMsg, EntityDef, Fields, HandlerCtx } from '../../../../src/core/types'
import { accreditationUnit } from '../../../../src/modules/ac/accreditation'
import { readMetrics } from '../../../../src/modules/ac/derived/u2_counters'
import { endAccreditation } from '../../../../src/modules/ac/end'
import { ACCREDITATION } from '../../../../src/modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../../../src/modules/cs/entities'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../../src/modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../../../src/modules/vs/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

// biome-ignore lint/suspicious/noExplicitAny: tests read rows freely
type Any = any

let t: TestDb

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const MSG: DecodedMsg = { typeUrl: '/verana.ac.v1.Msg', value: {}, inner: null }

// A row with every required column set, empty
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
      blankRow(CREDENTIAL_SCHEMA, { id: 3, root_accreditation_ids: [] })
    )
  })
})
afterEach(async () => {
  await t.close()
})

interface Run {
  value?: Record<string, unknown>
  before?: ChainEvent[]
  txHash?: string
  proposal?: boolean
}

async function run(type: string, height: number, attrs: Record<string, string>, opts: Run = {}): Promise<void> {
  const before = opts.before ?? []
  const event = chainEvent(type, attrs, { module: 'ac', seq: before.length })
  const batch: Batch = txBatch(opts.proposal ? null : { ...MSG, value: opts.value ?? {} }, {
    txHash: opts.txHash ?? 'AB12',
    events: [...before, event],
  })
  const handler = accreditationUnit.handlers?.[`ac/${type}`]
  if (!handler) throw new Error(`no handler for ${type}`)
  await t.db.transaction(async (trx) => {
    const ctx: HandlerCtx = handlerCtx(t, trx, height, timeAt(height), batch, event)
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const now = (height: number) => ({ now: iso(timeAt(height)) })
const REF = { schema_id: '3', vs_id: '7', role: 'ECOSYSTEM' }

const create = (height: number, id: number, until: bigint | null = null, extra: Record<string, string> = {}) =>
  run(
    'create_root_accreditation',
    height,
    { accreditation_id: String(id), ...REF, ...now(height), effective_from: iso(timeAt(height)), ...extra },
    { value: { validation_fees: '10', issuance_fees: '5', effective_until: until === null ? undefined : iso(until) } }
  )

const acAt = async (id: number, height: number): Promise<Fields> => {
  const v = await t.store.get(t.db, ACCREDITATION, id, height)
  if (!v) throw new Error(`no accreditation ${id}`)
  return v.fields
}
const items = (type: string): Promise<Any[]> => t.db('activity_items').where('entity_type', type).orderBy('id')
describe('creation (R4-R6 O1-O2)', () => {
  test('create_root_accreditation stores the full validated state', async () => {
    await create(10, 1, timeAt(500))
    const f = await acAt(1, 10)
    expect(f).toMatchObject({
      role: 'ECOSYSTEM',
      onboarding_state: 'VALIDATED',
      validation_fees: '10',
      issuance_fees: '5',
      verification_fees: '0',
      validator_accreditation_id: null,
      effective_from: timeAt(10),
      effective_until: timeAt(500),
      deleted: false,
    })
    const [item] = await items('ACCREDITATION')
    expect(item.changes).toMatchObject({
      id: '1',
      role: 'ECOSYSTEM',
      validator_accreditation_id: null,
      vua_reward_rate: null,
    })
    expect(item.previous).toEqual({})
  })

  test('self_create_accreditation of an ISSUER keeps the message fees and the validator, issuance fees are 0', async () => {
    await run(
      'self_create_accreditation',
      12,
      {
        accreditation_id: '2',
        schema_id: '3',
        vs_id: '7',
        role: 'ISSUER',
        ...now(12),
        validator_accreditation_id: '1',
        effective_from: iso(timeAt(12)),
      },
      { value: { validation_fees: '4', verification_fees: '6', issuance_fees: '99' } }
    )
    expect(await acAt(2, 12)).toMatchObject({
      role: 'ISSUER',
      validation_fees: '4',
      verification_fees: '6',
      issuance_fees: '0',
      validator_accreditation_id: 1n,
    })
  })

  test('start_onboarding is PENDING with the escrow amounts of the event coins', async () => {
    await run(
      'start_onboarding',
      13,
      {
        accreditation_id: '4',
        schema_id: '3',
        vs_id: '7',
        role: 'ISSUER',
        ...now(13),
        validator_accreditation_id: '1',
        onboarding_fees: '1000uvna',
        onboarding_deposit: '50uvna',
        onboarding_funding_account: 'verana1xyz',
      },
      { value: { vua_reward_rate: '0.1' } }
    )
    expect(await acAt(4, 13)).toMatchObject({
      onboarding_state: 'PENDING',
      effective_from: null,
      effective_until: null,
      onboarding_fees: '1000',
      onboarding_deposit: '50',
      onboarding_funding_account: 'verana1xyz',
      vua_reward_rate: '0.1',
    })
  })
})

describe('onboarding (O3-O11 R10)', () => {
  const start = (height: number, id: number) =>
    run('start_onboarding', height, {
      accreditation_id: String(id),
      schema_id: '3',
      vs_id: '7',
      role: 'ISSUER',
      ...now(height),
      onboarding_fees: '1000uvna',
      onboarding_deposit: '50uvna',
      onboarding_funding_account: 'verana1xyz',
    })

  test('validate_onboarding takes the window from the event and the fees and discounts of the message on the first validation', async () => {
    await start(10, 5)
    await run(
      'validate_onboarding',
      11,
      {
        accreditation_id: '5',
        ...now(11),
        effective_from: iso(timeAt(11)),
        effective_until: iso(timeAt(900)),
        onboarding_exp: iso(timeAt(2000)),
      },
      {
        value: {
          validation_fees: '7',
          issuance_fees: '8',
          verification_fees: '9',
          issuance_fee_discount: '0.5',
          verification_fee_discount: '0.25',
          onboarding_summary_digest: 'sha384-x',
        },
      }
    )
    expect(await acAt(5, 11)).toMatchObject({
      onboarding_state: 'VALIDATED',
      effective_from: timeAt(11),
      effective_until: timeAt(900),
      onboarding_exp: timeAt(2000),
      validation_fees: '7',
      issuance_fees: '8',
      verification_fees: '9',
      issuance_fee_discount: '0.5',
      onboarding_fees: '0',
      onboarding_deposit: '0',
      onboarding_funding_account: '',
      onboarding_summary_digest: 'sha384-x',
    })
  })

  test('a renewal returns the entry to PENDING and its validation keeps the fees', async () => {
    await start(10, 5)
    await run(
      'validate_onboarding',
      11,
      { accreditation_id: '5', ...now(11), effective_from: iso(timeAt(11)), effective_until: iso(timeAt(900)) },
      { value: { validation_fees: '7' } }
    )
    await run('renew_onboarding', 12, {
      accreditation_id: '5',
      ...now(12),
      onboarding_fees: '30uvna',
      onboarding_deposit: '2uvna',
      onboarding_funding_account: 'verana1abc',
    })
    expect(await acAt(5, 12)).toMatchObject({
      onboarding_state: 'PENDING',
      onboarding_fees: '30',
      onboarding_deposit: '2',
    })
    await run(
      'validate_onboarding',
      13,
      { accreditation_id: '5', ...now(13), effective_from: iso(timeAt(11)), effective_until: iso(timeAt(1200)) },
      { value: { validation_fees: '999' } }
    )
    expect(await acAt(5, 13)).toMatchObject({
      onboarding_state: 'VALIDATED',
      validation_fees: '7',
      effective_until: timeAt(1200),
    })
  })

  test('withdraw with outcome validated returns the entry to VALIDATED and clears the escrow', async () => {
    await start(10, 5)
    await run('validate_onboarding', 11, { accreditation_id: '5', ...now(11), effective_from: iso(timeAt(11)) })
    await run('renew_onboarding', 12, { accreditation_id: '5', ...now(12), onboarding_fees: '30uvna' })
    await run('withdraw_onboarding_request', 13, { accreditation_id: '5', ...now(13), outcome: 'validated' })
    expect(await acAt(5, 13)).toMatchObject({ onboarding_state: 'VALIDATED', onboarding_fees: '0', deleted: false })
  })

  test('withdraw with outcome deleted before a first validation ends the entry as WITHDRAWN at the block time', async () => {
    await start(10, 5)
    await run(
      'withdraw_onboarding_request',
      11,
      { accreditation_id: '5', ...now(11), outcome: 'deleted' },
      { txHash: 'FF01' }
    )
    expect(await acAt(5, 11)).toMatchObject({
      deleted: true,
      end_reason: 'WITHDRAWN',
      deleted_at: timeAt(11),
      deleted_height: 11n,
      deleted_tx_hash: 'FF01',
      swept_height: null,
    })
    const last = (await items('ACCREDITATION')).at(-1)
    expect(last.changes).toMatchObject({ deleted: true, end_reason: 'WITHDRAWN', deleted_height: '11' })
    expect(last.changes).not.toHaveProperty('swept_height')
  })

  test('withdraw with outcome deleted of a renewal ends the entry as EXPIRED at its effective_until', async () => {
    await start(10, 5)
    await run('validate_onboarding', 11, {
      accreditation_id: '5',
      ...now(11),
      effective_from: iso(timeAt(11)),
      effective_until: iso(timeAt(900)),
    })
    await run('renew_onboarding', 12, { accreditation_id: '5', ...now(12), onboarding_fees: '30uvna' })
    await run('withdraw_onboarding_request', 13, { accreditation_id: '5', ...now(13), outcome: 'deleted' })
    expect(await acAt(5, 13)).toMatchObject({ deleted: true, end_reason: 'EXPIRED', deleted_at: timeAt(900) })
  })
})

describe('ends (R7-R9 R11-R13 R15 R17)', () => {
  test('set_accreditation_effective_until changes only the end and the hidden adjusted time', async () => {
    await create(10, 1, timeAt(500))
    await run('set_accreditation_effective_until', 20, {
      accreditation_id: '1',
      ...now(20),
      effective_until: iso(timeAt(700)),
    })
    const f = await acAt(1, 20)
    expect(f.effective_until).toBe(timeAt(700))
    expect(f.adjusted).toBe(timeAt(20))
    const last = (await items('ACCREDITATION')).at(-1)
    expect(Object.keys(last.changes).sort()).toEqual(['effective_until', 'modified'])
    expect(last.previous.effective_until).toBeDefined()
  })

  test('an end set in the past ends the entry in the message item and the later sweep item carries swept_height only', async () => {
    await create(10, 1, timeAt(500))
    await run(
      'set_accreditation_effective_until',
      20,
      { accreditation_id: '1', ...now(20), effective_until: iso(timeAt(15)) },
      { txHash: 'CC77' }
    )
    expect(await acAt(1, 20)).toMatchObject({
      deleted: true,
      end_reason: 'EXPIRED',
      deleted_at: timeAt(15),
      deleted_height: 20n,
      deleted_tx_hash: 'CC77',
      swept_height: null,
    })
    const message = (await items('ACCREDITATION')).at(-1)
    expect(message.changes).toMatchObject({
      deleted: true,
      end_reason: 'EXPIRED',
      deleted_height: '20',
      deleted_tx_hash: 'CC77',
    })
    expect(message.changes).not.toHaveProperty('swept_height')
    await run('expire_accreditation', 21, { accreditation_id: '1', ...now(21) }, { proposal: true })
    const sweep = (await items('ACCREDITATION')).at(-1)
    expect(sweep.changes).toEqual({ swept_height: '21', modified: expect.any(String) })
    expect(await acAt(1, 21)).toMatchObject({ swept_height: 21n, deleted_height: 20n })
  })

  test('revoke_accreditation ends the entry as REVOKED', async () => {
    await create(10, 1, timeAt(500))
    await run('revoke_accreditation', 20, { accreditation_id: '1', ...now(20) }, { txHash: 'EE02' })
    expect(await acAt(1, 20)).toMatchObject({
      deleted: true,
      end_reason: 'REVOKED',
      deleted_at: timeAt(20),
      deleted_tx_hash: 'EE02',
      swept_height: null,
    })
  })

  test('a revoke after the slash of the same participation in its batch ends the entry as SLASHED', async () => {
    await create(10, 1, timeAt(500))
    const slash = chainEvent(
      'slash_participation_trust_deposit',
      { vs_id: '7', schema_id: '3', role: 'ECOSYSTEM' },
      { module: 'ac', seq: 0 }
    )
    await run('revoke_accreditation', 20, { accreditation_id: '1', ...now(20) }, { before: [slash] })
    expect(await acAt(1, 20)).toMatchObject({ end_reason: 'SLASHED' })
  })

  test('a slash of another participation does not turn a revoke into SLASHED', async () => {
    await create(10, 1, timeAt(500))
    const slash = chainEvent(
      'slash_participation_trust_deposit',
      { vs_id: '8', schema_id: '3', role: 'ECOSYSTEM' },
      { module: 'ac', seq: 0 }
    )
    await run('revoke_accreditation', 20, { accreditation_id: '1', ...now(20) }, { before: [slash] })
    expect(await acAt(1, 20)).toMatchObject({ end_reason: 'REVOKED' })
  })

  test('expire_accreditation ends an entry the tick has not ended and the item carries the marker with swept_height', async () => {
    await create(10, 1, timeAt(100))
    await run('expire_accreditation', 101, { accreditation_id: '1', ...now(101) }, { proposal: true })
    expect(await acAt(1, 101)).toMatchObject({
      deleted: true,
      end_reason: 'EXPIRED',
      deleted_at: timeAt(100),
      deleted_height: 101n,
      swept_height: 101n,
      deleted_tx_hash: null,
    })
    const sweep = (await items('ACCREDITATION')).at(-1)
    expect(sweep.changes).toMatchObject({ deleted: true, end_reason: 'EXPIRED', swept_height: '101' })
    expect(sweep.previous).toMatchObject({ deleted: false, swept_height: null, end_reason: null })
  })

  test('expire_accreditation after the tick keeps the tick marker and adds swept_height', async () => {
    await create(10, 1, timeAt(100))
    await t.db.transaction(async (trx) => {
      const ctx = { ...handlerCtx(t, trx, 101, timeAt(101), txBatch(null), chainEvent('x', {})) }
      await endAccreditation(ctx, 1, { height: 101, timeNs: timeAt(101) })
    })
    await run('expire_accreditation', 101, { accreditation_id: '1', ...now(101) }, { proposal: true })
    expect(await acAt(1, 101)).toMatchObject({ deleted_height: 101n, swept_height: 101n, end_reason: 'EXPIRED' })
  })

  test('expire_accreditation_skipped keeps swept_height null and a later sweep leaves the marker alone', async () => {
    await create(10, 1, timeAt(100))
    await run('expire_accreditation_skipped', 101, { accreditation_id: '1', ...now(101) }, { proposal: true })
    expect(await acAt(1, 101)).toMatchObject({ deleted: true, end_reason: 'EXPIRED', swept_height: null })
    const skipped = (await items('ACCREDITATION')).at(-1)
    expect(skipped.changes).toMatchObject({ deleted: true, swept_height: null })
    await run('expire_accreditation', 105, { accreditation_id: '1', ...now(105) }, { proposal: true })
    expect(await acAt(1, 105)).toMatchObject({ swept_height: null, deleted_height: 101n })
  })

  test('expire_accreditation_skipped takes the entry off the children of its validator once', async () => {
    const children = async (): Promise<bigint | undefined> =>
      (await readMetrics(t.db, { kind: 'ACCREDITATION', ids: [1], metrics: ['children'] }, 1000, true))
        .get(1)
        ?.get('children')
    const flush = (height: number) => t.db.transaction((trx) => t.metrics.flush(trx, height))
    await create(10, 1)
    await run(
      'self_create_accreditation',
      12,
      {
        accreditation_id: '2',
        schema_id: '3',
        vs_id: '7',
        role: 'ISSUER',
        ...now(12),
        validator_accreditation_id: '1',
        effective_from: iso(timeAt(12)),
      },
      { value: { validation_fees: '4', verification_fees: '6', effective_until: iso(timeAt(50)) } }
    )
    await flush(12)
    expect(await children()).toBe(1n)

    await run('expire_accreditation_skipped', 101, { accreditation_id: '2', ...now(101) }, { proposal: true })
    await flush(101)
    expect(await children()).toBe(0n)

    await run('expire_accreditation_skipped', 102, { accreditation_id: '2', ...now(102) }, { proposal: true })
    await flush(102)
    expect(await children()).toBe(0n)
  })
})

describe('trigger_resolver (R30)', () => {
  test('records an empty item on the verifiable service and links the service of the named accreditation', async () => {
    await create(10, 1)
    await run('trigger_resolver', 30, { vs_id: '7', accreditation_id: '1', ...now(30) })
    const rows = await items('VERIFIABLE_SERVICE')
    const item = rows.at(-1)
    expect(item.changes).toEqual({})
    expect(item.previous).toEqual({})
    expect(item.entity_key).toBe('7')
  })
})
