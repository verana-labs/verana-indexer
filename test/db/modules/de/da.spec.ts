import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../../src/core/registry'
import { ensureBlockPartitions } from '../../../../src/core/store/partitions'
import type { ChainEvent, DecodedMsg, Handler } from '../../../../src/core/types'
import deModule from '../../../../src/modules/de'
import { delegateUnit } from '../../../../src/modules/de/da'
import { emptyBlocks, exportDoc, genesisDoc, MemorySource } from '../../../fixtures/core/apply/blocks'
import fxCore from '../../../fixtures/modules_m1a/fx_core'
import { account } from '../../../unit/modules/de/helpers'
import { items as itemRows, makeApplier, openApplierDb } from '../../core/apply/helpers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../../core/harness'

const SEC = 1_000_000_000n
const T0 = 1_800_000_000n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const DELEGATE = account(7)
const OTHER = account(8)
const { handlers } = delegateUnit
const GRANT = handlers['de/grant_delegate_authorization'] as Handler
const REVOKE = handlers['de/revoke_delegate_authorization'] as Handler
const ACCEPT = handlers['gf/accept_corporation_governance_framework'] as Handler
const KEY = `1/${DELEGATE}`

describe('handlers', () => {
  let t: TestDb
  beforeEach(async () => {
    t = await openTestDb()
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1000))
  })
  afterEach(async () => {
    await t.close()
  })

  const run = async (
    handler: Handler,
    height: number,
    type: string,
    attrs: Record<string, string>,
    decoded: DecodedMsg | null,
    over: { origin?: 'TX' | 'PROPOSAL'; txHash?: string } = {}
  ): Promise<void> => {
    const event: ChainEvent = chainEvent(type, attrs, { module: type.startsWith('accept') ? 'gf' : 'de' })
    await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(
        t,
        trx,
        height,
        timeAt(height),
        txBatch(decoded, { events: [event], origin: over.origin ?? 'TX', txHash: over.txHash ?? 'D3A1' }),
        event
      )
      await handler(ctx)
      await t.items.flush(trx)
    })
  }

  const msg = (name: string, value: Record<string, unknown>): DecodedMsg => ({
    typeUrl: `/verana.de.v1.${name}`,
    value,
    inner: null,
  })

  const grant = (height: number, over: Record<string, unknown> = {}, corporation = 1, delegate = DELEGATE) =>
    run(
      GRANT,
      height,
      'grant_delegate_authorization',
      { corporation_id: String(corporation), delegate },
      msg('MsgGrantDelegateAuthorization', {
        corporationId: String(corporation),
        delegate,
        msgTypes: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 'MSG_TYPE_REVOKE_ACCREDITATION'],
        authzSpendLimit: [{ denom: 'uvna', amount: '500' }],
        authzSpendLimitPeriod: '3600s',
        expiration: iso(timeAt(height) + 7200n * SEC),
        ...over,
      })
    )

  const revoke = (height: number, corporation = 1, delegate = DELEGATE) =>
    run(REVOKE, height, 'revoke_delegate_authorization', { corporation_id: String(corporation), delegate }, null)

  const accept = (height: number, version: number, signer = DELEGATE, corporation = 1) =>
    run(
      ACCEPT,
      height,
      'accept_corporation_governance_framework',
      { corporation_id: String(corporation), signer, version: String(version) },
      null
    )

  const rows = () => t.db('delegate_authorization_v').whereNull('valid_to').orderBy('entry_id')
  const itemsOf = () => t.db('activity_items').where('entity_type', 'DELEGATE_AUTHORIZATION').orderBy('id')

  test('D1 D2 D3 D24 a grant stores the message fields and the block as granted_at and granted_height', async () => {
    await grant(10)
    const [row] = await rows()
    expect(row).toMatchObject({
      corporation_id: '1',
      delegate: DELEGATE,
      msg_types: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE', 'MSG_TYPE_REVOKE_ACCREDITATION'],
      spend_limit: [{ denom: 'uvna', amount: '500' }],
      expiration: (timeAt(10) + 7200n * SEC).toString(),
      period: '3600',
      accepted_cgf_version: 0,
      granted_at: timeAt(10).toString(),
      granted_height: '10',
      deleted: false,
    })
    const [item] = await itemsOf()
    expect(item).toMatchObject({
      origin: 'TX',
      entity_key: KEY,
      event_module: 'de',
      event_type: 'grant_delegate_authorization',
      previous: {},
    })
  })

  test('D26 msg types may come as numbers; a delegate in upper case is stored in lower case', async () => {
    await grant(10, { msgTypes: [1, 2] }, 1, DELEGATE.toUpperCase())
    const [row] = await rows()
    expect(row.delegate).toBe(DELEGATE)
    expect((row.msg_types as string[]).every((n) => n.startsWith('MSG_TYPE_'))).toBe(true)
  })

  test('D1 a period without a spend limit is ignored; a zero period is null', async () => {
    await grant(10, { authzSpendLimit: [] })
    await grant(11, { authzSpendLimitPeriod: '0s' }, 2)
    const all = await rows()
    expect(all.map((r) => r.period)).toEqual([null, null])
  })

  test('D1 no expiration is stored as null', async () => {
    await grant(10, { expiration: undefined })
    expect((await rows())[0].expiration).toBeNull()
  })

  test('D4 D25 a grant over a live row closes it as REPLACED with no item and keeps the accepted version', async () => {
    await grant(10)
    await accept(11, 3)
    await grant(12, { authzSpendLimit: [{ denom: 'uvna', amount: '900' }] })
    const all = await rows()
    expect(all).toHaveLength(2)
    expect(all[0]).toMatchObject({
      deleted: true,
      end_reason: 'REPLACED',
      deleted_height: '12',
      accepted_cgf_version: 3,
    })
    expect(all[1]).toMatchObject({
      deleted: false,
      accepted_cgf_version: 3,
      spend_limit: [{ denom: 'uvna', amount: '900' }],
    })
    const types = (await itemsOf()).map((i) => i.event_type)
    expect(types).toEqual([
      'grant_delegate_authorization',
      'accept_corporation_governance_framework',
      'grant_delegate_authorization',
    ])
    expect((await itemsOf()).some((i) => (i.changes as Record<string, unknown>).end_reason === 'REPLACED')).toBe(false)
  })

  test('D5 D12 a revoke closes the row as REVOKED with an item holding the closing fields; a later grant starts at 0', async () => {
    await grant(10)
    await accept(11, 2)
    await revoke(12)
    const closed = (await rows())[0]
    expect(closed).toMatchObject({
      deleted: true,
      end_reason: 'REVOKED',
      deleted_height: '12',
      deleted_at: timeAt(12).toString(),
    })
    const last = (await itemsOf()).at(-1)
    expect(last).toMatchObject({ event_type: 'revoke_delegate_authorization' })
    expect(last?.changes).toMatchObject({ deleted: true, end_reason: 'REVOKED' })
    await grant(13)
    const all = await rows()
    expect(all).toHaveLength(2)
    expect(all[1]).toMatchObject({ deleted: false, accepted_cgf_version: 0 })
  })

  test('D7 an acceptance sets the version of the live row; the signer matches in upper case', async () => {
    await grant(10)
    await accept(11, 4, DELEGATE.toUpperCase())
    expect((await rows())[0].accepted_cgf_version).toBe(4)
    const last = (await itemsOf()).at(-1)
    expect(last).toMatchObject({ event_module: 'gf', event_type: 'accept_corporation_governance_framework' })
    expect(last?.changes).toMatchObject({ accepted_cgf_version: 4 })
    expect(last?.previous).toMatchObject({ accepted_cgf_version: null })
  })

  test('D7 an acceptance of another delegate or corporation does not touch the row', async () => {
    await grant(10)
    await expect(accept(11, 2, OTHER)).rejects.toThrow(/no live delegate authorization/)
    await expect(accept(11, 2, DELEGATE, 2)).rejects.toThrow(/no live delegate authorization/)
    expect((await rows())[0].accepted_cgf_version).toBe(0)
  })

  test('D5 a revoke without a live row throws', async () => {
    await expect(revoke(10)).rejects.toThrow(/no live delegate authorization/)
    await grant(11)
    await revoke(12)
    await expect(revoke(13)).rejects.toThrow(/no live delegate authorization/)
  })

  test('D2 the proposal path reads the message from the event attribute', async () => {
    const event = chainEvent(
      'grant_delegate_authorization',
      {
        corporation_id: '1',
        delegate: DELEGATE,
        msg: JSON.stringify({
          corporation_id: '1',
          delegate: DELEGATE,
          msg_types: ['MSG_TYPE_REVOKE_ACCREDITATION'],
          authz_spend_limit: [{ denom: 'uvna', amount: '5' }],
        }),
      },
      { module: 'de' }
    )
    await t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, 10, timeAt(10), txBatch(null, { origin: 'PROPOSAL', events: [event] }), event)
      await GRANT(ctx)
      await t.items.flush(trx)
    })
    expect((await rows())[0]).toMatchObject({
      msg_types: ['MSG_TYPE_REVOKE_ACCREDITATION'],
      spend_limit: [{ denom: 'uvna', amount: '5' }],
    })
  })
})

describe('genesis', () => {
  let t: TestDb
  beforeEach(async () => {
    t = await openApplierDb()
  })
  afterEach(async () => {
    await t.close()
  })

  const at = (n: number) => T0 + BigInt(n) * SEC
  const registry = () => buildRegistry([fxCore, { ...deModule, seedAfter: [] }])
  const entry = (over: Record<string, unknown> = {}) => ({
    corporation_id: '1',
    delegate: DELEGATE,
    msg_types: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE'],
    spend_limit: [{ denom: 'uvna', amount: '100' }],
    expiration: iso(at(5000)),
    period: '60s',
    accepted_cgf_version: 2,
    remaining_spend: [{ denom: 'uvna', amount: '10' }],
    ...over,
  })
  const app = (list: unknown[]) => ({
    de: { params: { vs_account_fee_period: '86400s' }, delegate_authorizations: list },
  })
  // each restart continues the block before: the first segment is blocks 1 to 3
  let n = 1
  let next = 4
  const first = (state: unknown) => {
    n = 1
    next = 4
    return makeApplier(t, new MemorySource(genesisDoc('test-1', 1, at(-5), state), emptyBlocks(1, 3, T0)), {
      registry: registry(),
    }).run()
  }
  const restart = (state: object, time = at(60 * (n + 1))) => {
    n += 1
    const chain = `test-${n}`
    const initial = next
    next += 3
    return makeApplier(
      t,
      new MemorySource(exportDoc(chain, initial, time, state), emptyBlocks(initial, 3, time + SEC, chain)),
      {
        registry: registry(),
      }
    ).run()
  }
  const live = () => t.db('delegate_authorization_v').whereNull('valid_to').orderBy('entry_id')

  test('D6 the entries are seeded with the genesis time and height, the accepted version and the period', async () => {
    await first(app([entry()]))
    const [row] = await live()
    expect(row).toMatchObject({
      corporation_id: '1',
      delegate: DELEGATE,
      period: '60',
      accepted_cgf_version: 2,
      granted_at: at(-5).toString(),
      granted_height: '1',
      deleted: false,
    })
    const genesis = (await itemRows(t.db)).filter((i) => i.entity_type === 'DELEGATE_AUTHORIZATION')
    expect(genesis).toHaveLength(1)
  })

  test('D6 a restart with the same entry writes nothing; a changed spend limit writes a version', async () => {
    await first(app([entry()]))
    await restart(app([entry()]))
    expect(await t.db('delegate_authorization_v').where('entry_id', '>', 0)).toHaveLength(1)
    await restart(app([entry({ spend_limit: [{ denom: 'uvna', amount: '7' }] })]))
    expect((await t.db('delegate_authorization_v')).length).toBeGreaterThan(1)
  })

  test('D6 a restart keeps the stored expiration of a periodic entry whose period is unchanged', async () => {
    await first(app([entry()]))
    await restart(app([entry({ expiration: iso(at(9000)) })]))
    const [row] = await live()
    expect(row.expiration).toBe(at(5000).toString())
  })

  test('D6 a restart with a different period takes the exported expiration', async () => {
    await first(app([entry()]))
    await restart(app([entry({ period: '120s', expiration: iso(at(9000)) })]))
    const [row] = await live()
    expect(row).toMatchObject({ period: '120', expiration: at(9000).toString() })
  })

  test('D6 D12 an entry absent at a restart is closed as GENESIS_REMOVED', async () => {
    await first(app([entry()]))
    await restart(app([]))
    const closed = await t.db('delegate_authorization_v').where('deleted', true)
    expect(closed).toHaveLength(1)
    expect(closed[0].end_reason).toBe('GENESIS_REMOVED')
  })
})
