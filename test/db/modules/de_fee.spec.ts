import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { ChainEvent, DecodedMsg, DecodedTx, Handler } from '../../../src/core/types'
import { CORPORATION } from '../../../src/modules/co/entities'
import { FEE_GRANT } from '../../../src/modules/de/entities'
import { grantFeeAllowance, revokeFeeAllowance } from '../../../src/modules/de/fee_rows'
import { seedFeeGrants } from '../../../src/modules/de/fee_seed'
import { onFee } from '../../../src/modules/de/on_fee'
import { vsAccountAuthorization } from '../../../src/modules/de/vs_items'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { isoOf, SEC, T0, tx } from '../../fixtures/core/apply/blocks'
import { account } from '../../unit/modules/de/helpers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [FEE_GRANT, VERIFIABLE_SERVICE, CORPORATION])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const G_TIME = T0 - 5n * SEC
const GRANTEE = account(2)
const OTHER = account(3)

const de = (type: string, attrs: Record<string, string>): ChainEvent => chainEvent(type, attrs, { module: 'de' })

const grantEvent = (grantee = GRANTEE, over: Record<string, string> = {}): ChainEvent =>
  de('grant_fee_allowance', {
    grantor_corporation_id: '7',
    grantee,
    msg_types: 'MSG_TYPE_UPDATE_CORPORATION',
    spend_limit: '5000uvna',
    period: '3600',
    ...over,
  })

const delegateMsg = (expiration: bigint): DecodedMsg => ({
  typeUrl: '/verana.de.v1.MsgGrantDelegateAuthorization',
  inner: null,
  value: { corporationId: '7', delegate: GRANTEE, expiration: isoOf(expiration) },
})

// One handler call on its own block, items flushed as the applier does
async function exec(
  handler: Handler,
  height: number,
  events: ChainEvent[],
  index: number,
  msg: DecodedMsg | null = null,
  timeNs = at(height)
): Promise<void> {
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(t, trx, height, timeNs, txBatch(msg, { events }), events[index])
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const delegateGrant = (height: number, grantee = GRANTEE, expiration = at(900)) =>
  exec(
    grantFeeAllowance,
    height,
    [grantEvent(grantee), de('grant_delegate_authorization', { corporation_id: '7', delegate: grantee })],
    0,
    delegateMsg(expiration)
  )

const vsGrant = (height: number, grantee = GRANTEE, timeNs = at(height)) =>
  exec(
    grantFeeAllowance,
    height,
    [grantEvent(grantee), de('set_vs_account_authorization', { vs_id: '26', vs_account: grantee })],
    0,
    null,
    timeNs
  )

const revoke = (height: number, grantee = GRANTEE) =>
  exec(revokeFeeAllowance, height, [de('revoke_fee_allowance', { grantor_corporation_id: '7', grantee })], 0)

const rows = async () => (await t.db('fee_grant_v').orderBy(['entry_id', 'valid_from'])) as Record<string, unknown>[]
const items = async () =>
  (await t.db('activity_items').where('entity_type', 'FEE_GRANT').orderBy('id')) as Record<string, unknown>[]

describe('grant_fee_allowance and revoke_fee_allowance', () => {
  test('F1 F2 the closing grant_delegate_authorization makes a DELEGATE row with the expiration of the message', async () => {
    await delegateGrant(2, GRANTEE, at(900) + 123_000_000n)
    const [row] = await rows()
    expect(row).toMatchObject({
      kind: 'DELEGATE',
      grantor_corporation_id: '7',
      grantee: GRANTEE,
      msg_types: ['MSG_TYPE_UPDATE_CORPORATION'],
      spend_limit: [{ denom: 'uvna', amount: '5000' }],
      expiration: (at(900) + 123_000_000n).toString(),
      period: '3600',
      granted_height: '2',
      granted_at: at(2).toString(),
      deleted: false,
    })
    expect(row.allowed_msg_type_urls).toBeNull()
    const [item] = await items()
    expect(item).toMatchObject({ entity_key: `7/${GRANTEE}`, event_type: 'grant_fee_allowance', height: '2' })
  })

  test('F1 F3 the closing set_vs_account_authorization makes a VS_ACCOUNT row that expires a period after the block time', async () => {
    const time = at(2) + 456_000_000n
    await exec(
      grantFeeAllowance,
      2,
      [
        grantEvent(GRANTEE, { expiration: '2027-01-01T00:00:00Z' }),
        de('set_vs_account_authorization', { vs_id: '26', vs_account: GRANTEE }),
      ],
      0,
      null,
      time
    )
    expect((await rows())[0]).toMatchObject({ kind: 'VS_ACCOUNT', expiration: (time + 3600n * SEC).toString() })
  })

  test('F1 an event with no closing de event is a VS_ACCOUNT row', async () => {
    await exec(grantFeeAllowance, 2, [grantEvent()], 0)
    expect((await rows())[0].kind).toBe('VS_ACCOUNT')
  })

  test('F5 a grant on a live key ends it REPLACED without an item and starts a new row with its own id', async () => {
    await delegateGrant(2)
    await delegateGrant(4, GRANTEE, at(950))
    const list = await rows()
    expect(list.map((r) => [r.entry_id, r.valid_from, r.deleted, r.end_reason])).toEqual([
      ['1', '2', false, null],
      ['1', '4', true, 'REPLACED'],
      ['2', '4', false, null],
    ])
    expect(list[1]).toMatchObject({ deleted_height: '4', deleted_at: at(4).toString() })
    expect((await items()).map((i) => [i.height, i.event_type])).toEqual([
      ['2', 'grant_fee_allowance'],
      ['4', 'grant_fee_allowance'],
    ])
  })

  test('F6 the kind of a live row stays when the replacing event closes with another kind', async () => {
    await delegateGrant(2)
    await vsGrant(4)
    expect((await rows()).map((r) => r.kind)).toEqual(['DELEGATE', 'DELEGATE', 'DELEGATE'])
  })

  test('F7 revoke_fee_allowance ends the row REVOKED with the marker fields in the item', async () => {
    await delegateGrant(2)
    await revoke(4)
    const list = await rows()
    expect(list[1]).toMatchObject({ deleted: true, end_reason: 'REVOKED', deleted_height: '4' })
    const last = (await items()).at(-1)
    expect(last).toMatchObject({ event_type: 'revoke_fee_allowance', height: '4' })
    expect(JSON.stringify(last?.changes)).toContain('REVOKED')
  })

  test('F8 a revoke of a key that never had a row halts', async () => {
    await expect(revoke(2)).rejects.toThrow(`revoke_fee_allowance: no live fee grant 7/${GRANTEE}`)
    expect(await rows()).toHaveLength(0)
    expect(await items()).toHaveLength(0)
  })

  test('F8 a revoke while the live row of the key is a SPONSORSHIP leaves it', async () => {
    await t.db.transaction(async (trx) => {
      const key = `7/${GRANTEE}`
      const entryId = await t.store.newEntry(trx, FEE_GRANT, key)
      await t.store.write(trx, FEE_GRANT, entryId, 2, {
        grantor_corporation_id: 7,
        grantee: GRANTEE,
        kind: 'SPONSORSHIP',
        msg_types: ['MSG_TYPE_UPDATE_CORPORATION'],
        spend_limit: [],
        expiration: null,
        period: null,
        granted_at: at(2),
        granted_height: 2,
      })
    })
    await revoke(4)
    const list = await rows()
    expect(list).toHaveLength(1)
    expect(list[0]).toMatchObject({ kind: 'SPONSORSHIP', deleted: false })
    expect(await items()).toHaveLength(0)
  })

  test('F9 the grantee is stored lower case whatever the spelling of the event', async () => {
    await delegateGrant(2, GRANTEE.toUpperCase())
    expect((await rows())[0].grantee).toBe(GRANTEE)
    await revoke(3, GRANTEE.toUpperCase())
    expect((await rows())[1].end_reason).toBe('REVOKED')
  })

  test('F8 a second revoke of an ended key halts', async () => {
    await delegateGrant(2)
    await revoke(3)
    await expect(revoke(4)).rejects.toThrow('no live fee grant')
  })

  test('F5 a key reused after a revoke gets a new row', async () => {
    await delegateGrant(2)
    await revoke(3)
    await delegateGrant(4)
    expect((await rows()).map((r) => [r.entry_id, r.deleted])).toEqual([
      ['1', false],
      ['1', true],
      ['2', false],
    ])
  })
})

describe('set_vs_account_authorization and revoke_vs_account_authorization', () => {
  const vsItems = async () =>
    (await t.db('activity_items').where({ entity_type: 'VERIFIABLE_SERVICE', entity_key: '26' })) as Record<
      string,
      unknown
    >[]

  test('F10 the item is written when the entry is created later in the batch, and linked to its owner', async () => {
    const events = [
      de('set_vs_account_authorization', { vs_id: '26', vs_account: GRANTEE }),
      de('register_verifiable_service', { vs_id: '26', corporation_id: '7' }),
    ]
    await exec(vsAccountAuthorization, 3, events, 0)
    const list = await vsItems()
    expect(list).toHaveLength(1)
    expect(list[0]).toMatchObject({ event_type: 'set_vs_account_authorization', height: '3' })
    expect(JSON.stringify(list[0])).toContain('"7"')
  })

  test('F10 revoke_vs_account_authorization writes the same item', async () => {
    const events = [de('revoke_vs_account_authorization', { vs_id: '26', vs_account: GRANTEE })]
    await exec(vsAccountAuthorization, 3, events, 0)
    expect((await vsItems()).map((i) => i.event_type)).toEqual(['revoke_vs_account_authorization'])
  })
})

describe('fee payments', () => {
  const feeEvent = (payer: string, fee = '300uvna'): ChainEvent => ({
    type: 'tx',
    attrs: { fee, fee_payer: payer },
    msgIndex: null,
    mode: null,
    module: null,
    seq: 0,
  })

  async function pay(height: number, over: Partial<DecodedTx>, payer = account(9)): Promise<void> {
    const transaction = tx([feeEvent(payer)], {
      fee: [{ denom: 'uvna', amount: '300' }],
      feePayer: payer,
      ...over,
    })
    const event = transaction.events[0]
    await t.db.transaction(async (trx) => {
      const base = handlerCtx(
        t,
        trx,
        height,
        at(height),
        txBatch(null, { ante: true, msgIndex: null, events: [event], txIndex: over.index ?? 0 }),
        event
      )
      await onFee({ ...base, block: { ...base.block, txs: [transaction] } })
    })
  }

  const payments = async () => (await t.db('fee_payment').orderBy('id')) as Record<string, unknown>[]

  test('P1 a transaction that names a fee granter has a row, one that names none has none', async () => {
    await pay(2, { feeGranter: account(4) })
    await pay(2, { index: 1 })
    await pay(2, { index: 2, feeGranter: account(5), declaredFeePayer: OTHER })
    const list = await payments()
    expect(list).toHaveLength(2)
    expect(list[0]).toMatchObject({
      height: '2',
      fee_granter: account(4),
      fee_payer: account(9),
      failed: false,
      sponsor_corporation_id: null,
      sponsor_paid: false,
      time_ns: at(2).toString(),
      fee: [{ denom: 'uvna', amount: '300' }],
    })
    expect(list[1]).toMatchObject({ grantee: OTHER, fee_granter: account(5) })
  })

  test('P2 a failed transaction keeps its row with failed true', async () => {
    await pay(2, { feeGranter: account(4), code: 5, codespace: 'sdk' })
    expect((await payments()).map((r) => r.failed)).toEqual([true])
  })

  test('P3 the row ids increase in processing order', async () => {
    await pay(2, { feeGranter: account(4) })
    await pay(2, { index: 1, feeGranter: account(4) })
    await pay(4, { feeGranter: account(4) })
    expect((await payments()).map((r) => [r.id, r.height])).toEqual([
      ['1', '2'],
      ['2', '2'],
      ['3', '4'],
    ])
  })

  test('P4 an upper-case spelling of the granter and payer is stored lower case', async () => {
    await pay(2, { feeGranter: account(4).toUpperCase() }, account(9).toUpperCase())
    expect(await payments()).toMatchObject([{ fee_granter: account(4), fee_payer: account(9) }])
  })
})

describe('genesis', () => {
  const seedCtx = (trx: unknown, initialHeight = 1) =>
    ({
      trx,
      store: t.store,
      genesis: { genesisTimeNs: G_TIME, initialHeight },
    }) as never

  const app = (extra: Record<string, unknown> = {}) => ({
    co: {
      corporations: [
        { id: '7', policy_address: account(7) },
        { id: '8', policy_address: account(8) },
      ],
    },
    td: { params: { max_gas_per_msg_type: [{ msg_type_url: '/b.Msg' }, { msg_type_url: '/a.Msg' }] } },
    de: {
      delegate_authorizations: [{ corporation_id: '7', delegate: GRANTEE }],
      fee_grants: [
        {
          grantor_corporation_id: '7',
          grantee: GRANTEE,
          msg_types: ['MSG_TYPE_A'],
          spend_limit: [{ denom: 'uvna', amount: '1' }],
        },
        { grantor_corporation_id: '7', grantee: OTHER, msg_types: [], spend_limit: [], period: '60s' },
        { grantor_corporation_id: '7', grantee: account(5), expiration: isoOf(G_TIME - SEC), spend_limit: [] },
        { grantor_corporation_id: '7', grantee: account(6), expiration: isoOf(G_TIME), spend_limit: [] },
      ],
      sponsorships: [
        {
          sponsor_corporation_id: '7',
          sponsored_corporation_id: '8',
          covers_fees: true,
          fee_spend_limit: [{ denom: 'uvna', amount: '9' }],
          period: '30s',
          expiration: isoOf(at(500)),
        },
        { sponsor_corporation_id: '8', sponsored_corporation_id: '7', covers_fees: false },
      ],
      ...extra,
    },
  })

  test('G1 the kind is DELEGATE when a delegate authorization has the key, else VS_ACCOUNT', async () => {
    const out = await t.db.transaction((trx) => seedFeeGrants(app(), seedCtx(trx)))
    const kinds = Object.fromEntries(out.map((r) => [r.key, r.fields.kind]))
    expect(kinds[`7/${GRANTEE}`]).toBe('DELEGATE')
    expect(kinds[`7/${OTHER}`]).toBe('VS_ACCOUNT')
  })

  test('A2 every fee_grants entry is imported, an ended one included', async () => {
    const out = await t.db.transaction((trx) => seedFeeGrants(app(), seedCtx(trx)))
    const keys = out.map((r) => r.key)
    expect(keys).toContain(`7/${account(5)}`)
    expect(keys).toContain(`7/${account(6)}`)
  })

  const ended = (grantee: string) => ({
    grantor_corporation_id: '7',
    grantee,
    msg_types: [],
    spend_limit: [],
    expiration: isoOf(G_TIME - SEC),
  })

  test.each([
    1, 100,
  ])('the slot of a fee-covering sponsorship is not seeded from fee_grants at height %i', async (initialHeight) => {
    const state = app({ fee_grants: [ended(account(8)), ended(account(9))] })
    const out = await t.db.transaction((trx) => seedFeeGrants(state, seedCtx(trx, initialHeight)))
    expect(out.map((r) => r.key)).toEqual([`7/${account(9)}`])
  })

  test('G2 genesis rows carry the genesis time and height as their origin', async () => {
    const out = await t.db.transaction((trx) => seedFeeGrants(app(), seedCtx(trx, 1)))
    for (const r of out) expect(r.fields).toMatchObject({ granted_at: G_TIME, granted_height: 1 })
  })

  test('G4 the seeder leaves the sponsorships to the sponsorship unit', async () => {
    const out = await t.db.transaction((trx) => seedFeeGrants(app(), seedCtx(trx)))
    expect(out.some((r) => r.fields.kind === 'SPONSORSHIP')).toBe(false)
    expect(out.length).toBe(4)
  })
})
