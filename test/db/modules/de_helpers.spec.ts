import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { setPolicy } from '../../../src/core/store/policy_map'
import type { Fields } from '../../../src/core/types'
import { CORPORATION } from '../../../src/modules/co/entities'
import {
  DELEGATE_AUTHORIZATION,
  FEE_GRANT,
  feeGrantRoute,
  nextSponsorFailureId,
  SPONSOR_FAILURE,
  SPONSORSHIP,
  sponsorshipRoute,
  vsEntriesOfAccount,
} from '../../../src/modules/de/entities'
import { sponsorBefore } from '../../../src/modules/de/fee_payer'
import { feePaymentJson, insertFeePayment } from '../../../src/modules/de/fee_payment'
import { compositeOf } from '../../../src/modules/de/values'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { SEC, T0 } from '../../fixtures/core/apply/blocks'
import { expectRegistryShape } from '../../helper/registry_shape'
import { account } from '../../unit/modules/de/helpers'
import { blockCtx, openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const P1 = account(1)
const P2 = account(2)

const corporation = (id: number, policy: string, sponsor: number | null): Fields => ({
  id,
  policy_address: policy,
  created: T0,
  language: 'en',
  vs_id: id,
  active_version: 1,
  sponsor_corporation_id: sponsor,
  accepted_ngf_version: 1,
  acceptance_deadline: null,
  modified: T0,
})

const sponsorship = (sponsor: number, sponsored: number, over: Fields = {}): Fields => ({
  sponsor_corporation_id: sponsor,
  sponsored_corporation_id: sponsored,
  msg_types: [],
  spend_limit: [],
  expiration: null,
  period: null,
  covers_fees: true,
  fee_spend_limit: [],
  created: T0,
  last_raised_at: null,
  last_raised_height: null,
  ...over,
})

async function putCorporation(id: number, policy: string, sponsor: number | null, height = 1): Promise<void> {
  await t.db.transaction(async (trx) => {
    await t.store.newEntry(trx, CORPORATION, String(id))
    await t.store.write(trx, CORPORATION, id, height, corporation(id, policy, sponsor))
    await setPolicy(trx, { policyAddress: policy, groupId: id, corporationId: id, height })
  })
}

async function putSponsorship(sponsor: number, sponsored: number, over: Fields = {}, height = 1): Promise<number> {
  return t.db.transaction(async (trx) => {
    const key = compositeOf(sponsor, sponsored)
    const entry = await t.store.newEntry(trx, SPONSORSHIP, key)
    await t.store.write(trx, SPONSORSHIP, entry, height, sponsorship(sponsor, sponsored, over))
    return entry
  })
}

const before = (granter: string, height: number, timeNs: bigint) =>
  t.db.transaction((trx) => sponsorBefore({ trx, store: t.store }, granter, height, timeNs))

describe('sponsorBefore', () => {
  beforeEach(async () => {
    await putCorporation(1, P1, null)
    await putCorporation(2, P2, 1)
  })

  test('the elected sponsor with a live fee-covering sponsorship is the sponsor, with its policy address', async () => {
    await putSponsorship(1, 2)
    expect(await before(P2, 5, at(5))).toEqual({ sponsorCorporationId: '1', sponsorPolicy: P1 })
  })

  test('an address that is no corporation policy has none', async () => {
    await putSponsorship(1, 2)
    expect(await before(account(9), 5, at(5))).toEqual({ sponsorCorporationId: null, sponsorPolicy: null })
  })

  test('a corporation that elected nobody has none', async () => {
    await putSponsorship(1, 2)
    expect(await before(P1, 5, at(5))).toEqual({ sponsorCorporationId: null, sponsorPolicy: null })
  })

  test('a sponsorship that does not cover fees has none', async () => {
    await putSponsorship(1, 2, { covers_fees: false })
    expect((await before(P2, 5, at(5))).sponsorCorporationId).toBeNull()
  })

  test('a sponsorship with no row has none', async () => {
    expect((await before(P2, 5, at(5))).sponsorCorporationId).toBeNull()
  })

  test('an expired sponsorship has none, a periodic one and one yet to expire have it', async () => {
    await putSponsorship(1, 2, { expiration: at(3) })
    expect((await before(P2, 5, at(5))).sponsorCorporationId).toBeNull()
    expect((await before(P2, 5, at(2))).sponsorCorporationId).toBe('1')
    expect((await before(P2, 5, at(3))).sponsorCorporationId).toBeNull()
  })

  test('a periodic sponsorship is live past its expiration', async () => {
    await putSponsorship(1, 2, { expiration: at(3), period: 3600 })
    expect((await before(P2, 5, at(50))).sponsorCorporationId).toBe('1')
  })

  test('A3 the state is read as of the height: a sponsorship of an earlier transaction of the block counts', async () => {
    await putSponsorship(1, 2, {}, 5)
    expect((await before(P2, 4, at(4))).sponsorCorporationId).toBeNull()
    expect((await before(P2, 5, at(5))).sponsorCorporationId).toBe('1')
  })

  test('another spelling of the granter finds the policy', async () => {
    await putSponsorship(1, 2)
    expect((await before(P2.toUpperCase(), 5, at(5))).sponsorCorporationId).toBe('1')
  })
})

describe('fee payments', () => {
  const row = (txIdx: number) => ({
    height: 7,
    txIdx,
    timeNs: at(7) + 5n,
    txHash: 'abcd',
    fee: [{ denom: 'uvna', amount: '100' }],
    feePayer: P1,
    payerCorporationId: 1,
    feeGranter: P2,
    granterCorporationId: null,
    sponsorCorporationId: 3,
    sponsorPaid: true,
    grantee: account(5),
    failed: false,
  })

  test('ids count up from 1 in insertion order', async () => {
    const ids = await t.db.transaction(async (trx) => [
      await insertFeePayment(trx, row(0)),
      await insertFeePayment(trx, row(1)),
      await insertFeePayment(trx, { ...row(2), height: 8 }),
    ])
    expect(ids).toEqual([1, 2, 3])
  })

  test('DE-QRY-7 the object of a stored row has the registry shape', async () => {
    await t.db.transaction((trx) => insertFeePayment(trx, row(0)))
    const stored = (await t.db('fee_payment').first()) as Record<string, unknown>
    const json = feePaymentJson(stored)
    expect(json).toMatchObject({
      id: '1',
      height: '7',
      tx_hash: 'ABCD',
      fee: [{ denom: 'uvna', amount: '100' }],
      payer_corporation_id: '1',
      granter_corporation_id: null,
      sponsor_corporation_id: '3',
      sponsor_paid: true,
      failed: false,
    })
    expectRegistryShape('FeePayment', json as Record<string, unknown>, { milestone: 'M4', closed: true })
  })

  test('one row per (height, tx_idx)', async () => {
    await t.db.transaction((trx) => insertFeePayment(trx, row(0)))
    await expect(t.db.transaction((trx) => insertFeePayment(trx, row(0)))).rejects.toThrow()
  })
})

describe('sponsor failures and routing', () => {
  test('the next failure id is one above the highest row, 1 for none', async () => {
    expect(await t.db.transaction((trx) => nextSponsorFailureId({ trx }))).toBe(1)
    await t.db.transaction(async (trx) => {
      await t.store.write(trx, SPONSOR_FAILURE, 4, 1, {
        id: 4,
        sponsor_corporation_id: 1,
        sponsored_corporation_id: 2,
        msg_type: 'MSG_TYPE_X',
        totals: [],
        origin: 'TX',
        height: 1,
        time: T0,
        tx_hash: null,
        msg_index: null,
        proposal_id: null,
        msg: null,
        msg_type_url: null,
      })
    })
    expect(await t.db.transaction((trx) => nextSponsorFailureId({ trx }))).toBe(5)
  })

  const vsRow = (id: number, corp: number, account_: string) => ({
    entry_id: id,
    valid_from: 1,
    id,
    corporation_id: corp,
    vid: `vid${id}`,
    vs_account: account_,
    msg_types: [],
    spend_limit: '[]',
    fee_spend_limit: '[]',
    created: 1,
    modified: 1,
  })

  test('the services whose vs_account is the grantee, as of the height', async () => {
    await t.db('verifiable_service_v').insert([vsRow(1, 1, P1), vsRow(2, 1, P2), vsRow(3, 2, P1)])
    await t.db('verifiable_service_v').where('entry_id', 3).update({ valid_to: 4 })
    const find = (a: string, h: number) => t.db.transaction((trx) => vsEntriesOfAccount({ trx }, a, h))
    expect(await find(P1, 3)).toEqual([1, 3])
    expect(await find(P1, 4)).toEqual([1])
    expect(await find(account(9), 4)).toEqual([])
  })

  test('the fee grant routes to every entry of its corporation, its grantee account and the services of the grantee', async () => {
    await t.db('verifiable_service_v').insert([vsRow(1, 1, P1)])
    const entry = {
      entryId: 1,
      key: '1',
      validFrom: 2,
      validTo: null,
      fields: { grantor_corporation_id: 1, grantee: P1.toUpperCase() },
    }
    const routing = await t.db.transaction(async (trx) =>
      feeGrantRoute(blockCtx(t, trx, 2, at(2)), entry as never, {} as never)
    )
    expect(routing).toMatchObject({ corporationIds: [1], corpAll: true, vsIds: [1], accounts: [P1], network: false })
  })

  test('the sponsorship routes to both corporations', async () => {
    const entry = { entryId: 1, key: '1/2', validFrom: 2, validTo: null, fields: sponsorship(1, 2) }
    const routing = await t.db.transaction(async (trx) =>
      sponsorshipRoute(blockCtx(t, trx, 2, at(2)), entry as never, {} as never)
    )
    expect(routing).toMatchObject({ corporationIds: [1, 2], corpAll: true, accounts: [] })
  })

  test('the entities are all registered as tables by the migration', async () => {
    for (const def of [DELEGATE_AUTHORIZATION, FEE_GRANT, SPONSORSHIP, SPONSOR_FAILURE, VERIFIABLE_SERVICE])
      expect(await t.db.schema.hasTable(`${def.table}_v`)).toBe(true)
  })
})
