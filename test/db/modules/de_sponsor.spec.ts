import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import type { ChainEvent, DecodedMsg, Handler } from '../../../src/core/types'
import { CORPORATION } from '../../../src/modules/co/entities'
import { FEE_GRANT, SPONSORSHIP } from '../../../src/modules/de/entities'
import { grantFeeAllowance, revokeFeeAllowance } from '../../../src/modules/de/fee_rows'
import { seedFeeGrants } from '../../../src/modules/de/fee_seed'
import { seedSponsorships, sponsorUnit } from '../../../src/modules/de/sponsor'
import { seedTdParams, TD_PARAMS_ENTITY } from '../../../src/modules/td/params'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

let t: TestDb

const SEC = 1_000_000_000n
const T0 = 1_800_000_000n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC + 123_456_789n
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const addr = (n: number): string => toBech32('verana', new Uint8Array(32).fill(n))
const URLS = ['/verana.vs.v1.MsgRegisterVerifiableService', '/verana.ec.v1.MsgCreateEcosystem']
const uvna = (n: number) => [{ denom: 'uvna', amount: String(n) }]

const grantH = sponsorUnit.handlers['de/grant_sponsorship']
const revokeH = sponsorUnit.handlers['de/revoke_sponsorship']
const failH = sponsorUnit.handlers['de/sponsor_could_not_pay']
const setH = sponsorUnit.handlers['co/set_sponsor']

beforeEach(async () => {
  t = await openTestDb()
  await t.db.transaction(async (trx) => {
    await ensureBlockPartitions(trx, 1, 1000)
    for (const id of [1, 2, 3])
      await t.store.write(trx, CORPORATION, id, 1, {
        id,
        policy_address: addr(id),
        created: T0,
        language: 'en',
        vs_id: id,
        active_version: 1,
        sponsor_corporation_id: null,
        accepted_ngf_version: 1,
        acceptance_deadline: null,
        modified: T0,
      })
    const td = seedTdParams({
      td: {
        params: {
          trust_deposit_rate: '0.05',
          main_fiat_currency: 'USD',
          tu_peg_value_genesis: '100',
          tu_decay_rate: '0.001',
          epoch_length: '60s',
          vua_reward_rate: '0.05',
          vna_total_supply: '1000',
          network_gas_price: '0.00000025',
          max_gas_per_msg_type: URLS.map((u) => ({ msg_type_url: u, max_gas: '1000' })),
        },
      },
    })[0]
    const entry = await t.store.newEntry(trx, TD_PARAMS_ENTITY, 'td')
    await t.store.write(trx, TD_PARAMS_ENTITY, entry, 1, td.fields)
  })
})
afterEach(async () => {
  await t.close()
})

const msg = (name: string, value: Record<string, unknown>): DecodedMsg => ({
  typeUrl: `/verana.de.v1.${name}`,
  value,
  inner: null,
})

async function run(
  handler: Handler,
  height: number,
  type: string,
  attrs: Record<string, string>,
  decoded: DecodedMsg | null,
  over: { origin?: 'TX' | 'PROPOSAL'; txHash?: string | null; module?: string; msgIndex?: number | null } = {}
): Promise<void> {
  const event: ChainEvent = chainEvent(type, attrs, { module: over.module ?? 'de' })
  await t.db.transaction(async (trx) => {
    const ctx = handlerCtx(
      t,
      trx,
      height,
      timeAt(height),
      txBatch(decoded, {
        events: [event],
        origin: over.origin ?? 'PROPOSAL',
        txHash: over.txHash === undefined ? 'D3A1' : over.txHash,
        msgIndex: over.msgIndex === undefined ? 0 : over.msgIndex,
        proposalId: over.origin === 'TX' ? null : '7',
      }),
      event
    )
    await handler(ctx)
    await t.items.flush(trx)
  })
}

const terms = (over: Record<string, unknown> = {}) => ({
  sponsoredCorporationId: '2',
  msgTypes: ['MSG_TYPE_CREATE_ECOSYSTEM'],
  spendLimit: uvna(5),
  ...over,
})

const grant = (height: number, value: Record<string, unknown>, create = true, sponsored = '2') =>
  run(
    grantH,
    height,
    'grant_sponsorship',
    {
      sponsor_corporation_id: '1',
      sponsored_corporation_id: sponsored,
      ...(create ? { now: iso(timeAt(height)) } : {}),
    },
    msg('MsgGrantSponsorship', { sponsoredCorporationId: sponsored, ...value })
  )

const revoke = (height: number, cleared: boolean, sponsored = '2', origin: 'TX' | 'PROPOSAL' = 'TX') =>
  run(
    revokeH,
    height,
    'revoke_sponsorship',
    { sponsor_corporation_id: '1', sponsored_corporation_id: sponsored, sponsor_cleared: String(cleared) },
    msg('MsgRevokeSponsorship', { sponsoredCorporationId: sponsored }),
    { origin }
  )

const spRows = () => t.db('sponsorship_v').orderBy(['entry_id', 'valid_from'])
const fgRows = () => t.db('fee_grant_v').orderBy(['entry_id', 'valid_from'])
const items = (type: string) => t.db('activity_items').where('entity_type', type).orderBy('id')

describe('S1 S2 grant_sponsorship with now creates the sponsorship', () => {
  test('the terms come from the message, created is the block time with its sub-second part, no raise yet', async () => {
    await grant(10, terms({ expiration: '2026-12-16T10:46:24.950424555Z', period: '60s' }))
    const rows = await spRows()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({
      entry_id: '1',
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM'],
      spend_limit: uvna(5),
      expiration: String(1797417984n * SEC + 950424555n),
      period: '60',
      covers_fees: false,
      fee_spend_limit: [],
      created: String(timeAt(10)),
      last_raised_at: null,
      last_raised_height: null,
      deleted: false,
    })
  })

  test('S16 one SPONSORSHIP item keyed sponsor/sponsored carries the whole state', async () => {
    await grant(10, terms())
    const out = await items('SPONSORSHIP')
    expect(out).toHaveLength(1)
    expect(out[0]).toMatchObject({
      entity_key: '1/2',
      origin: 'PROPOSAL',
      height: '10',
      event_type: 'grant_sponsorship',
    })
    expect(Object.keys(out[0].changes).sort()).toEqual(
      [
        'covers_fees',
        'created',
        'expiration',
        'fee_spend_limit',
        'msg_types',
        'period',
        'sponsor_corporation_id',
        'sponsored_corporation_id',
        'spend_limit',
      ].sort()
    )
    expect(out[0].changes.created).toBe(iso(timeAt(10)).replace('Z', '.123456789Z'))
    expect(out[0].previous).toEqual({})
  })

  test('S4 a sponsorship that does not cover fees has no fee grant', async () => {
    await grant(10, terms({ coversFees: false, feeSpendLimit: uvna(9) }))
    expect(await fgRows()).toHaveLength(0)
    expect((await spRows())[0].fee_spend_limit).toEqual([])
  })

  test('a creation while a live sponsorship holds the pair is refused', async () => {
    await grant(10, terms())
    await expect(grant(11, terms())).rejects.toThrow('is live')
  })
})

describe('S4 A9 the SPONSORSHIP fee grant of a sponsorship that covers fees', () => {
  test('a periodic allowance: fee limit, period and expiration, the urls of td max_gas_per_msg_type at the block', async () => {
    await grant(
      10,
      terms({ coversFees: true, feeSpendLimit: uvna(3), period: '60s', expiration: '2026-12-16T10:46:24Z' })
    )
    const rows = await fgRows()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({
      kind: 'SPONSORSHIP',
      grantor_corporation_id: '1',
      grantee: addr(2),
      msg_types: [],
      allowed_msg_type_urls: URLS,
      spend_limit: uvna(3),
      period: '60',
      expiration: String(1797417984n * SEC),
      granted_at: String(timeAt(10)),
      granted_height: '10',
      deleted: false,
    })
    const out = await items('FEE_GRANT')
    expect(out).toHaveLength(1)
    expect(out[0].entity_key).toBe(`1/${addr(2)}`)
  })

  test('without a period the allowance is basic and carries the expiration of the sponsorship', async () => {
    await grant(10, terms({ coversFees: true, feeSpendLimit: uvna(3), expiration: '2026-12-16T10:46:24Z' }))
    expect((await fgRows())[0]).toMatchObject({ period: null, expiration: String(1797417984n * SEC) })
  })

  test('with a period and no fee limit the allowance is basic with no expiration', async () => {
    await grant(10, terms({ coversFees: true, period: '60s', expiration: '2026-12-16T10:46:24Z' }))
    expect((await fgRows())[0]).toMatchObject({ period: null, expiration: null, spend_limit: [] })
  })
})

describe('S3 A8 a grant without now raises the live sponsorship in place', () => {
  test('the row keeps its id and created, takes the new terms and the block of the raise', async () => {
    await grant(10, terms())
    await grant(
      20,
      terms({ msgTypes: ['MSG_TYPE_CREATE_ECOSYSTEM', 'MSG_TYPE_REPAY_SLASH'], spendLimit: uvna(8) }),
      false
    )
    const rows = await spRows()
    expect(rows.map((r) => [r.entry_id, r.valid_from, r.valid_to])).toEqual([
      ['1', '10', '20'],
      ['1', '20', null],
    ])
    expect(rows[1]).toMatchObject({
      msg_types: ['MSG_TYPE_CREATE_ECOSYSTEM', 'MSG_TYPE_REPAY_SLASH'],
      spend_limit: uvna(8),
      created: String(timeAt(10)),
      last_raised_at: String(timeAt(20)),
      last_raised_height: '20',
    })
  })

  test('the raise item holds the changed terms and the raise marks, with the values before it', async () => {
    await grant(10, terms())
    await grant(20, terms({ spendLimit: uvna(8) }), false)
    const raise = (await items('SPONSORSHIP'))[1]
    expect(raise.changes).toEqual({
      spend_limit: uvna(8),
      last_raised_at: iso(timeAt(20)).replace('Z', '.123456789Z'),
      last_raised_height: '20',
    })
    expect(raise.previous).toEqual({ spend_limit: uvna(5), last_raised_at: null, last_raised_height: null })
  })

  test('a raise of a pair with no live sponsorship is refused', async () => {
    await expect(grant(20, terms(), false)).rejects.toThrow('raise of the unknown sponsorship')
  })

  test('S4 a raise updates the fee grant in place with the changed terms', async () => {
    await grant(10, terms({ coversFees: true, feeSpendLimit: uvna(3) }))
    await grant(20, terms({ coversFees: true, feeSpendLimit: uvna(6) }), false)
    const rows = await fgRows()
    expect(rows.map((r) => [r.entry_id, r.valid_from, r.valid_to, r.deleted])).toEqual([
      ['1', '10', '20', false],
      ['1', '20', null, false],
    ])
    expect(rows[1].spend_limit).toEqual(uvna(6))
    expect(rows[1].granted_height).toBe('10')
    const out = await items('FEE_GRANT')
    expect(out[1].changes).toEqual({ spend_limit: uvna(6) })
  })

  test('S3 a raise that sets covers_fees starts the fee grant', async () => {
    await grant(10, terms())
    expect(await fgRows()).toHaveLength(0)
    await grant(20, terms({ coversFees: true, feeSpendLimit: uvna(3) }), false)
    const rows = await fgRows()
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ kind: 'SPONSORSHIP', granted_height: '20', spend_limit: uvna(3) })
  })
})

describe('S5 revoke_sponsorship', () => {
  test('the sponsorship and its fee grant end REVOKED with the transaction', async () => {
    await grant(10, terms({ coversFees: true, feeSpendLimit: uvna(3) }))
    await revoke(30, false)
    const sp = (await spRows()).at(-1)
    expect(sp).toMatchObject({
      deleted: true,
      deleted_at: String(timeAt(30)),
      deleted_height: '30',
      end_reason: 'REVOKED',
      deleted_tx_hash: 'D3A1',
      spend_limit: uvna(5),
    })
    const fg = (await fgRows()).at(-1)
    expect(fg).toMatchObject({ deleted: true, end_reason: 'REVOKED', deleted_height: '30', deleted_tx_hash: 'D3A1' })
  })

  test('sponsor_cleared true clears the election of the sponsored corporation, false leaves it', async () => {
    await run(setH, 5, 'set_sponsor', { corporation_id: '2' }, msg('MsgSetSponsor', { sponsorCorporationId: '1' }), {
      module: 'co',
    })
    await grant(10, terms())
    await revoke(30, false)
    expect(
      (await t.db('corporation_v').where('entry_id', '2').whereNull('valid_to').first()).sponsor_corporation_id
    ).toBe('1')
    await grant(40, terms())
    await revoke(50, true)
    expect(
      (await t.db('corporation_v').where('entry_id', '2').whereNull('valid_to').first()).sponsor_corporation_id
    ).toBeNull()
    const out = await items('CORPORATION')
    expect(out.at(-1)).toMatchObject({ entity_key: '2', event_type: 'revoke_sponsorship' })
    expect(Object.keys(out.at(-1).changes).sort()).toEqual(['modified', 'sponsor_corporation_id'])
    expect(out.at(-1).changes.sponsor_corporation_id).toBeNull()
  })

  test('the items come in the order sponsorship, fee grant, corporation', async () => {
    await run(setH, 5, 'set_sponsor', { corporation_id: '2' }, msg('MsgSetSponsor', { sponsorCorporationId: '1' }), {
      module: 'co',
    })
    await grant(10, terms({ coversFees: true, feeSpendLimit: uvna(3) }))
    await t.db('activity_items').delete()
    await revoke(30, true)
    expect((await t.db('activity_items').orderBy('id')).map((r) => r.entity_type)).toEqual([
      'SPONSORSHIP',
      'FEE_GRANT',
      'CORPORATION',
    ])
  })

  test('a granted pair again after the revocation is a new row with a new id', async () => {
    await grant(10, terms())
    await revoke(30, false)
    await grant(40, terms({ spendLimit: uvna(9) }))
    const ids = [...new Set((await spRows()).map((r) => r.entry_id))]
    expect(ids).toEqual(['1', '2'])
    expect((await spRows()).at(-1)).toMatchObject({ entry_id: '2', created: String(timeAt(40)), deleted: false })
  })

  test('a revocation of a pair with no live sponsorship is refused', async () => {
    await expect(revoke(30, false)).rejects.toThrow('no live sponsorship')
  })
})

// the node keeps an expired entry when a sponsorship takes its slot, and removes it with a delegate authorization
describe('an expired delegate fee grant whose slot a sponsorship takes', () => {
  const de = (type: string, attrs: Record<string, string>) => chainEvent(type, attrs, { module: 'de' })
  async function fee(handler: Handler, height: number, events: ChainEvent[], decoded: DecodedMsg | null) {
    await t.db.transaction(async (trx) => {
      await handler(handlerCtx(t, trx, height, timeAt(height), txBatch(decoded, { events }), events[0]))
      await t.items.flush(trx)
    })
  }
  const feeGrant = (height: number) =>
    fee(
      grantFeeAllowance,
      height,
      [
        de('grant_fee_allowance', {
          grantor_corporation_id: '1',
          grantee: addr(2),
          msg_types: URLS[0],
          spend_limit: '5uvna',
        }),
        de('grant_delegate_authorization', { corporation_id: '1', delegate: addr(2) }),
      ],
      msg('MsgGrantDelegateAuthorization', { corporationId: '1', delegate: addr(2), expiration: iso(timeAt(5)) })
    )
  const feeRevoke = (height: number) =>
    fee(
      revokeFeeAllowance,
      height,
      [
        de('revoke_fee_allowance', { grantor_corporation_id: '1', grantee: addr(2) }),
        de('revoke_delegate_authorization', { corporation_id: '1', delegate: addr(2) }),
      ],
      null
    )
  const covering = () => grant(10, terms({ coversFees: true, feeSpendLimit: uvna(3) }))

  test('the later revoke_fee_allowance leaves the SPONSORSHIP row', async () => {
    await feeGrant(2)
    await covering()
    const before = await fgRows()
    await feeRevoke(20)
    expect(await fgRows()).toEqual(before)
    expect(before.at(-1)).toMatchObject({ kind: 'SPONSORSHIP', deleted: false })
  })

  test('after revoke_sponsorship it writes nothing, and a new grant starts a new row', async () => {
    await feeGrant(2)
    await covering()
    await revoke(15, false)
    const before = await fgRows()
    const written = (await items('FEE_GRANT')).length
    await feeRevoke(20)
    expect(await fgRows()).toEqual(before)
    expect(await items('FEE_GRANT')).toHaveLength(written)
    await feeGrant(25)
    expect((await fgRows()).at(-1)).toMatchObject({ kind: 'DELEGATE', deleted: false, granted_height: '25' })
  })

  const lastRow = async () => (await fgRows()).at(-1)

  test('an expired entry with no sponsorship is revoked as usual', async () => {
    await feeGrant(2)
    await feeRevoke(20)
    expect(await lastRow()).toMatchObject({ kind: 'DELEGATE', end_reason: 'REVOKED' })
  })

  test('a sponsorship without covers_fees leaves the row, which the revoke ends', async () => {
    await feeGrant(2)
    await grant(10, terms())
    await feeRevoke(20)
    expect(await lastRow()).toMatchObject({ kind: 'DELEGATE', end_reason: 'REVOKED' })
  })

  test('several sponsorship rounds, the last one without covers_fees', async () => {
    await feeGrant(2)
    await covering()
    await revoke(12, false)
    await grant(13, terms({ coversFees: true, feeSpendLimit: uvna(3) }))
    await revoke(15, false)
    await grant(16, terms())
    await revoke(17, false)
    const before = await fgRows()
    await feeRevoke(20)
    expect(await fgRows()).toEqual(before)
    expect(before.at(-1)).toMatchObject({ kind: 'SPONSORSHIP', end_reason: 'REVOKED' })
  })

  test('a new grant after the sponsorship is revoked as usual', async () => {
    await feeGrant(2)
    await covering()
    await revoke(15, false)
    await feeGrant(25)
    await feeRevoke(30)
    expect(await lastRow()).toMatchObject({ kind: 'DELEGATE', end_reason: 'REVOKED', granted_height: '25' })
  })

  describe('from an exported genesis', () => {
    const G = 1
    async function seed(sponsorships: Record<string, unknown>[]) {
      const state = {
        co: { corporations: [1, 2].map((id) => ({ id: String(id), policy_address: addr(id) })) },
        de: {
          delegate_authorizations: [{ corporation_id: '1', delegate: addr(2) }],
          fee_grants: [
            {
              grantor_corporation_id: '1',
              grantee: addr(2).toUpperCase(),
              msg_types: [],
              spend_limit: [],
              expiration: iso(T0 - SEC),
            },
          ],
          sponsorships,
        },
      }
      await t.db.transaction(async (trx) => {
        const ctx = {
          trx,
          store: t.store,
          genesis: { genesisTimeNs: T0, initialHeight: G },
          seeded: () => [1, 2].map((id) => ({ key: String(id), fields: { policy_address: addr(id) } })),
        } as never
        for (const r of [...(await seedFeeGrants(state, ctx)), ...(await seedSponsorships(state, ctx))]) {
          const def = r.entityType === FEE_GRANT.type ? FEE_GRANT : SPONSORSHIP
          const entry = await t.store.newEntry(trx, def, r.key)
          await t.store.write(trx, def, entry, G, r.fields)
        }
      })
    }
    const covered = {
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      covers_fees: true,
      created: iso(T0),
    }

    test('under a covering sponsorship the revoke leaves the row, before and after revoke_sponsorship', async () => {
      await seed([covered])
      await feeRevoke(10)
      expect(await lastRow()).toMatchObject({ kind: 'SPONSORSHIP', deleted: false })
      await revoke(15, false)
      await feeRevoke(20)
      expect(await lastRow()).toMatchObject({ kind: 'SPONSORSHIP', end_reason: 'REVOKED' })
    })

    test('with the sponsorship revoked before the export the entry is seeded and ends REVOKED', async () => {
      await seed([])
      await feeRevoke(20)
      expect(await lastRow()).toMatchObject({ kind: 'DELEGATE', end_reason: 'REVOKED' })
    })
  })

  test('a revoke for a grant the index never held halts', async () => {
    await expect(feeRevoke(20)).rejects.toThrow('revoke_fee_allowance: no live fee grant')
  })
})

describe('S16 co set_sponsor', () => {
  test('the elected sponsor is the sponsor of the message, 0 clears it', async () => {
    const set = (height: number, sponsor: string) =>
      run(
        setH,
        height,
        'set_sponsor',
        { corporation_id: '2' },
        msg('MsgSetSponsor', { sponsorCorporationId: sponsor }),
        {
          module: 'co',
        }
      )
    await set(5, '1')
    expect(
      (await t.db('corporation_v').where('entry_id', '2').whereNull('valid_to').first()).sponsor_corporation_id
    ).toBe('1')
    await set(6, '0')
    expect(
      (await t.db('corporation_v').where('entry_id', '2').whereNull('valid_to').first()).sponsor_corporation_id
    ).toBeNull()
    const out = await items('CORPORATION')
    expect(out.map((r) => r.changes.sponsor_corporation_id)).toEqual(['1', null])
  })
})

describe('a corporation the indexer does not hold halts, naming it', () => {
  test('set_sponsor of an unknown corporation', async () => {
    await expect(
      run(setH, 5, 'set_sponsor', { corporation_id: '9' }, msg('MsgSetSponsor', { sponsorCorporationId: '1' }), {
        module: 'co',
      })
    ).rejects.toThrow('set_sponsor: corporation 9 is not indexed')
  })

  test('revoke_sponsorship that clears an unknown sponsored corporation', async () => {
    await grant(10, terms({ sponsoredCorporationId: '2' }))
    await t.db('sponsorship_v').update({ sponsored_corporation_id: '9' })
    await t.db('sponsorship_keys').update({ key: '1/9' })
    await expect(revoke(11, true, '9')).rejects.toThrow('revoke_sponsorship: corporation 9 is not indexed')
  })

  test('grant_sponsorship that covers fees for an unknown sponsored corporation', async () => {
    await expect(
      grant(10, terms({ sponsoredCorporationId: '9', coversFees: true, feeSpendLimit: uvna(1) }), true, '9')
    ).rejects.toThrow('grant_sponsorship: corporation 9 is not indexed')
  })
})

describe('S12 sponsor_could_not_pay', () => {
  const fail = (height: number, attrs: Record<string, string>, over = {}) =>
    run(
      failH,
      height,
      'sponsor_could_not_pay',
      {
        sponsor_corporation_id: '1',
        sponsored_corporation_id: '2',
        msg_type: 'MSG_TYPE_REGISTER_VERIFIABLE_SERVICE',
        ...attrs,
      },
      { typeUrl: '/verana.vs.v1.MsgRegisterVerifiableService', value: {}, inner: null },
      over
    )

  test('a row per event with the batch columns, ids from 1 up', async () => {
    await fail(10, { totals: '3uusd,5uvna' }, { origin: 'TX' })
    await fail(11, {}, { origin: 'PROPOSAL', txHash: 'AB12', msgIndex: 2 })
    const rows = await t.db('sponsor_failure_v').orderBy('entry_id')
    expect(rows.map((r) => r.entry_id)).toEqual(['1', '2'])
    expect(rows[0]).toMatchObject({
      sponsor_corporation_id: '1',
      sponsored_corporation_id: '2',
      msg_type: 'MSG_TYPE_REGISTER_VERIFIABLE_SERVICE',
      totals: [
        { denom: 'uusd', amount: '3' },
        { denom: 'uvna', amount: '5' },
      ],
      origin: 'TX',
      height: '10',
      time_ns: String(timeAt(10)),
      tx_hash: 'D3A1',
      msg_index: 0,
      proposal_id: null,
      msg: 'MsgRegisterVerifiableService',
      msg_type_url: '/verana.vs.v1.MsgRegisterVerifiableService',
    })
    expect(rows[1]).toMatchObject({ totals: [], origin: 'PROPOSAL', tx_hash: 'AB12', msg_index: 2, proposal_id: '7' })
  })

  test.each([
    ['MSG_TYPE_CREATE_CREDENTIAL_SCHEMA', '/verana.cs.v1.MsgCreateCredentialSchema'],
    ['MSG_TYPE_ADD_GOVERNANCE_FRAMEWORK_DOCUMENT', '/verana.gf.v1.MsgAddGovernanceFrameworkDocument'],
    ['MSG_TYPE_STORE_DIGEST', '/verana.di.v1.MsgStoreDigest'],
    ['MSG_TYPE_UPDATE_VERIFIABLE_SERVICE', '/verana.vs.v1.MsgUpdateVerifiableService'],
  ])('a failure of %s is recorded with its message', async (msgType, typeUrl) => {
    await run(
      failH,
      10,
      'sponsor_could_not_pay',
      { sponsor_corporation_id: '1', sponsored_corporation_id: '2', msg_type: msgType, totals: '5uvna' },
      { typeUrl, value: {}, inner: null }
    )
    const [row] = await t.db('sponsor_failure_v')
    expect(row).toMatchObject({
      msg_type: msgType,
      msg: typeUrl.slice(typeUrl.lastIndexOf('.') + 1),
      msg_type_url: typeUrl,
      totals: uvna(5),
    })
  })

  test('one item per row, keyed by the row id, with no previous state', async () => {
    await fail(10, {})
    await fail(11, {})
    const out = await items('SPONSOR_FAILURE')
    expect(out.map((r) => r.entity_key)).toEqual(['1', '2'])
    expect(out[0].previous).toEqual({})
    expect(out[0].changes).toMatchObject({ id: '1', sponsor_corporation_id: '1', totals: [], msg_index: 0 })
  })
})
