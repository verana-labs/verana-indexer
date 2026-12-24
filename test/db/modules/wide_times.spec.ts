import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import type { Batch, ChainEvent, DecodedMsg, Fields, Handler, HandlerCtx } from '../../../src/core/types'
import { accreditationUnit } from '../../../src/modules/ac/accreditation'
import { syncShadow } from '../../../src/modules/ac/derived/u1_sync'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { delegateUnit } from '../../../src/modules/de/da'
import { openSlot, slotExpiry } from '../../../src/modules/de/slots'
import { DIGEST } from '../../../src/modules/di/entities'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { blankRow } from '../../helper/blank_row'
import { account } from '../../unit/modules/de/helpers'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from '../core/harness'

const SEC = 1_000_000_000n
const T0 = 1_800_000_000n * SEC
const timeAt = (height: number): bigint => T0 + BigInt(height) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')
const LAST_SECOND = 253_402_300_799n * SEC
const LARGEST = LAST_SECOND + 999_999_999n
const FIRST = -62_135_596_800n * SEC
const END_OF_9999 = '9999-12-31T23:59:59Z'

describe('the store keeps every time from year 1 to year 9999', () => {
  let t: TestDb
  beforeEach(async () => {
    t = await openTestDb({}, [DIGEST])
  })
  afterEach(async () => {
    await t.close()
  })

  const put = async (set: Fields): Promise<number> => {
    const id = await t.db.transaction(async (trx) => {
      const entry = await t.store.newEntry(trx, DIGEST, `d${Math.random()}`)
      await t.store.write(trx, DIGEST, entry, 5, blankRow(DIGEST, { source: 'STORE_DIGEST', ...set }))
      return entry
    })
    return id
  }

  test('the largest time and the smallest one come back as the same bigint', async () => {
    const one = await put({ created: FIRST, expires: LARGEST })
    const two = await put({ created: LARGEST, expires: FIRST })
    expect((await t.store.get(t.db, DIGEST, one, 5))?.fields).toMatchObject({ created: FIRST, expires: LARGEST })
    expect((await t.store.get(t.db, DIGEST, two, 5))?.fields).toMatchObject({ created: LARGEST, expires: FIRST })
    expect(DIGEST.fields.find((f) => f.name === 'expires')?.encode(LARGEST)).toBe('9999-12-31T23:59:59Z')
  })

  test('a list filtered by a time field compares past 2262', async () => {
    await put({ expires: 7_000_000_000n * SEC })
    const late = await put({ expires: LAST_SECOND })
    const found = await t.store.list(t.db, DIGEST, { equals: { expires: LAST_SECOND } }, 5, { limit: 10 })
    expect(found.map((v) => v.entryId)).toEqual([late])
  })
})

describe('an accreditation that ends in year 9999', () => {
  let t: TestDb
  const MSG: DecodedMsg = { typeUrl: '/verana.ac.v1.Msg', value: {}, inner: null }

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

  const create = async (height: number, id: number, until: bigint): Promise<void> => {
    const event: ChainEvent = chainEvent(
      'create_root_accreditation',
      {
        accreditation_id: String(id),
        schema_id: '3',
        vs_id: '7',
        role: 'ECOSYSTEM',
        now: iso(timeAt(height)),
        effective_from: iso(timeAt(height)),
      },
      { module: 'ac' }
    )
    const batch: Batch = txBatch(
      { ...MSG, value: { validation_fees: '10', issuance_fees: '5', effective_until: iso(until) } },
      { txHash: 'AB12', events: [event] }
    )
    const handler = accreditationUnit.handlers?.['ac/create_root_accreditation'] as Handler
    await t.db.transaction(async (trx) => {
      const ctx: HandlerCtx = handlerCtx(t, trx, height, timeAt(height), batch, event)
      await handler(ctx)
      await t.items.flush(trx)
    })
  }

  test('effective_until is stored and its copy in the shadow holds the same time', async () => {
    await create(10, 1, LAST_SECOND)
    const version = await t.store.get(t.db, ACCREDITATION, 1, 10)
    expect(version?.fields.effective_until).toBe(LAST_SECOND)
    await t.db.transaction((trx) => syncShadow(trx, { height: 10, timeNs: timeAt(10), afterNs: timeAt(9) }))
    const shadow = await t.db('accreditation_shadow').where('entry_id', '1').first()
    expect(shadow.effective_until).toBe(LAST_SECOND.toString())
    expect(shadow.effective_from).toBe(timeAt(10).toString())
  })
})

describe('a delegation that expires in year 9999', () => {
  let t: TestDb
  beforeEach(async () => {
    t = await openTestDb()
    await t.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1000))
  })
  afterEach(async () => {
    await t.close()
  })

  test('the delegate authorization keeps its expiration', async () => {
    const delegate = account(7)
    const event: ChainEvent = chainEvent(
      'grant_delegate_authorization',
      { corporation_id: '1', delegate },
      { module: 'de' }
    )
    const msg: DecodedMsg = {
      typeUrl: '/verana.de.v1.MsgGrantDelegateAuthorization',
      value: {
        corporationId: '1',
        delegate,
        msgTypes: ['MSG_TYPE_REGISTER_VERIFIABLE_SERVICE'],
        authzSpendLimit: [{ denom: 'uvna', amount: '500' }],
        authzSpendLimitPeriod: '3600s',
        expiration: END_OF_9999,
      },
      inner: null,
    }
    const handler = delegateUnit.handlers['de/grant_delegate_authorization'] as Handler
    await t.db.transaction(async (trx) => {
      await handler(handlerCtx(t, trx, 10, timeAt(10), txBatch(msg, { events: [event] }), event))
      await t.items.flush(trx)
    })
    const row = await t.db('delegate_authorization_v').whereNull('valid_to').first()
    expect(row.expiration).toBe(LAST_SECOND.toString())
  })

  test('the slot of a fee allowance that ends in year 9999 is due at that time', async () => {
    await t.db.transaction((trx) => openSlot(trx, account(1), account(2), 10, LAST_SECOND))
    const row = await t.db('feegrant_slot').first()
    expect(row.expires_at).toBe(LAST_SECOND.toString())
    expect(await t.db.transaction((trx) => slotExpiry.nextDue(trx))).toBe(LAST_SECOND)
  })
})
