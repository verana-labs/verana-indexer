import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import {
  corporationOf,
  policyAt,
  policyOfCorporation,
  policyOfGroup,
  setPolicy,
} from '../../../src/core/store/policy_map'
import type { DecodedMsg } from '../../../src/core/types'
import { NUMERIC_ENTITY } from '../../fixtures/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from './harness'

let t: TestDb

const POLICY = 'verana1policyone'
const COUNCIL = 'verana1councilaccount'
const T0 = 1764597200n * 1000000000n

beforeEach(async () => {
  t = await openTestDb({ corporationOf })
})
afterEach(async () => {
  await t.close()
})

const set = (input: Parameters<typeof setPolicy>[1]) => t.db.transaction((trx) => setPolicy(trx, input))

describe('policy map (A2, A3, A4)', () => {
  test('a policy anchored to a corporation gives the corporation from that height on', async () => {
    await set({ policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
    expect(await corporationOf(t.db, POLICY, 9)).toBeNull()
    expect(await corporationOf(t.db, POLICY, 10)).toBe('4')
    expect(await corporationOf(t.db, POLICY, 1000)).toBe('4')
  })

  test('an unknown address gives null', async () => {
    expect(await corporationOf(t.db, 'verana1unknown', 100)).toBeNull()
  })

  test('the address is compared in lower case', async () => {
    await set({ policyAddress: POLICY.toUpperCase(), groupId: 5, corporationId: 4, height: 10 })
    expect(await corporationOf(t.db, POLICY, 10)).toBe('4')
    expect((await policyAt(t.db, POLICY.toUpperCase(), 10))?.policyAddress).toBe(POLICY)
  })

  test('the policy a group event records is anchored by the corporation of the same batch', async () => {
    await set({ policyAddress: POLICY, groupId: 5, height: 10 })
    expect(await corporationOf(t.db, POLICY, 10)).toBeNull()
    expect(await policyAt(t.db, POLICY, 10)).toBeNull()
    await set({ policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
    expect(await corporationOf(t.db, POLICY, 10)).toBe('4')
    expect(await policyAt(t.db, POLICY, 10)).toEqual({
      policyAddress: POLICY,
      groupId: 5,
      corporationId: 4,
      council: false,
      createdHeight: 10,
      anchoredHeight: 10,
    })
  })

  test('a later write does not move the group or the corporation', async () => {
    await set({ policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
    await set({ policyAddress: POLICY, groupId: 9, corporationId: 8, height: 20 })
    expect(await policyAt(t.db, POLICY, 20)).toMatchObject({ groupId: 5, corporationId: 4, anchoredHeight: 10 })
  })

  test('the council account has a group and no corporation', async () => {
    await set({ policyAddress: COUNCIL, groupId: 1, council: true, height: 1 })
    expect(await corporationOf(t.db, COUNCIL, 5)).toBeNull()
    expect(await policyAt(t.db, COUNCIL, 5)).toMatchObject({ groupId: 1, corporationId: null, council: true })
  })

  test('the group and the corporation find their policy', async () => {
    await set({ policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
    expect((await policyOfGroup(t.db, 5, 10))?.policyAddress).toBe(POLICY)
    expect((await policyOfCorporation(t.db, 4, 10))?.policyAddress).toBe(POLICY)
    expect(await policyOfGroup(t.db, 5, 9)).toBeNull()
    expect(await policyOfGroup(t.db, 6, 99)).toBeNull()
  })
})

describe('corporationOf in the item writer (A2)', () => {
  const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

  async function emit(batchMsg: DecodedMsg | null, over: Parameters<typeof txBatch>[1] = {}, height = 20) {
    return t.db.transaction(async (trx) => {
      const ctx = handlerCtx(t, trx, height, T0, txBatch(batchMsg, over), chainEvent('x', {}))
      return t.items.emit(ctx, NUMERIC_ENTITY, 7, '7', { name: 'a' })
    })
  }

  beforeEach(async () => {
    await set({ policyAddress: POLICY, groupId: 5, corporationId: 4, height: 10 })
  })

  test('a message that names its corporation by policy address gives that corporation', async () => {
    const item = await emit(
      msg('/verana.vs.v1.MsgRotateVerifiableIdentifier', { corporation: POLICY, signer: 'verana1delegate' }),
      {
        signer: 'verana1delegate',
      }
    )
    expect(item.corporationId).toBe('4')
  })

  test('a signer that is a policy gives its corporation', async () => {
    const item = await emit(msg('/verana.vs.v1.MsgRotateVerifiableIdentifier', { signer: POLICY }), { signer: POLICY })
    expect(item.corporationId).toBe('4')
  })

  test('a proposal item has the executing policy as signer', async () => {
    const item = await emit(msg('/verana.vs.v1.MsgRotateVerifiableIdentifier', {}), {
      origin: 'PROPOSAL',
      proposalId: '2',
      signer: POLICY,
    })
    expect(item.corporationId).toBe('4')
  })

  test('an unknown policy gives null, and a named corporation is not replaced by the signer', async () => {
    expect(
      (await emit(msg('/verana.x', { signer: 'verana1other' }), { signer: 'verana1other' })).corporationId
    ).toBeNull()
    const named = await emit(msg('/verana.x', { corporation: 'verana1other', signer: POLICY }), { signer: POLICY })
    expect(named.corporationId).toBeNull()
  })

  test('the lookup is at the height of the item', async () => {
    expect((await emit(msg('/verana.x', { signer: POLICY }), { signer: POLICY }, 9)).corporationId).toBeNull()
    expect((await emit(msg('/verana.x', { signer: POLICY }), { signer: POLICY }, 10)).corporationId).toBe('4')
  })

  test('a numeric corporation id in the message is kept', async () => {
    const item = await emit(msg('/verana.x', { corporation: BigInt(9), signer: POLICY }), { signer: POLICY })
    expect(item.corporationId).toBe('9')
  })

  test('the id reaches the stored row and the routing column of the item stays the handler routing', async () => {
    await emit(msg('/verana.x', { signer: POLICY }), { signer: POLICY })
    await t.db.transaction((trx) => t.items.flush(trx))
    const row = await t.db('activity_items').first()
    expect(row.corporation_id).toBe('4')
    expect(row.corporation_ids).toEqual([])
  })
})
