import { toBech32 } from '@cosmjs/encoding'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { DecodedMsg } from '../../../src/core/types'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY } from '../../fixtures/entities'
import { chainEvent, handlerCtx, openTestDb, type TestDb, txBatch } from './harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb()
})
afterEach(async () => {
  await t.close()
})

const T0 = 1764597200n * 1000000000n
const acct = (n: number) => toBech32('verana', new Uint8Array(20).fill(n))
const msg = (typeUrl: string, value: Record<string, unknown>): DecodedMsg => ({ typeUrl, value, inner: null })

async function accountsOf(
  m: DecodedMsg | null,
  over: Parameters<typeof txBatch>[1] = {},
  def = NUMERIC_ENTITY,
  key = '7',
  fields: Record<string, unknown> = { name: 'a' }
) {
  await t.db.transaction(async (trx) => {
    const source = handlerCtx(t, trx, 5, T0, txBatch(m, over), chainEvent('e', { module: 'vs', msg_index: '0' }))
    await t.items.emit(source, def, 7, key, fields)
    await t.items.flush(trx)
  })
  const row = await t.db('activity_items').orderBy('id', 'desc').first()
  return row.accounts as string[]
}

// S7 accounts at write time (L5193-5200)
describe('accounts of an item at write time', () => {
  test('the signer of the message', async () => {
    expect(await accountsOf(msg('/verana.vs.v1.MsgRegisterVerifiableService', { signer: acct(1) }))).toEqual([acct(1)])
  })

  test('x/group actors: admin, proposers, voter, executor, address', async () => {
    const g = (name: string, value: Record<string, unknown>) => msg(`/cosmos.group.v1.${name}`, value)
    expect(await accountsOf(g('MsgUpdateGroupMembers', { admin: acct(2) }))).toEqual([acct(2)])
    expect(await accountsOf(g('MsgSubmitProposal', { proposers: [acct(4), acct(3)] }))).toEqual(
      [acct(3), acct(4)].sort()
    )
    expect(await accountsOf(g('MsgVote', { voter: acct(5) }))).toEqual([acct(5)])
    expect(await accountsOf(g('MsgExec', { executor: acct(6) }))).toEqual([acct(6)])
    expect(await accountsOf(g('MsgLeaveGroup', { address: acct(7) }))).toEqual([acct(7)])
  })

  test('the inner message of a PROPOSAL item', async () => {
    const inner = msg('/cosmos.group.v1.MsgUpdateGroupMetadata', { admin: acct(8) })
    expect(await accountsOf(inner, { origin: 'PROPOSAL', proposalId: '3' })).toEqual([acct(8)])
  })

  test('the policy signer of a PROPOSAL item whose message names no signer', async () => {
    const inner = msg('/verana.vs.v1.MsgRegisterVerifiableService', { corporation: 'c' })
    expect(await accountsOf(inner, { origin: 'PROPOSAL', proposalId: '3', signer: acct(11) })).toEqual([acct(11)])
    const row = await t.db('activity_items').orderBy('id', 'desc').first()
    expect(row.signer).toBe(acct(11))
  })

  test('the signer given by the batch, bech32 only, lower case, once', async () => {
    const upper = acct(9).toUpperCase()
    expect(await accountsOf(msg('/verana.vs.v1.MsgRegisterVerifiableService', { signer: 'not-an-address' }))).toEqual(
      []
    )
    expect(
      await accountsOf(msg('/verana.vs.v1.MsgRegisterVerifiableService', { signer: upper }), { signer: upper })
    ).toEqual([acct(9)])
    const dup = msg('/cosmos.group.v1.MsgVote', { voter: acct(9), signer: acct(9) })
    expect(await accountsOf(dup)).toEqual([acct(9)])
  })

  test('a module account stays next to the message accounts; an ante item adds none', async () => {
    const m = msg('/verana.de.v1.MsgGrantDelegateAuthorization', { signer: acct(1) })
    const both = await accountsOf(m, {}, COMPOSITE_ENTITY, `1/${acct(10)}`, { limit: '1' })
    expect(both).toEqual([acct(1), acct(10)].sort())
    expect(await accountsOf(null, { ante: true })).toEqual([])
  })
})
