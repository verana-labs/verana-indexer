import { describe, expect, test } from '@jest/globals'
import { splitBlock } from '../../../../src/core/batch/split'
import {
  action,
  authzExec,
  block,
  exec,
  groupExec,
  grp,
  lookupOf,
  msg,
  POLICY,
  submit,
  tx,
  vpr,
} from '../../../fixtures/core/batch/build'

const UNJAIL = '/cosmos.slashing.v1beta1.MsgUnjail'
const STORE = '/verana.di.v1.MsgStoreDigest'
const unjail = msg(UNJAIL, { validator_addr: 'veranavaloper1x' })
const store = msg(STORE, { signer: POLICY, digest: 'D1', vs_id: '5' })
const storeEv = vpr('di', 'store_digest', { digest: 'D1', vs_id: '5' }, 0)
const shape = (b: ReturnType<typeof splitBlock>) =>
  b.slice(1, -1).map((x) => [x.origin, x.msg?.typeUrl ?? null, x.proposalId, x.events.length])

describe('messages that emit no event (MsgUnjail)', () => {
  test('a top-level message has its own batch through the baseapp message event', () => {
    const out = splitBlock(block([tx([unjail], [action(UNJAIL)])]), lookupOf())
    expect(shape(out)).toEqual([['TX', UNJAIL, null, 1]])
  })

  test('an authz execution gets the executing batch, then one batch of the inner message with no events', () => {
    const out = splitBlock(block([tx([authzExec(unjail)], [action('/cosmos.authz.v1beta1.MsgExec')])]), lookupOf())
    expect(shape(out)).toEqual([
      ['TX', null, null, 1],
      ['TX', UNJAIL, null, 0],
    ])
  })

  test('an executed proposal gets a batch of its own for the message, as the proposal origin, signed by the policy', () => {
    const t = tx([groupExec(7)], [action('/cosmos.group.v1.MsgExec'), exec(7)])
    const out = splitBlock(block([t]), lookupOf({ '7': [unjail] }, POLICY))
    expect(shape(out)).toEqual([
      ['TX', '/cosmos.group.v1.MsgExec', null, 2],
      ['PROPOSAL', UNJAIL, '7', 0],
    ])
    expect(out[2].signer).toBe(POLICY)
  })

  test('its batch sits among the batches of the messages that emit events, in message order', () => {
    const t = tx([groupExec(7)], [action('/cosmos.group.v1.MsgExec'), storeEv, exec(7)])
    const out = splitBlock(block([t]), lookupOf({ '7': [unjail, store, unjail] }, POLICY))
    expect(shape(out).map((s) => [s[0], s[1]])).toEqual([
      ['PROPOSAL', UNJAIL],
      ['PROPOSAL', STORE],
      ['PROPOSAL', UNJAIL],
      ['TX', '/cosmos.group.v1.MsgExec'],
    ])
  })

  test('an authz execution keeps the message order of its inner messages too', () => {
    const t = tx([authzExec(store, unjail, store)], [action('/cosmos.authz.v1beta1.MsgExec'), storeEv, storeEv])
    const out = splitBlock(block([t]), lookupOf())
    expect(shape(out).map((s) => [s[0], s[1]])).toEqual([
      ['TX', STORE],
      ['TX', UNJAIL],
      ['TX', STORE],
    ])
  })

  test('a silent message before the first evented one comes first', () => {
    const t = tx([authzExec(unjail, store)], [action('/cosmos.authz.v1beta1.MsgExec'), storeEv])
    const out = splitBlock(block([t]), lookupOf())
    expect(shape(out).map((s) => [s[0], s[1]])).toEqual([
      ['TX', UNJAIL],
      ['TX', STORE],
    ])
  })

  test('a submit with exec runs it in the same message', () => {
    const t = tx(
      [submit([unjail])],
      [
        action('/cosmos.group.v1.MsgSubmitProposal'),
        grp('EventSubmitProposal', { proposal_id: 3 }),
        grp('EventVote', { proposal_id: 3 }),
        exec(3),
      ]
    )
    const out = splitBlock(block([t]), lookupOf())
    expect(shape(out).at(-1)).toEqual(['PROPOSAL', UNJAIL, '3', 0])
  })

  test('a proposal whose execution failed ran nothing: no batch', () => {
    const t = tx([groupExec(7)], [action('/cosmos.group.v1.MsgExec'), exec(7, 'FAILURE')])
    const out = splitBlock(block([t]), lookupOf({ '7': [unjail] }, POLICY))
    expect(shape(out)).toEqual([['TX', '/cosmos.group.v1.MsgExec', null, 2]])
  })

  test('a failed transaction has the ante batch only', () => {
    const out = splitBlock(block([tx([authzExec(unjail)], [], { code: 5 })]), lookupOf())
    expect(out.slice(1, -1).every((b) => b.ante && b.failed)).toBe(true)
  })
})
