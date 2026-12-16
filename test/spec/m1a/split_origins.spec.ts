import { describe, expect, test } from '@jest/globals'
import type { DecodedBlock } from '../../../src/core/types'
import {
  archiveSchema,
  authzExec,
  batchBySeq,
  block,
  endEv,
  groupExec,
  groupVote,
  lookup,
  msg,
  NO_PROPOSALS,
  POLICY,
  q,
  sdk,
  submitProposal,
  T,
  tx,
  updateVs,
  vpr,
  withEvents,
} from './_fixtures'
import { under } from './_stubs'

const SUCCESS = q('PROPOSAL_EXECUTOR_RESULT_SUCCESS')
const upd = (id: number, extra: Record<string, string> = {}) =>
  vpr('vs', 'update_verifiable_service', { vs_id: String(id), ...extra }, 0)
const exec = (id: number, idx = 0) => sdk('cosmos.group.v1.EventExec', { proposal_id: q(id), result: SUCCESS }, idx)

const lookupFrom = (blk: DecodedBlock) => {
  const map = under.captureProposals(blk)
  return { proposal: (id: string) => map.get(id) ?? null }
}

describe('origin per path (L1184-1199)', () => {
  test('L1189 events of a signed message have origin TX and no proposal', () => {
    const e = upd(7)
    const [b] = withEvents(
      under.splitBlock(block({ txs: [tx({ messages: [updateVs(7)], events: [e] })] }), NO_PROPOSALS)
    )

    expect(b.origin).toBe('TX')
    expect(b.proposalId).toBeNull()
  })

  test('L1189 a module-call event takes the origin of the message that causes it', () => {
    const mint = vpr('td', 'mint_trust_units', { corporation_id: '1', amount: '5' }, 0)
    const validate = vpr('ac', 'validate_onboarding', { accreditation_id: '4' }, 0)
    const out = under.splitBlock(
      block({ txs: [tx({ messages: [msg('/verana.ac.v1.MsgValidateOnboarding')], events: [mint, validate] })] }),
      NO_PROPOSALS
    )

    expect(batchBySeq(out, mint)).toBe(batchBySeq(out, validate))
    expect(batchBySeq(out, mint).origin).toBe('TX')
  })

  test('L1191 events of the EndBlock bucket have origin END_BLOCK', () => {
    const e = endEv('expire_accreditation', { accreditation_id: '4' }, 'ac')

    expect(batchBySeq(under.splitBlock(block({ endBlock: [e] }), NO_PROPOSALS), e).origin).toBe('END_BLOCK')
  })

  test('L1199 events that carry a msg attribute but come from a signed message stay TX', () => {
    const e = upd(7, { msg: '{"@type":"/verana.vs.v1.MsgUpdateVerifiableService"}' })
    const [b] = withEvents(
      under.splitBlock(block({ txs: [tx({ messages: [updateVs(7)], events: [e] })] }), NO_PROPOSALS)
    )

    expect(b.origin).toBe('TX')
    expect(b.proposalId).toBeNull()
  })

  test('L1199 a policy address signing through authz MsgExec yields TX events with the decoded message', () => {
    const inner = updateVs(7, POLICY)
    const e = upd(7, { msg: '{"@type":"/verana.vs.v1.MsgUpdateVerifiableService"}' })
    const t = tx({ messages: [authzExec([inner])], events: [e] })
    const [b] = withEvents(under.splitBlock(block({ txs: [t] }), NO_PROPOSALS))

    expect(b.origin).toBe('TX')
    expect(b.proposalId).toBeNull()
    expect(b.msg).toEqual(inner)
    expect(b.msgIndex).toBe(0)
    expect(b.txHash).toBe(t.hash)
    expect(b.signer).toBe(POLICY)
  })
})

describe('PROPOSAL origin (L1190)', () => {
  test('L1190 a proposal executed on submission: PROPOSAL, proposal_id from EventExec without the JSON quotes', () => {
    const inner = [updateVs(7, POLICY)]
    const e = upd(7, { msg: '{}' })
    const t = tx({
      messages: [submitProposal(inner)],
      events: [
        sdk('cosmos.group.v1.EventSubmitProposal', { proposal_id: q(5) }, 0),
        sdk('cosmos.group.v1.EventVote', { proposal_id: q(5) }, 0),
        e,
        exec(5),
      ],
    })
    const blk = block({ txs: [t] })
    const b = batchBySeq(under.splitBlock(blk, lookupFrom(blk)), e)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.proposalId).toBe('5')
    expect(b.msg).toEqual(inner[0])
    expect(b.msgIndex).toBe(0)
    expect(b.txIndex).toBe(0)
    expect(b.txHash).toBe(t.hash)
    expect(b.signer).toBe(POLICY)
    expect(b.ante).toBe(false)
  })

  test('L960 the signer of a PROPOSAL batch is the executing group policy, whatever fields the message has', () => {
    const OTHER = 'verana1otherpolicy0000000000000000000000000'
    const inner = [msg(T.groupMembers, { admin: OTHER, groupId: 3n, memberUpdates: [] })]
    const g = sdk('cosmos.group.v1.EventUpdateGroup', { group_id: q(3) }, 0)
    const t = tx({ messages: [groupExec(8)], events: [g, exec(8)] })
    const b = batchBySeq(under.splitBlock(block({ txs: [t] }), lookup({ '8': inner }, POLICY)), g)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.signer).toBe(POLICY)
  })

  test('L1190 a MsgVote with EXEC_TRY executes a proposal from an earlier block', () => {
    const inner = [updateVs(7, POLICY)]
    const e = upd(7)
    const t = tx({
      messages: [groupVote(7)],
      events: [sdk('cosmos.group.v1.EventVote', { proposal_id: q(7) }, 0), e, exec(7)],
    })
    const b = batchBySeq(under.splitBlock(block({ txs: [t] }), lookup({ '7': inner })), e)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.proposalId).toBe('7')
    expect(b.msg).toEqual(inner[0])
  })

  test('L1190 a group MsgExec executes the stored proposal messages', () => {
    const inner = [archiveSchema(3)]
    const e = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 0)
    const t = tx({ messages: [groupExec(9)], events: [e, exec(9)] })
    const b = batchBySeq(under.splitBlock(block({ txs: [t] }), lookup({ '9': inner })), e)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.proposalId).toBe('9')
    expect(b.msg).toEqual(inner[0])
  })

  test('L1190 the module-call events of an executed message have origin PROPOSAL too', () => {
    const mint = vpr('td', 'mint_trust_units', { corporation_id: '1' }, 0)
    const validate = vpr('ac', 'validate_onboarding', { accreditation_id: '4' }, 0)
    const inner = [msg('/verana.ac.v1.MsgValidateOnboarding', { corporation: 'c', signer: POLICY, id: 4n })]
    const t = tx({ messages: [groupExec(2)], events: [mint, validate, exec(2)] })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '2': inner }))

    expect(batchBySeq(out, mint)).toBe(batchBySeq(out, validate))
    expect(batchBySeq(out, mint).origin).toBe('PROPOSAL')
    expect(batchBySeq(out, mint).proposalId).toBe('2')
  })

  test('L1190 a proposal with several messages splits over them, all with its proposal_id', () => {
    const inner = [updateVs(7, POLICY), archiveSchema(3)]
    const a = upd(7)
    const b = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 0)
    const t = tx({ messages: [groupExec(4)], events: [a, b, exec(4)] })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '4': inner }))

    expect(batchBySeq(out, a).msg).toEqual(inner[0])
    expect(batchBySeq(out, b).msg).toEqual(inner[1])
    expect(batchBySeq(out, a).proposalId).toBe('4')
    expect(batchBySeq(out, b).proposalId).toBe('4')
    expect(batchBySeq(out, a).origin).toBe('PROPOSAL')
  })

  test('L1190 two executions in one transaction each carry their own proposal_id and msg_index', () => {
    const a = upd(7)
    const b = vpr('cs', 'archive_credential_schema', { schema_id: '3' }, 1)
    const t = tx({
      messages: [groupExec(4), groupExec(6)],
      events: [a, exec(4, 0), b, exec(6, 1)],
    })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '4': [updateVs(7, POLICY)], '6': [archiveSchema(3)] }))

    expect([batchBySeq(out, a).proposalId, batchBySeq(out, a).msgIndex]).toEqual(['4', 0])
    expect([batchBySeq(out, b).proposalId, batchBySeq(out, b).msgIndex]).toEqual(['6', 1])
  })

  test('L1190 a proposal whose execution leaves no inner events yields no PROPOSAL batch', () => {
    const t = tx({
      messages: [groupExec(9)],
      events: [
        sdk('cosmos.group.v1.EventExec', { proposal_id: q(9), result: q('PROPOSAL_EXECUTOR_RESULT_FAILURE') }, 0),
      ],
    })
    const out = under.splitBlock(block({ txs: [t] }), lookup({ '9': [updateVs(7, POLICY)] }))

    expect(out.some((b) => b.origin === 'PROPOSAL')).toBe(false)
  })

  test('L1190 the proposal message of an SDK event (group members) also has origin PROPOSAL', () => {
    const inner = [msg(T.groupMembers, { admin: POLICY, groupId: 3n, memberUpdates: [] })]
    const g = sdk('cosmos.group.v1.EventUpdateGroup', { group_id: q(3) }, 0)
    const t = tx({ messages: [groupExec(8)], events: [g, exec(8)] })
    const b = batchBySeq(under.splitBlock(block({ txs: [t] }), lookup({ '8': inner })), g)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.msg).toEqual(inner[0])
  })

  test('L1199 the PROPOSAL batch takes its message from the captured proposal, not from the event msg attribute', () => {
    const inner = [updateVs(7, POLICY)]
    const e = upd(7, { msg: '{"@type":"/verana.vs.v1.MsgUpdateVerifiableService","vs_id":"999"}' })
    const t = tx({ messages: [groupExec(5)], events: [e, exec(5)] })
    const b = batchBySeq(under.splitBlock(block({ txs: [t] }), lookup({ '5': inner })), e)

    expect(b.msg).toEqual(inner[0])
  })
})

describe('captureProposals (L1199)', () => {
  const submitted = (id: number, idx = 0) => sdk('cosmos.group.v1.EventSubmitProposal', { proposal_id: q(id) }, idx)

  test('L1199 captures the messages of a MsgSubmitProposal when EventSubmitProposal is emitted', () => {
    const inner = [updateVs(7, POLICY), archiveSchema(3)]
    const blk = block({ txs: [tx({ messages: [submitProposal(inner, 0)], events: [submitted(5)] })] })
    const map = under.captureProposals(blk)

    expect([...map.keys()]).toEqual(['5'])
    expect(map.get('5')?.messages).toEqual(inner)
  })

  test('L1199 the proposal id is the unquoted value of the event', () => {
    const blk = block({ txs: [tx({ messages: [submitProposal([updateVs(7)], 0)], events: [submitted(12)] })] })

    expect(under.captureProposals(blk).has('12')).toBe(true)
    expect(under.captureProposals(blk).has('"12"')).toBe(false)
  })

  test('L1199 two submissions in one transaction are told apart by msg_index', () => {
    const a = [updateVs(1, POLICY)]
    const b = [archiveSchema(2)]
    const blk = block({
      txs: [
        tx({ messages: [submitProposal(a, 0), submitProposal(b, 0)], events: [submitted(20, 0), submitted(21, 1)] }),
      ],
    })
    const map = under.captureProposals(blk)

    expect(map.get('20')?.messages).toEqual(a)
    expect(map.get('21')?.messages).toEqual(b)
  })

  test('L1199 a MsgSubmitProposal without EventSubmitProposal (failed transaction) captures nothing', () => {
    const blk = block({ txs: [tx({ code: 3, messages: [submitProposal([updateVs(7)], 0)], events: [] })] })

    expect(under.captureProposals(blk).size).toBe(0)
  })

  test('L1199 proposals are captured whether or not they are executed on submission', () => {
    const blk = block({
      txs: [tx({ messages: [submitProposal([updateVs(7)], 1)], events: [submitted(3), exec(3)] })],
    })

    expect(under.captureProposals(blk).get('3')?.messages).toEqual([updateVs(7)])
  })

  test('L1199 a block without proposals captures nothing', () => {
    expect(under.captureProposals(block()).size).toBe(0)
    expect(under.captureProposals(block({ txs: [tx({ messages: [updateVs(7)], events: [upd(7)] })] })).size).toBe(0)
  })

  test('L1199 captured messages feed the split of a later block', () => {
    const inner = [updateVs(7, POLICY)]
    const map = under.captureProposals(
      block({ txs: [tx({ messages: [submitProposal(inner, 0)], events: [submitted(5)] })] })
    )
    const e = upd(7)
    const later = block({ height: 11, txs: [tx({ messages: [groupExec(5)], events: [e, exec(5)] })] })
    const b = batchBySeq(under.splitBlock(later, { proposal: (id) => map.get(id) ?? null }), e)

    expect(b.origin).toBe('PROPOSAL')
    expect(b.msg).toEqual(inner[0])
  })
})
