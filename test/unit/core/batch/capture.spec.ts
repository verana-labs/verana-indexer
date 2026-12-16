import { describe, expect, test } from '@jest/globals'
import { captureProposals } from '../../../../src/core/batch/capture'
import {
  authzExec,
  block,
  exec,
  grp,
  loadBlock,
  msg,
  POLICY,
  submit,
  tx,
  vote,
} from '../../../fixtures/core/batch/build'

const grant = msg('/verana.de.v1.MsgGrantDelegateAuthorization', { signer: 'p' })
const store = msg('/verana.di.v1.MsgStoreDigest', { signer: 'p' })

describe('captureProposals', () => {
  test('L1199 maps the proposal id of EventSubmitProposal to the decoded messages', () => {
    const t = tx([submit([grant, store], false)], [grp('EventSubmitProposal', { proposal_id: 7 })])

    const out = captureProposals(block([t]))

    expect([...out.keys()]).toEqual(['7'])
    expect(out.get('7')).toEqual({ messages: [grant, store], policy: POLICY })
  })

  test('proposals of several transactions and messages are paired in order', () => {
    const a = tx(
      [submit([grant], false), vote(1, false), submit([store], false)],
      [
        grp('EventSubmitProposal', { proposal_id: 3 }, 0),
        grp('EventVote', { proposal_id: 1 }, 1),
        grp('EventSubmitProposal', { proposal_id: 4 }, 2),
      ]
    )
    const b = tx([submit([store], false)], [grp('EventSubmitProposal', { proposal_id: 5 })])

    const out = captureProposals(block([a, b]))

    expect([...out.entries()]).toEqual([
      ['3', { messages: [grant], policy: POLICY }],
      ['4', { messages: [store], policy: POLICY }],
      ['5', { messages: [store], policy: POLICY }],
    ])
  })

  test('a submit under an authz MsgExec is captured', () => {
    const t = tx([authzExec(submit([grant], false))], [grp('EventSubmitProposal', { proposal_id: 8 })])

    expect(captureProposals(block([t])).get('8')?.messages).toEqual([grant])
  })

  test('a submit nested in an executed proposal is captured', () => {
    const inner = submit([store], false)
    const outer = submit([inner])
    const events = [
      grp('EventSubmitProposal', { proposal_id: 10 }),
      grp('EventVote', { proposal_id: 10 }),
      grp('EventSubmitProposal', { proposal_id: 11 }),
      exec(10),
    ]

    const out = captureProposals(block([tx([outer], events)]))

    expect(out.get('10')?.messages).toEqual([inner])
    expect(out.get('11')?.messages).toEqual([store])
  })

  test('the messages of a proposal whose execution did not run are not walked', () => {
    const outer = submit([submit([store], false)])
    const events = [grp('EventSubmitProposal', { proposal_id: 10 }), exec(10, 'NOT_RUN')]

    expect([...captureProposals(block([tx([outer], events)])).keys()]).toEqual(['10'])
  })

  test('a failed transaction captures nothing', () => {
    const t = tx([submit([grant])], [], { code: 5 })

    expect(captureProposals(block([t])).size).toBe(0)
  })

  test('a recorded submit (block 100) captures its decoded messages', () => {
    const out = captureProposals(loadBlock('submit_exec_not_run_100'))

    expect([...out.keys()]).toEqual(['12'])
    expect(out.get('12')?.messages.map((m) => m.typeUrl)).toEqual(['/verana.de.v1.MsgGrantDelegateAuthorization'])
  })

  test('the policy of each submit is captured, nested ones included', () => {
    const inner = msg('/cosmos.group.v1.MsgSubmitProposal', { group_policy_address: 'verana1inner', exec: 1 }, [store])
    const outer = submit([inner])
    const events = [
      grp('EventSubmitProposal', { proposal_id: 10 }),
      grp('EventVote', { proposal_id: 10 }),
      grp('EventSubmitProposal', { proposal_id: 11 }),
      exec(10),
    ]

    const out = captureProposals(block([tx([outer], events)]))

    expect(out.get('10')?.policy).toBe(POLICY)
    expect(out.get('11')?.policy).toBe('verana1inner')
  })

  test('a camel-case policy field is read', () => {
    const m = msg('/cosmos.group.v1.MsgSubmitProposal', { groupPolicyAddress: 'verana1camel', exec: 0 }, [store])

    const out = captureProposals(block([tx([m], [grp('EventSubmitProposal', { proposal_id: 2 })])]))

    expect(out.get('2')?.policy).toBe('verana1camel')
  })

  test('a submit without a policy field captures null', () => {
    const m = msg('/cosmos.group.v1.MsgSubmitProposal', { exec: 0 }, [store])

    expect(
      captureProposals(block([tx([m], [grp('EventSubmitProposal', { proposal_id: 2 })])])).get('2')?.policy
    ).toBeNull()
  })
})
