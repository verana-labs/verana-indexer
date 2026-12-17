import { addr, addr32, at, blk, createCorporationTx, gev, groupTx, member, thresholdPolicy } from './scenario'

export const A = addr(1)
export const B = addr(2)
export const C = addr(3)
export const D = addr(4)
export const P1 = addr32(10)
export const P9 = addr32(19)
export const MSG = { '@type': '/verana.co.v1.MsgUpdateCorporation', corporation: P1, signer: P1, vsId: '9' }

export const TALLY = (yes: string) =>
  JSON.stringify({ yes_count: yes, abstain_count: '0', no_count: '0', no_with_veto_count: '0' })

export const submit = (n: number, by: string, extra: Record<string, unknown> = {}) =>
  groupTx(
    '/cosmos.group.v1.MsgSubmitProposal',
    {
      groupPolicyAddress: P1,
      proposers: [by],
      metadata: `m${n}`,
      messages: [MSG],
      title: `t${n}`,
      summary: `s${n}`,
      exec: 'EXEC_UNSPECIFIED',
      ...extra,
    },
    [gev('EventSubmitProposal', { proposal_id: String(n) })]
  )
export const voteTx = (n: number, by: string, option = 'VOTE_OPTION_YES') =>
  groupTx(
    '/cosmos.group.v1.MsgVote',
    { proposalId: String(n), voter: by, option, metadata: `v${by.slice(-3)}`, exec: 'EXEC_UNSPECIFIED' },
    [gev('EventVote', { proposal_id: String(n) })]
  )

export function handlerBlocks() {
  const blocks = [
    blk(1, at(1)),
    blk(2, at(2), {
      txs: [
        createCorporationTx(
          1,
          1,
          P1,
          [member(A, '1', 'a'), member(B, '1', 'b'), member(C, '1', 'c')],
          thresholdPolicy('2', 20)
        ),
        groupTx('/cosmos.group.v1.MsgCreateGroupWithPolicy', { admin: A, members: [member(A, '1')] }, [
          gev('EventCreateGroup', { group_id: '2' }),
          gev('EventCreateGroupPolicy', { address: P9 }),
          gev('EventUpdateGroup', { group_id: '2' }),
          gev('EventUpdateGroupPolicy', { address: P9 }),
        ]),
      ],
    }),
    blk(3, at(3), { txs: [submit(1, A)] }),
    blk(4, at(4), { txs: [voteTx(1, A)] }),
    blk(5, at(5), { txs: [voteTx(1, B)] }),
    blk(6, at(6), {
      txs: [
        groupTx('/cosmos.group.v1.MsgExec', { proposalId: '1', executor: A }, [
          gev('EventProposalPruned', {
            proposal_id: '1',
            status: 'PROPOSAL_STATUS_ACCEPTED',
            tally_result: TALLY('2'),
          }),
          gev('EventExec', { proposal_id: '1', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS', logs: '' }),
        ]),
      ],
    }),
    blk(7, at(7), {
      txs: [
        groupTx(
          '/cosmos.group.v1.MsgSubmitProposal',
          {
            groupPolicyAddress: P1,
            proposers: [A],
            metadata: 'm2',
            messages: [MSG],
            title: 't2',
            summary: 's2',
            exec: 'EXEC_TRY',
          },
          [
            gev('EventSubmitProposal', { proposal_id: '2' }),
            gev('EventVote', { proposal_id: '2' }),
            gev('EventExec', { proposal_id: '2', result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN', logs: '' }),
          ]
        ),
      ],
    }),
    blk(8, at(8), {
      txs: [
        groupTx(
          '/cosmos.group.v1.MsgUpdateGroupMembers',
          { admin: P1, groupId: '1', memberUpdates: [member(A, '0'), member(D, '2', 'd'), member(B, '1', 'b2')] },
          [gev('EventUpdateGroup', { group_id: '1' })]
        ),
      ],
    }),
    blk(9, at(9), {
      txs: [
        groupTx('/cosmos.group.v1.MsgLeaveGroup', { address: C, groupId: '1' }, [
          gev('EventLeaveGroup', { group_id: '1', address: C }),
        ]),
      ],
    }),
    blk(10, at(10), {
      txs: [
        groupTx(
          '/cosmos.group.v1.MsgUpdateGroupPolicyDecisionPolicy',
          { admin: P1, groupPolicyAddress: P1, decisionPolicy: thresholdPolicy('3', 20) },
          [gev('EventUpdateGroupPolicy', { address: P1 })]
        ),
      ],
    }),
    blk(11, at(11), { txs: [submit(3, B)] }),
    blk(12, at(12), {
      txs: [
        groupTx('/cosmos.group.v1.MsgWithdrawProposal', { proposalId: '3', address: B }, [
          gev('EventWithdrawProposal', { proposal_id: '3' }),
        ]),
      ],
      endBlock: [],
    }),
    blk(13, at(13), {
      txs: [submit(4, B)],
      endBlock: [
        gev('EventProposalPruned', { proposal_id: '3', status: 'PROPOSAL_STATUS_WITHDRAWN' }, 0),
        gev('EventProposalPruned', { proposal_id: '2', status: 'PROPOSAL_STATUS_ABORTED' }, 0),
      ].map((e) => ({ ...e, msgIndex: null, attrs: { ...e.attrs, msg_index: undefined as never } })),
    }),
    blk(14, at(14), { txs: [voteTx(4, B)] }),
    blk(15, at(15), { txs: [submit(5, D)] }),
    blk(16, at(16), { txs: [voteTx(5, D)] }),
    blk(17, at(17), { txs: [voteTx(5, B)] }),
    blk(18, at(18), { txs: [submit(6, D)] }),
    blk(19, at(19), {
      txs: [
        groupTx('/cosmos.group.v1.MsgExec', { proposalId: '6', executor: D }, [
          gev('EventTallyError', { proposal_id: '6', error_message: 'boom' }),
          gev('EventExec', { proposal_id: '6', result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN', logs: '' }),
        ]),
      ],
    }),
    ...Array.from({ length: 24 }, (_, i) => blk(20 + i, at(20 + i))),
  ]
  return blocks
}
