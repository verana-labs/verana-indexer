import type { DecodedMsg } from '../../../../src/core/types'
import { isoOf } from '../../../fixtures/core/apply/blocks'
import { addr, addr32, at, baseState, blk, gev, msg, T0, tx } from './scenario'

export const A = addr(1)
export const B = addr(2)
export const C = addr(3)
export const E = addr(5)
export const F = addr(6)
export const PC = addr32(30)
export const P1 = addr32(31)
export const P2 = addr32(32)
export const PX = addr32(33)
export const G_TIME = T0 - 5n * 1_000_000_000n
const iso = (ns: bigint) => isoOf(ns)

const policy = (address: string, groupId: string, decision: unknown) => ({
  address,
  group_id: groupId,
  admin: address,
  metadata: `policy-${groupId}`,
  version: '2',
  decision_policy: decision,
  created_at: iso(G_TIME),
})
const threshold = (n: string, voting = '300s') => ({
  '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
  threshold: n,
  windows: { voting_period: voting, min_execution_period: '0s' },
})
const row = (groupId: string, address: string, weight = '1') => ({
  group_id: groupId,
  member: { address, weight, metadata: `m-${address.slice(-4)}`, added_at: iso(G_TIME) },
})
const group = (id: string, total: string, version = '2') => ({
  id,
  admin: PC,
  metadata: `group-${id}`,
  version,
  total_weight: total,
  created_at: iso(G_TIME),
})
const zero = { yes_count: '0', abstain_count: '0', no_count: '0', no_with_veto_count: '0' }

const corporation = (id: string, policyAddress: string) => ({
  id,
  policy_address: policyAddress,
  created: iso(G_TIME),
  language: 'en',
  vs_id: id,
  active_version: 1,
  sponsor_corporation_id: '0',
  accepted_ngf_version: 1,
})

export const councilGenesis = async () =>
  baseState({
    co: {
      corporations: [corporation('1', P1), corporation('2', P2)],
    },
    group: {
      group_seq: '4',
      groups: [group('1', '2', '1'), group('2', '3'), group('3', '2'), group('4', '1')],
      group_policies: [
        policy(PC, '1', {
          '@type': '/cosmos.group.v1.PercentageDecisionPolicy',
          percentage: '0.6666',
          windows: { voting_period: '30s', min_execution_period: '10s' },
        }),
        policy(P1, '2', threshold('2')),
        policy(P2, '3', threshold('1')),
        policy(PX, '4', threshold('1')),
      ],
      group_members: [
        row('1', P1),
        row('1', P2),
        row('2', A),
        row('2', B),
        row('2', C),
        row('3', E),
        row('3', F),
        row('4', A),
      ],
      proposal_seq: '1',
      proposals: [
        {
          id: '1',
          group_policy_address: PC,
          metadata: '',
          proposers: [P2.toUpperCase()],
          submit_time: iso(G_TIME),
          group_version: '1',
          group_policy_version: '1',
          status: 'PROPOSAL_STATUS_SUBMITTED',
          final_tally_result: zero,
          voting_period_end: iso(at(100)),
          executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
          messages: [],
          title: 'council one',
          summary: '',
        },
        {
          id: '2',
          group_policy_address: PX,
          metadata: '',
          proposers: [A],
          submit_time: iso(G_TIME),
          group_version: '2',
          group_policy_version: '2',
          status: 'PROPOSAL_STATUS_SUBMITTED',
          final_tally_result: zero,
          voting_period_end: iso(at(100)),
          executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
          messages: [],
          title: 'stray',
          summary: '',
        },
      ],
      votes: [
        { proposal_id: '1', voter: P2, option: 'VOTE_OPTION_YES', metadata: '', submit_time: iso(G_TIME) },
        { proposal_id: '2', voter: A, option: 'VOTE_OPTION_YES', metadata: '', submit_time: iso(G_TIME) },
      ],
    },
  })

const voteMsg = (proposalId: string, voter: string, option = 'VOTE_OPTION_YES') =>
  msg('/cosmos.group.v1.MsgVote', { proposalId, voter, option, metadata: '', exec: 'EXEC_UNSPECIFIED' })

const submitMsg = (
  policyAddress: string,
  proposers: string[],
  inner: DecodedMsg[],
  exec = 'EXEC_UNSPECIFIED',
  title = 't'
) => ({
  ...msg('/cosmos.group.v1.MsgSubmitProposal', {
    groupPolicyAddress: policyAddress,
    proposers,
    metadata: '',
    messages: inner.map((m) => ({ '@type': m.typeUrl, ...(m.value as Record<string, unknown>) })),
    title,
    summary: '',
    exec,
  }),
  inner,
})

export function councilBlocks() {
  const councilVote = voteMsg('1', P1)
  const toCouncil = submitMsg(PC, [P2], [], 'EXEC_UNSPECIFIED', 'to council')
  const blocks = [
    blk(1, at(1)),
    // corporation 1 proposes to vote on council proposal 1
    blk(2, at(2), {
      txs: [
        tx(
          [
            gev('EventSubmitProposal', { proposal_id: '10' }),
            gev('EventVote', { proposal_id: '10' }),
            gev('EventExec', { proposal_id: '10', result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN', logs: '' }),
          ],
          {},
          [submitMsg(P1, [A], [councilVote], 'EXEC_TRY', 'vote on council')]
        ),
      ],
    }),
    // B's vote reaches the threshold and executes the council vote
    blk(3, at(3), {
      txs: [
        tx(
          [
            gev('EventVote', { proposal_id: '10' }),
            gev('EventVote', { proposal_id: '1' }),
            gev('EventProposalPruned', {
              proposal_id: '10',
              status: 'PROPOSAL_STATUS_ACCEPTED',
              tally_result: JSON.stringify({
                yes_count: '2',
                abstain_count: '0',
                no_count: '0',
                no_with_veto_count: '0',
              }),
            }),
            gev('EventExec', { proposal_id: '10', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS', logs: '' }),
          ],
          {},
          [
            msg('/cosmos.group.v1.MsgVote', {
              proposalId: '10',
              voter: B,
              option: 'VOTE_OPTION_YES',
              metadata: '',
              exec: 'EXEC_TRY',
            }),
          ]
        ),
      ],
    }),
    // corporation 2 proposes to submit a council proposal
    blk(4, at(4), {
      txs: [
        tx(
          [
            gev('EventSubmitProposal', { proposal_id: '11' }),
            gev('EventVote', { proposal_id: '11' }),
            gev('EventSubmitProposal', { proposal_id: '3' }),
            gev('EventProposalPruned', {
              proposal_id: '11',
              status: 'PROPOSAL_STATUS_ACCEPTED',
              tally_result: JSON.stringify({
                yes_count: '1',
                abstain_count: '0',
                no_count: '0',
                no_with_veto_count: '0',
              }),
            }),
            gev('EventExec', { proposal_id: '11', result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS', logs: '' }),
          ],
          {},
          [submitMsg(P2, [E], [toCouncil], 'EXEC_TRY', 'submit to council')]
        ),
      ],
    }),
    blk(5, at(101)),
  ]
  return blocks
}
