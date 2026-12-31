import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { A, B, P1, submit, TALLY, voteTx } from './handlers_scenario'
import {
  at,
  blk,
  createCorporationTx,
  gev,
  groupTx,
  member,
  openScenario,
  type Row,
  type Scenario,
  thresholdPolicy,
} from './scenario'

let s: Scenario

const exec = (proposalId: string, events: ReturnType<typeof gev>[]) =>
  groupTx('/cosmos.group.v1.MsgExec', { proposalId, executor: A }, events)
const notRun = (proposalId: string) =>
  gev('EventExec', { proposal_id: proposalId, result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN', logs: '' })

beforeAll(async () => {
  s = await openScenario()
  const tried = submit(2, A, { exec: 'EXEC_TRY' })
  await s.run([
    blk(1, at(1)),
    blk(2, at(2), {
      txs: [createCorporationTx(1, 1, P1, [member(A, '1'), member(B, '1')], thresholdPolicy('2', 100, 50))],
    }),
    blk(3, at(3), { txs: [submit(1, A)] }),
    // before the minimum execution period the node changes nothing and emits no group event
    blk(4, at(4), { txs: [exec('1', [])] }),
    blk(5, at(5), { txs: [tried] }),
    blk(6, at(6), { txs: [submit(3, A)] }),
    blk(7, at(7), { txs: [voteTx(3, B, 'VOTE_OPTION_NO')] }),
    blk(8, at(8), {
      txs: [
        exec('3', [
          gev('EventProposalPruned', {
            proposal_id: '3',
            status: 'PROPOSAL_STATUS_REJECTED',
            tally_result: TALLY('0'),
          }),
          notRun('3'),
        ]),
      ],
    }),
  ])
}, 120000)

afterAll(async () => {
  await s?.t.close()
})

const db = () => s.t.db
const proposal = async (id: number) =>
  (await db()('group_proposal_v')
    .where({ entry_id: String(id) })
    .whereNull('valid_to')
    .first()) as Row
const itemsAt = async (height: number) =>
  (await db()('activity_items').where({ entity_type: 'GROUP_PROPOSAL', height })) as Row[]

describe('an exec before the minimum execution period', () => {
  test('an exec without group events leaves the proposal submitted and records nothing', async () => {
    expect(await proposal(1)).toMatchObject({
      status: 'PROPOSAL_STATUS_SUBMITTED',
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
    })
    expect(await itemsAt(4)).toEqual([])
    expect(await db()('tx_exec').where({ height: 4 })).toEqual([])
  })

  test('an early EXEC_TRY records the proposal and its votes only', async () => {
    expect(await proposal(2)).toMatchObject({ status: 'PROPOSAL_STATUS_SUBMITTED' })
  })

  test('an early rejection closes the proposal', async () => {
    expect(await proposal(3)).toMatchObject({
      status: 'PROPOSAL_STATUS_REJECTED',
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
    })
  })
})
