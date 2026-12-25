import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { byAccountBytes } from '../../../../src/api/group/view'
import { encodeTimeNs } from '../../../../src/core/encode'
import { membersAt } from '../../../../src/modules/group/members'
import { A, B, C, D, handlerBlocks, P1, TALLY } from './handlers_scenario'
import { addr, addr32, at, openScenario, type Row, type Scenario } from './scenario'

let s: Scenario

beforeAll(async () => {
  s = await openScenario()
  await s.run(handlerBlocks())
}, 120000)

afterAll(async () => {
  await s?.t.close()
})

const db = () => s.t.db
const items = async (type: string, key: string) =>
  (await db()('activity_items').where({ entity_type: type, entity_key: key }).orderBy('id')) as Row[]
const proposal = async (id: number) =>
  (await db()('group_proposal_v')
    .where({ entry_id: String(id) })
    .whereNull('valid_to')
    .first()) as Row
const group = async (id: number) =>
  (await db()('group_state_v')
    .where({ entry_id: String(id) })
    .whereNull('valid_to')
    .first()) as Row

describe('group creation (G5, G7, G8, G28)', () => {
  test('the create_corporation batch makes group 1 at version 2 with policy version 2', async () => {
    const g = (await db()('group_state_v').where({ entry_id: '1', valid_from: '2' }).first()) as Row
    expect(g).toMatchObject({ group_id: '1', version: '2', policy_version: '2', metadata: 'corporation' })
    expect(g.policy_address).toBe(P1)
    expect(g.decision_policy).toEqual({
      '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
      threshold: '2',
      windows: { voting_period: '20s', min_execution_period: '0s' },
    })
  })

  test('G2 the first group item carries the group and its members, policy items follow', async () => {
    const list = (await items('GROUP', '1')).filter((i) => i.height === '2')
    expect(list.map((i) => i.event_type)).toEqual([
      'cosmos.group.v1.EventCreateGroup',
      'cosmos.group.v1.EventCreateGroupPolicy',
      'cosmos.group.v1.EventUpdateGroup',
      'cosmos.group.v1.EventUpdateGroupPolicy',
    ])
    expect(list[0].changes).toMatchObject({ group_id: '1', version: '1', total_weight: '3', metadata: 'corporation' })
    expect(list[0].changes.members.map((m: Row) => m.address)).toEqual([A, B, C])
    expect(list[1].changes).toMatchObject({ policy_address: P1, policy_version: '1' })
    expect(list[2].changes).toEqual({ version: '2' })
    expect(list[3].changes).toEqual({ policy_version: '2' })
  })

  test('G28 group items link to the corporation and every entry of it', async () => {
    const list = await items('GROUP', '1')
    for (const i of list) expect(i).toMatchObject({ corp_all: true, corporation_ids: ['1'], network: false })
  })

  test('G29 members of the create message are accounts of the first item', async () => {
    const [first] = await items('GROUP', '1')
    expect([...first.accounts].sort()).toEqual([A, B, C, A].filter((v, i, a) => a.indexOf(v) === i).sort())
  })

  test('G1 a group that anchors no corporation is not surfaced and its events are counted', async () => {
    expect(await group(2)).toBeUndefined()
    expect(await items('GROUP', '2')).toEqual([])
    const skips = (await db()('event_skips').where({ event_module: 'group' }).orderBy('event_type')) as Row[]
    expect(skips.map((r) => [r.event_type, r.kind, r.count])).toEqual([
      ['cosmos.group.v1.EventCreateGroup', 'OTHER', '1'],
      ['cosmos.group.v1.EventCreateGroupPolicy', 'OTHER', '1'],
      ['cosmos.group.v1.EventUpdateGroup', 'OTHER', '1'],
      ['cosmos.group.v1.EventUpdateGroupPolicy', 'OTHER', '1'],
    ])
    const map = (await db()('policy_map').select()) as Row[]
    expect(map.map((r) => r.policy_address)).toEqual([P1])
  })
})

describe('proposals and votes', () => {
  test('G12 submit stores the on-chain fields and the messages in proto JSON', async () => {
    const [item] = await items('GROUP_PROPOSAL', '1')
    expect(item).toMatchObject({ origin: 'TX', event_type: 'cosmos.group.v1.EventSubmitProposal', corp_all: true })
    expect(item.changes).toMatchObject({
      id: '1',
      group_policy_address: P1,
      proposers: [A],
      status: 'PROPOSAL_STATUS_SUBMITTED',
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
      group_version: '2',
      group_policy_version: '2',
      title: 't1',
      summary: 's1',
      metadata: 'm1',
      messages: [{ '@type': '/verana.co.v1.MsgUpdateCorporation', corporation: P1, signer: P1, vs_id: '9' }],
      final_tally_result: { yes_count: '0', abstain_count: '0', no_count: '0', no_with_veto_count: '0' },
    })
    expect(item.changes.submit_time).toBe(encodeTimeNs(at(3), 'sub'))
    expect(item.changes).not.toHaveProperty('executed_height')
    expect(item.changes).not.toHaveProperty('modified_at')
  })

  test('VPE is the submit time plus the voting period of the policy', async () => {
    const p = await proposal(1)
    expect(BigInt(p.voting_period_end) - BigInt(p.submit_time)).toBe(20_000_000_000n)
  })

  test('G22 votes are rows with the voter and option, one item each', async () => {
    const rows = (await db()('group_votes').where('proposal_id', '1').orderBy('id')) as Row[]
    expect(rows.map((r) => [r.voter, r.option, r.metadata, r.via_proposal_id])).toEqual([
      [A, 'VOTE_OPTION_YES', `v${A.slice(-3)}`, null],
      [B, 'VOTE_OPTION_YES', `v${B.slice(-3)}`, null],
    ])
    const list = (await items('GROUP_PROPOSAL', '1')).filter((i) => i.event_type === 'cosmos.group.v1.EventVote')
    expect(list.map((i) => i.changes)).toEqual([{}, {}])
    expect(list.map((i) => i.height)).toEqual(['4', '5'])
  })

  test('G29 the voter is an account of the vote item, the proposer of the submit item', async () => {
    const [submitItem, voteItem] = await items('GROUP_PROPOSAL', '1')
    expect(submitItem.accounts).toContain(A)
    expect(voteItem.accounts).toContain(A)
  })

  test('G13 MsgExec closes the proposal from the pruned event: ACCEPTED, SUCCESS, executed height and hash', async () => {
    const p = await proposal(1)
    expect(p).toMatchObject({
      status: 'PROPOSAL_STATUS_ACCEPTED',
      executor_result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS',
      executed_height: '6',
    })
    expect(p.exec_tx_hash).toMatch(/^[0-9A-F]{64}$/)
    expect(p.final_tally_result).toEqual(JSON.parse(TALLY('2')))
    const list = (await items('GROUP_PROPOSAL', '1')).filter((i) => i.height === '6')
    expect(list.map((i) => i.event_type)).toEqual(['cosmos.group.v1.EventProposalPruned', 'cosmos.group.v1.EventExec'])
    expect(list[0].changes).toMatchObject({
      status: 'PROPOSAL_STATUS_ACCEPTED',
      final_tally_result: JSON.parse(TALLY('2')),
    })
    expect(list[1].changes).toEqual({ executor_result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' })
    expect(list[1].changes).not.toHaveProperty('executed_height')
  })

  test('L5672 every EventExec of a transaction is kept with its proposal and result, in event order', async () => {
    const rows = (await db()('tx_exec').orderBy(['height', 'tx_idx', 'seq'])) as Row[]
    const at6 = rows.filter((r) => String(r.height) === '6')
    expect(at6).toHaveLength(1)
    expect(at6[0]).toMatchObject({ proposal_id: '1', executor_result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' })
    expect(rows.every((r) => typeof r.seq === 'number' && typeof r.tx_idx === 'number')).toBe(true)
  })

  test('A24 the weights of the closing tally are fixed on the votes', async () => {
    const rows = (await db()('group_votes').where('proposal_id', '1').orderBy('id')) as Row[]
    expect(rows.map((r) => [r.weight, r.weight_height])).toEqual([
      ['1', '6'],
      ['1', '6'],
    ])
  })

  test('G11 EXEC_TRY submit records the implicit yes vote of the proposer and its three items', async () => {
    const rows = (await db()('group_votes').where('proposal_id', '2')) as Row[]
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ voter: A, option: 'VOTE_OPTION_YES', metadata: '', via_proposal_id: null })
    const list = await items('GROUP_PROPOSAL', '2')
    expect(list.slice(0, 3).map((i) => i.event_type)).toEqual([
      'cosmos.group.v1.EventSubmitProposal',
      'cosmos.group.v1.EventVote',
      'cosmos.group.v1.EventExec',
    ])
    expect(list[2].changes).toEqual({})
    expect(BigInt(rows[0].submit_time)).toBe(at(7))
  })
})

describe('group changes', () => {
  test('G6 member updates: zero weight removes, update keeps added_at, new member gets the block time', async () => {
    const members = await membersAt(db(), 1, 8)
    expect(members.map((m) => [m.address, m.weight, m.metadata]).sort()).toEqual(
      [
        [B, '1', 'b2'],
        [C, '1', 'c'],
        [D, '2', 'd'],
      ].sort()
    )
    expect(members.find((m) => m.address === B)?.addedAt).toBe(at(2))
    expect(members.find((m) => m.address === D)?.addedAt).toBe(at(8))
    expect(await membersAt(db(), 1, 7)).toHaveLength(3)
  })

  test('G2 version +1 and total weight follow, the item carries the member diff', async () => {
    const [update] = (await items('GROUP', '1')).filter((i) => i.height === '8')
    expect(update.changes).toMatchObject({ version: '3', total_weight: '4' })
    expect(update.changes.members.map((m: Row) => [m.address, m.weight])).toEqual([
      [A, '0'],
      [D, '2'],
      [B, '1'],
    ])
    expect([...update.accounts].sort()).toEqual([A, B, D, P1].sort())
  })

  test('G6 a member who leaves is removed, with the version and the total', async () => {
    const [leave] = (await items('GROUP', '1')).filter((i) => i.height === '9')
    expect(leave.event_type).toBe('cosmos.group.v1.EventLeaveGroup')
    expect(leave.changes).toMatchObject({ version: '4', total_weight: '3' })
    expect(leave.accounts).toContain(C)
    expect((await membersAt(db(), 1, 9)).map((m) => m.address).sort()).toEqual([B, D].sort())
  })

  test('G15 a policy update bumps the policy version and aborts submitted proposals without an item', async () => {
    const g = await group(1)
    expect(g).toMatchObject({ version: '4', policy_version: '3' })
    expect(g.decision_policy.threshold).toBe('3')
    const aborted = await db()('group_proposal_v').where({ entry_id: '2', valid_from: '10' }).first()
    expect(aborted).toMatchObject({ status: 'PROPOSAL_STATUS_ABORTED' })
    expect((await items('GROUP_PROPOSAL', '2')).filter((i) => i.height === '10')).toEqual([])
    expect(await proposal(1)).toMatchObject({ status: 'PROPOSAL_STATUS_ACCEPTED' })
  })

  test('G15 members change and policy change items route to the corporation', async () => {
    const [policyItem] = (await items('GROUP', '1')).filter((i) => i.height === '10')
    expect(policyItem.changes.policy_version).toBe('3')
    expect(policyItem).toMatchObject({ corporation_ids: ['1'], corp_all: true })
  })
})

describe('withdraw, pruning, tally error', () => {
  test('G13 a withdrawn proposal, then its pruning at END_BLOCK without a tally', async () => {
    const p = await proposal(3)
    expect(p.status).toBe('PROPOSAL_STATUS_WITHDRAWN')
    const list = await items('GROUP_PROPOSAL', '3')
    expect(list.map((i) => [i.height, i.origin, i.event_type])).toEqual([
      ['11', 'TX', 'cosmos.group.v1.EventSubmitProposal'],
      ['12', 'TX', 'cosmos.group.v1.EventWithdrawProposal'],
      ['13', 'END_BLOCK', 'cosmos.group.v1.EventProposalPruned'],
    ])
    expect(list[1].changes).toEqual({ status: 'PROPOSAL_STATUS_WITHDRAWN' })
    expect(list[2].changes).toEqual({})
  })

  test('A7 pruning of an aborted proposal is an END_BLOCK item that changes nothing', async () => {
    const list = (await items('GROUP_PROPOSAL', '2')).filter((i) => i.origin === 'END_BLOCK')
    expect(list).toHaveLength(1)
    expect(list[0].changes).toEqual({})
    expect(list[0].tx_hash).toBeNull()
  })

  test('G14 a tally error rejects the proposal', async () => {
    const p = await proposal(6)
    expect(p.status).toBe('PROPOSAL_STATUS_REJECTED')
    const list = await items('GROUP_PROPOSAL', '6')
    const err = list.find((i) => i.event_type === 'cosmos.group.v1.EventTallyError')
    expect(err?.changes).toEqual({ status: 'PROPOSAL_STATUS_REJECTED' })
  })
})

describe('the end blocker tally (A6)', () => {
  test('a proposal short of the threshold is REJECTED after its voting period, with no item', async () => {
    const p = await proposal(4)
    expect(p).toMatchObject({ status: 'PROPOSAL_STATUS_REJECTED' })
    expect(p.final_tally_result).toEqual(JSON.parse(TALLY('1')))
    const list = await items('GROUP_PROPOSAL', '4')
    expect(list.map((i) => i.event_type)).toEqual(['cosmos.group.v1.EventSubmitProposal', 'cosmos.group.v1.EventVote'])
    const votes = (await db()('group_votes').where('proposal_id', '4')) as Row[]
    expect(votes.map((v) => [v.weight, v.weight_height])).toEqual([['1', '34']])
  })

  test('a proposal that reached the threshold is ACCEPTED at the first block after its voting period', async () => {
    const p = await proposal(5)
    expect(p).toMatchObject({ status: 'PROPOSAL_STATUS_ACCEPTED', executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN' })
    expect(p.final_tally_result).toEqual(JSON.parse(TALLY('3')))
    const versions = (await db()('group_proposal_v').where('entry_id', '5').orderBy('valid_from')) as Row[]
    expect(versions.map((v) => [v.valid_from, v.status])).toContainEqual(['36', 'PROPOSAL_STATUS_ACCEPTED'])
  })

  test('the tick keeps modified_at at the block time of the change', async () => {
    const p = await proposal(5)
    expect(BigInt(p.modified_at)).toBe(at(36))
  })
})

describe('modified_at', () => {
  test('a prune that changes nothing leaves it, and still writes its item', async () => {
    const p = await proposal(3)
    expect(p.status).toBe('PROPOSAL_STATUS_WITHDRAWN')
    expect(BigInt(p.modified_at)).toBe(at(12))
    const pruned = (await items('GROUP_PROPOSAL', '3')).filter(
      (i) => i.event_type === 'cosmos.group.v1.EventProposalPruned'
    )
    expect(pruned.map((i) => i.height)).toEqual(['13'])
  })

  test('a vote moves it', async () => {
    const version = (await db()('group_proposal_v').where({ entry_id: '4', valid_from: '14' }).first()) as Row
    expect(BigInt(version.modified_at)).toBe(at(14))
  })
})

describe('order of accounts (node order)', () => {
  test('20-byte accounts come before 32-byte ones, then by bytes', () => {
    const list = [addr32(1), addr(9), addr(2), addr32(0)].sort(byAccountBytes)
    expect(list).toEqual([addr(2), addr(9), addr32(0), addr32(1)])
  })
})
