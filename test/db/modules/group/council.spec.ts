import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { byAccountBytes } from '../../../../src/modules/group/members'
import { A, B, C, councilBlocks, councilGenesis, E, G_TIME, P1, P2, PC } from './council_scenario'
import { at, openScenario, type Row, type Scenario } from './scenario'

let s: Scenario

beforeAll(async () => {
  s = await openScenario()
  await s.run(councilBlocks(), await councilGenesis(), G_TIME)
}, 120000)

afterAll(async () => {
  await s?.t.close()
})

const db = () => s.t.db
const items = async (type: string, key: string) =>
  (await db()('activity_items').where({ entity_type: type, entity_key: key }).orderBy('id')) as Row[]
const current = async (table: string, id: number) =>
  (await db()(table)
    .where({ entry_id: String(id) })
    .whereNull('valid_to')
    .first()) as Row

describe('genesis state (G1, G3, G4, G23, A18)', () => {
  test('the council group and the corporation groups are seeded, the stray one is not', async () => {
    const rows = (await db()('group_state_v').whereNull('valid_to').orderBy('entry_id')) as Row[]
    expect(rows.map((r) => r.entry_id)).toEqual(['1', '2', '3'])
    expect(rows[0]).toMatchObject({ version: '1', total_weight: '2', policy_address: PC, policy_version: '2' })
    expect(rows[0].decision_policy).toEqual({
      '@type': '/cosmos.group.v1.PercentageDecisionPolicy',
      percentage: '0.6666',
      windows: { voting_period: '30s', min_execution_period: '10s' },
    })
    expect(BigInt(rows[0].created_at)).toBe(G_TIME)
  })

  test('the policy map anchors the council and the two corporations', async () => {
    const map = (await db()('policy_map').orderBy('group_id')) as Row[]
    expect(map.map((r) => [r.group_id, r.policy_address, r.corporation_id, r.council])).toEqual([
      ['1', PC, null, true],
      ['2', P1, '1', false],
      ['3', P2, '2', false],
    ])
  })

  test('members are stored with their weights and added times', async () => {
    const members = (await db()('group_members').where('group_id', '2').orderBy('address')) as Row[]
    expect(members.map((m) => [m.address, m.weight, m.metadata])).toEqual(
      [A, B, C].sort().map((a) => [a, '1', `m-${a.slice(-4)}`])
    )
    expect(BigInt(members[0].added_at)).toBe(G_TIME)
    expect(await db()('group_members').where('group_id', '4')).toHaveLength(0)
  })

  test('genesis proposers are stored in lower case', async () => {
    expect((await current('group_proposal_v', 1)).proposers).toEqual([P2])
  })

  test('G29 GENESIS group items are network scope for the council and corporation scope for the others', async () => {
    const [council] = await items('GROUP', '1')
    expect(council).toMatchObject({ origin: 'GENESIS', network: true, corp_all: false, height: '1' })
    expect(council.accounts.sort()).toEqual([P1, P2].sort())
    const [corp] = await items('GROUP', '2')
    expect(corp).toMatchObject({ origin: 'GENESIS', corp_all: true, corporation_ids: ['1'] })
    expect(corp.accounts.sort()).toEqual([A, B, C].sort())
    expect(await items('GROUP', '4')).toEqual([])
  })

  test('L966 a GENESIS group item carries the full seeded state, members included', async () => {
    const [corp] = await items('GROUP', '2')
    const members = corp.changes.members as { address: string; weight: string; metadata: string; added_at: string }[]
    expect(members.map((m) => [m.address, m.weight, m.metadata])).toEqual(
      [A, B, C].sort(byAccountBytes).map((a) => [a, '1', `m-${a.slice(-4)}`])
    )
    expect(corp.changes).toMatchObject({ group_id: '2', version: '2', total_weight: '3', policy_address: P1 })
  })

  test('genesis proposals and votes are loaded, those of the stray policy are not', async () => {
    const p = (await db()('group_proposal_v').where({ entry_id: '1', valid_from: '1' }).first()) as Row
    expect(p).toMatchObject({ status: 'PROPOSAL_STATUS_SUBMITTED', title: 'council one', group_policy_address: PC })
    expect(p.council_proposal_id).toBeNull()
    expect(await current('group_proposal_v', 2)).toBeUndefined()
    const votes = (await db()('group_votes').where('proposal_id', '1').orderBy('id')) as Row[]
    expect(votes.map((v) => [v.voter, v.option, v.via_proposal_id])).toContainEqual([P2, 'VOTE_OPTION_YES', null])
    expect(await db()('group_votes').where('proposal_id', '2')).toHaveLength(0)
    const [item] = await items('GROUP_PROPOSAL', '1')
    expect(item).toMatchObject({ origin: 'GENESIS', network: true })
  })
})

describe('proposals that act on the council (G20, G22)', () => {
  test('a corporation vote cast by a proposal is a vote of the corporation policy with via_proposal_id', async () => {
    const votes = (await db()('group_votes').where('proposal_id', '1').orderBy('id')) as Row[]
    expect(votes.map((v) => [v.voter, v.via_proposal_id])).toEqual([
      [P2, null],
      [P1, '10'],
    ])
    const [item] = (await items('GROUP_PROPOSAL', '1')).filter((i) => i.origin === 'PROPOSAL')
    expect(item).toMatchObject({ proposal_id: '10', event_type: 'cosmos.group.v1.EventVote', height: '3' })
    expect(item.changes).toEqual({})
  })

  test('council_proposal_id of a proposal that votes on a council proposal', async () => {
    expect((await current('group_proposal_v', 10)).council_proposal_id).toBe('1')
    expect((await current('group_proposal_v', 10)).status).toBe('PROPOSAL_STATUS_ACCEPTED')
  })

  test('council_proposal_id of a proposal that submitted a council proposal is set when that one is created', async () => {
    expect((await current('group_proposal_v', 3)).group_policy_address).toBe(PC)
    expect((await current('group_proposal_v', 11)).council_proposal_id).toBe('3')
    const [created] = (await items('GROUP_PROPOSAL', '3')).filter(
      (i) => i.event_type === 'cosmos.group.v1.EventSubmitProposal'
    )
    expect(created).toMatchObject({ origin: 'PROPOSAL', proposal_id: '11' })
  })

  test('a council proposal belongs to no corporation: its items are network scope', async () => {
    const list = await items('GROUP_PROPOSAL', '3')
    for (const i of list) expect(i).toMatchObject({ network: true, corp_all: false })
    expect(list.at(0)?.corporation_ids).toEqual([])
  })

  test('A6 the council proposals are tallied by the end blocker: accepted by percentage, rejected without votes', async () => {
    expect(await current('group_proposal_v', 1)).toMatchObject({ status: 'PROPOSAL_STATUS_ACCEPTED' })
    expect((await current('group_proposal_v', 1)).final_tally_result).toEqual({
      yes_count: '2',
      abstain_count: '0',
      no_count: '0',
      no_with_veto_count: '0',
    })
    expect(await current('group_proposal_v', 3)).toMatchObject({ status: 'PROPOSAL_STATUS_REJECTED' })
    expect(BigInt((await current('group_proposal_v', 3)).modified_at)).toBe(at(101))
    const weights = (await db()('group_votes').where('proposal_id', '1').orderBy('id')) as Row[]
    expect(weights.map((v) => [v.weight, v.weight_height])).toEqual([
      ['1', '5'],
      ['1', '5'],
    ])
  })

  test('G11 a nested EXEC_TRY submission records one yes vote per proposer of the outer proposal', async () => {
    const votes = (await db()('group_votes').where('proposal_id', '11')) as Row[]
    expect(votes.map((v) => [v.voter, v.option])).toEqual([[E, 'VOTE_OPTION_YES']])
    expect(BigInt(votes[0].submit_time)).toBe(at(4))
  })
})

describe('time of items', () => {
  test('the genesis time is the time of the GENESIS items', async () => {
    const [item] = await items('GROUP', '2')
    expect(BigInt(item.time_ns)).toBe(G_TIME)
  })
})
