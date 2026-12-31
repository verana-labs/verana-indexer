import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { encodeTimeNs } from '../../../src/core/encode'
import { expectRegistryShape } from '../../helper/registry_shape'
import { type GroupApi, openGroupApi } from '../modules/group/api_fixture'
import { A, B, C, councilBlocks, councilGenesis, E, F, G_TIME, P1, P2, PC } from '../modules/group/council_scenario'
import {
  A as HA,
  B as HB,
  C as HC,
  D as HD,
  P1 as HP1,
  handlerBlocks,
  submit,
  voteTx,
} from '../modules/group/handlers_scenario'
import {
  addr,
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
} from '../modules/group/scenario'

const M2 = { milestone: 'M2' } as const
const shape = (name: string, body: unknown) => expectRegistryShape(name, body, M2)
const proposalShape = (body: unknown) => expectRegistryShape('Proposal', body, { ...M2, optional: ['voter_vote'] })
const ids = (list: Row[]) => list.map((p) => p.id)

describe('council scenario', () => {
  let s: Scenario
  let api: GroupApi
  beforeAll(async () => {
    s = await openScenario()
    await s.run(councilBlocks(), await councilGenesis(), G_TIME)
    api = await openGroupApi(s)
  }, 120000)
  afterAll(async () => {
    await api?.close()
    await s?.t.close()
  })

  describe('GR-QRY-1 get corporation group (Q26)', () => {
    test('the group, its policy and the members in node order', async () => {
      const { status, json } = await api.get('/v5/group/get/1')
      expect(status).toBe(200)
      shape('CorporationGroup', json.group)
      expect(json.block_height).toBe('5')
      expect(json.group).toMatchObject({
        corporation_id: '1',
        group_id: '2',
        version: '2',
        total_weight: '3',
        metadata: 'group-2',
        created_at: encodeTimeNs(G_TIME, 'sub'),
      })
      expect(json.group.policy).toEqual({
        address: P1,
        version: '2',
        decision_policy: {
          '@type': '/cosmos.group.v1.ThresholdDecisionPolicy',
          threshold: '2',
          windows: { voting_period: '300s', min_execution_period: '0s' },
        },
        metadata: 'policy-2',
        created_at: encodeTimeNs(G_TIME, 'sub'),
      })
      expect(json.group.members.map((m: { address: string }) => m.address)).toEqual([A, B, C])
      expect(json.group.members[0]).toEqual({
        address: A,
        weight: '1',
        metadata: `m-${A.slice(-4)}`,
        added_at: encodeTimeNs(G_TIME, 'sub'),
      })
    })

    test('an unknown corporation, and the council, are 404; a bad id is 400', async () => {
      expect((await api.get('/v5/group/get/99')).status).toBe(404)
      expect((await api.get('/v5/group/get/0')).status).toBe(400)
      expect((await api.get('/v5/group/get/abc')).status).toBe(400)
    })

    test('At-Block-Height reads the state of that block', async () => {
      const { status, json } = await api.get('/v5/group/get/2', { 'At-Block-Height': '1' })
      expect(status).toBe(200)
      expect(json.block_height).toBe('1')
      expect(json.group.members.map((m: { address: string }) => m.address)).toEqual([E, F])
    })
  })

  describe('GR-QRY-2 list corporations by member (Q27-Q29)', () => {
    test('memberships of an account', async () => {
      const { status, json } = await api.get(`/v5/group/corporations-by-member?account=${A}`)
      expect(status).toBe(200)
      expect(json.memberships).toHaveLength(1)
      shape('CorporationMembership', json.memberships[0])
      expect(json.memberships[0]).toEqual({
        corporation_id: '1',
        weight: '1',
        metadata: `m-${A.slice(-4)}`,
        added_at: encodeTimeNs(G_TIME, 'sub'),
      })
    })

    test('Q28 the council membership is not listed', async () => {
      const { json } = await api.get(`/v5/group/corporations-by-member?account=${P1}`)
      expect(json.memberships).toEqual([])
    })

    test('account is required and must be a bech32 account; trust_data is served', async () => {
      expect((await api.get('/v5/group/corporations-by-member')).status).toBe(400)
      expect((await api.get('/v5/group/corporations-by-member?account=nope')).status).toBe(400)
      expect((await api.get(`/v5/group/corporations-by-member?account=${A}&trust_data=summary`)).status).toBe(200)
      expect((await api.get(`/v5/group/corporations-by-member?account=${A}&trust_sections=services`)).status).toBe(400)
    })

    test('Q29 min_id and max_id bound corporation_id', async () => {
      expect((await api.get(`/v5/group/corporations-by-member?account=${A}&max_id=1`)).json.memberships).toEqual([])
      expect((await api.get(`/v5/group/corporations-by-member?account=${A}&min_id=1`)).json.memberships).toHaveLength(1)
    })

    test('the membership at an earlier block', async () => {
      const { json } = await api.get(`/v5/group/corporations-by-member?account=${E}`, { 'At-Block-Height': '1' })
      expect(json.memberships.map((m: { corporation_id: string }) => m.corporation_id)).toEqual(['2'])
    })
  })

  describe('GR-QRY-3 list proposals (Q30-Q34)', () => {
    const list = async (query = '', headers: Record<string, string> = {}) => {
      const res = await api.get(`/v5/group/proposals${query}`, headers)
      expect(res.status).toBe(200)
      for (const p of res.json.proposals) proposalShape(p)
      return res.json.proposals as Row[]
    }

    test('Q34 proposals of anchored policies, newest first; the stray policy has none', async () => {
      expect(ids(await list())).toEqual(['11', '10', '3', '1'])
      expect(ids(await list('?sort=id'))).toEqual(['1', '3', '10', '11'])
    })

    test('G12 on-chain and derived fields of an executed corporation proposal', async () => {
      const [p] = (await list('?corporation_id=1')) as Row[]
      expect(p).toMatchObject({
        id: '10',
        group_policy_address: P1,
        proposers: [A],
        status: 'PROPOSAL_STATUS_ACCEPTED',
        executor_result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS',
        corporation_id: '1',
        council: false,
        executed_height: '3',
        earliest_execution: null,
        decision: null,
        council_proposal_id: '1',
        title: 'vote on council',
        group_version: '2',
        group_policy_version: '2',
      })
      expect(p.exec_tx_hash).toMatch(/^[0-9A-F]{64}$/)
      expect(p.tally).toEqual(p.final_tally_result)
      expect(p.tally.yes_count).toBe('2')
      expect(p.messages).toEqual([
        {
          '@type': '/cosmos.group.v1.MsgVote',
          proposal_id: '1',
          voter: P1,
          option: 'VOTE_OPTION_YES',
          metadata: '',
          exec: 'EXEC_UNSPECIFIED',
        },
      ])
      expect(p).not.toHaveProperty('voter_vote')
    })

    test('council and corporation filters', async () => {
      expect(ids(await list('?council=true'))).toEqual(['3', '1'])
      expect(ids(await list('?council=false'))).toEqual(['11', '10'])
      expect(ids(await list(`?group_policy_address=${PC}`))).toEqual(['3', '1'])
      expect(ids(await list('?corporation_id=2'))).toEqual(['11'])
      expect(ids(await list('?corporation_id=99'))).toEqual([])
      const [council] = await list('?council=true&limit=1')
      expect(council).toMatchObject({ corporation_id: null, council: true })
    })

    test('G20 council_proposal_id filter', async () => {
      expect(ids(await list('?council_proposal_id=1'))).toEqual(['10'])
      expect(ids(await list('?council_proposal_id=3'))).toEqual(['11'])
    })

    test('status and proposer filters', async () => {
      expect(ids(await list('?status=PROPOSAL_STATUS_ACCEPTED'))).toEqual(['11', '10', '1'])
      expect(ids(await list('?status=PROPOSAL_STATUS_REJECTED'))).toEqual(['3'])
      expect(ids(await list('?status=PROPOSAL_STATUS_SUBMITTED'))).toEqual([])
      expect(ids(await list(`?proposer=${P2}`))).toEqual(['3', '1'])
      expect(ids(await list(`?proposer=${A}`))).toEqual(['10'])
      expect((await api.get('/v5/group/proposals?status=ACCEPTED')).status).toBe(400)
    })

    test('modified_after is strict and counts the silent changes of the end blocker', async () => {
      expect(ids(await list(`?modified_after=${encodeTimeNs(at(3), 'sub')}`))).toEqual(['11', '3', '1'])
      expect(ids(await list(`?modified_after=${encodeTimeNs(at(101), 'sub')}`))).toEqual([])
      expect((await api.get('/v5/group/proposals?modified_after=yesterday')).status).toBe(400)
    })

    test('modified_after past the largest stored time is an empty list, not an error', async () => {
      expect(ids(await list('?modified_after=2999-01-01T00:00:00Z'))).toEqual([])
    })

    test('modified_after before the smallest stored time lists every proposal, not an error', async () => {
      expect(ids(await list('?modified_after=0001-01-01T00:00:00Z'))).toEqual(ids(await list('')))
    })

    test('G21 vote_of adds voter_vote and does not filter', async () => {
      const own = await list(`?vote_of=${A}`)
      expect(ids(own)).toEqual(['11', '10', '3', '1'])
      const byId = Object.fromEntries(own.map((p) => [p.id, p.voter_vote]))
      expect(byId).toEqual({ '11': null, '10': 'VOTE_OPTION_YES', '3': null, '1': null })
      expectRegistryShape('Proposal', own[0], M2)
      const council = await list(`?vote_of=${P1}&council=true`)
      expect(Object.fromEntries(council.map((p) => [p.id, p.voter_vote]))).toEqual({
        '3': null,
        '1': 'VOTE_OPTION_YES',
      })
    })

    test('Q31 pending_voter: submitted, voting open, member and has not voted', async () => {
      const early = { 'At-Block-Height': '2' }
      expect(ids(await list(`?pending_voter=${P1}`, early))).toEqual(['1'])
      expect(ids(await list(`?pending_voter=${B}`, early))).toEqual(['10'])
      expect(ids(await list(`?pending_voter=${A}`, early))).toEqual([])
      expect(ids(await list(`?pending_voter=${P2}`, early))).toEqual([])
      expect(ids(await list('?pending_voter_corporation_id=1', early))).toEqual(['1'])
      expect(ids(await list('?pending_voter_corporation_id=99', early))).toEqual([])
      expect(ids(await list(`?pending_voter=${B}`))).toEqual([])
    })

    test('pending_voter and pending_voter_corporation_id both have to hold', async () => {
      const early = { 'At-Block-Height': '2' }
      expect(ids(await list(`?pending_voter=${P1}&pending_voter_corporation_id=1`, early))).toEqual(['1'])
      expect(ids(await list(`?pending_voter=${B}&pending_voter_corporation_id=1`, early))).toEqual([])
      expect(ids(await list(`?pending_voter=${A}&pending_voter_corporation_id=1`, early))).toEqual([])
      expect(ids(await list(`?pending_voter=${P1}&pending_voter_corporation_id=2`, early))).toEqual([])
      expect(ids(await list(`?pending_voter=${B}&pending_voter_corporation_id=99`, early))).toEqual([])
    })

    test('a corporation id above 2^53 is looked up exactly', async () => {
      const safe = '9007199254740992'
      await s.t.db('policy_map').insert({
        policy_address: addr(77),
        group_id: '900',
        corporation_id: safe,
        council: false,
        created_height: '1',
        anchored_height: '1',
      })
      try {
        expect(ids(await list('?pending_voter_corporation_id=9007199254740993'))).toEqual([])
        expect((await api.get('/v5/group/get/9007199254740993')).status).toBe(404)
      } finally {
        await s.t.db('policy_map').where('corporation_id', safe).delete()
      }
    })

    test('G16, G18, G19 derived fields of a submitted proposal', async () => {
      const [ten] = await list('?corporation_id=1', { 'At-Block-Height': '2' })
      expect(ten).toMatchObject({ status: 'PROPOSAL_STATUS_SUBMITTED', executed_height: null, exec_tx_hash: null })
      expect(ten.tally).toEqual({ yes_count: '1', abstain_count: '0', no_count: '0', no_with_veto_count: '0' })
      expect(ten.final_tally_result.yes_count).toBe('0')
      expect(ten.earliest_execution).toBe(ten.submit_time)
      expect(ten.decision).toEqual({ required_yes_weight: '2', missing_yes_weight: '1', can_still_pass: true })
      expect(ten.council_proposal_id).toBe('1')
      const [one] = await list('?council=true', { 'At-Block-Height': '2' })
      expect(one.id).toBe('1')
      expect(one.decision).toEqual({
        required_yes_weight: '1.3332',
        missing_yes_weight: '0.3332',
        can_still_pass: true,
      })
      expect(one.earliest_execution).toBe(encodeTimeNs(G_TIME + 10_000_000_000n, 'sub'))
    })

    test('an accepted proposal that was not executed keeps its earliest execution', async () => {
      const closed = (await list('?council=true')).find((p) => p.id === '1')
      expect(closed).toMatchObject({
        status: 'PROPOSAL_STATUS_ACCEPTED',
        executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
      })
      expect(closed?.earliest_execution).toBe(encodeTimeNs(G_TIME + 10_000_000_000n, 'sub'))
      expect(closed?.decision).toBeNull()
    })

    test('an accepted proposal whose execution failed is final: no earliest execution', async () => {
      const result = (value: string) =>
        s.t.db('group_proposal_v').where('entry_id', '1').update({ executor_result: value })
      await result('PROPOSAL_EXECUTOR_RESULT_FAILURE')
      try {
        const closed = (await list('?council=true')).find((p) => p.id === '1')
        expect(closed).toMatchObject({ status: 'PROPOSAL_STATUS_ACCEPTED', earliest_execution: null })
      } finally {
        await result('PROPOSAL_EXECUTOR_RESULT_NOT_RUN')
      }
    })

    test('pagination: limit, min_id, max_id, empty range', async () => {
      expect(ids(await list('?limit=2'))).toEqual(['11', '10'])
      expect(ids(await list('?max_id=10'))).toEqual(['3', '1'])
      expect(ids(await list('?min_id=3&sort=id'))).toEqual(['3', '10', '11'])
      expect(ids(await list('?min_id=10&max_id=10'))).toEqual([])
    })
  })

  describe('GR-QRY-4 get proposal (Q35)', () => {
    test('a proposal, a council proposal, and the block it exists at', async () => {
      const ok = await api.get('/v5/group/proposal/10')
      expect(ok.status).toBe(200)
      proposalShape(ok.json.proposal)
      expect(ok.json.proposal.id).toBe('10')
      expect((await api.get('/v5/group/proposal/3')).json.proposal.council).toBe(true)
      expect((await api.get('/v5/group/proposal/10', { 'At-Block-Height': '1' })).status).toBe(404)
      expect((await api.get('/v5/group/proposal/1', { 'At-Block-Height': '1' })).status).toBe(200)
    })

    test('a proposal of a policy that anchors nothing, and an unknown one, are 404', async () => {
      expect((await api.get('/v5/group/proposal/2')).status).toBe(404)
      expect((await api.get('/v5/group/proposal/999')).status).toBe(404)
      expect((await api.get('/v5/group/proposal/0')).status).toBe(400)
    })
  })

  describe('GR-QRY-5 list votes (Q36, G22)', () => {
    const votes = async (query: string, headers: Record<string, string> = {}) => {
      const res = await api.get(`/v5/group/votes${query}`, headers)
      expect(res.status).toBe(200)
      for (const v of res.json.votes) expectRegistryShape('Vote', v, M2)
      return res.json.votes as Row[]
    }

    test('votes of a proposal, newest first, with the corporation of the voter and via_proposal_id', async () => {
      const list = await votes('?proposal_id=1')
      expect(list.map((v) => [v.voter, v.voter_corporation_id, v.via_proposal_id, v.weight, v.option])).toEqual([
        [P1, '1', '10', '1', 'VOTE_OPTION_YES'],
        [P2, '2', null, '1', 'VOTE_OPTION_YES'],
      ])
      expect(Number(list[0].id)).toBeGreaterThan(Number(list[1].id))
      expect(list[0].submit_time).toBe(encodeTimeNs(at(3), 'sub'))
    })

    test('votes of a voter, and of a voter on one proposal', async () => {
      expect((await votes(`?voter=${A}`)).map((v) => v.proposal_id)).toEqual(['10'])
      expect(await votes(`?voter=${A}&proposal_id=1`)).toEqual([])
      expect((await votes(`?voter=${P1}&proposal_id=1`)).map((v) => v.proposal_id)).toEqual(['1'])
    })

    test('Q36 neither proposal_id nor voter is 400', async () => {
      expect((await api.get('/v5/group/votes')).status).toBe(400)
      expect((await api.get('/v5/group/votes?voter=bad')).status).toBe(400)
    })

    test('votes of a proposal of an unanchored policy are not listed', async () => {
      expect(await votes('?proposal_id=2')).toEqual([])
      expect(await votes(`?voter=${A}&proposal_id=2`)).toEqual([])
    })

    test('a vote cast after the response block is not listed; the weight of an open proposal is the current one', async () => {
      const early = await votes('?proposal_id=1', { 'At-Block-Height': '2' })
      expect(early.map((v) => v.voter)).toEqual([P2])
      expect(early[0].weight).toBe('1')
    })

    test('pagination by row id', async () => {
      const all = await votes('?proposal_id=1')
      const first = await votes('?proposal_id=1&limit=1')
      expect(first.map((v) => v.id)).toEqual([all[0].id])
      expect((await votes(`?proposal_id=1&max_id=${all[0].id}`)).map((v) => v.id)).toEqual([all[1].id])
    })
  })

  test('every response carries block_height', async () => {
    for (const p of [
      '/v5/group/proposals',
      '/v5/group/proposal/1',
      '/v5/group/votes?proposal_id=1',
      '/v5/group/get/1',
    ]) {
      expect((await api.get(p)).json.block_height).toBe('5')
    }
  })
})

describe('handlers scenario', () => {
  let s: Scenario
  let api: GroupApi
  beforeAll(async () => {
    s = await openScenario()
    await s.run(handlerBlocks())
    api = await openGroupApi(s)
  }, 120000)
  afterAll(async () => {
    await api?.close()
    await s?.t.close()
  })

  test('G16 the tally skips a voter who is no longer a member; the weight is null then', async () => {
    const at7 = (await api.get('/v5/group/proposal/2', { 'At-Block-Height': '7' })).json.proposal
    expect(at7.tally.yes_count).toBe('1')
    const at8 = (await api.get('/v5/group/proposal/2', { 'At-Block-Height': '8' })).json.proposal
    expect(at8.status).toBe('PROPOSAL_STATUS_SUBMITTED')
    expect(at8.tally.yes_count).toBe('0')
    const votes = (await api.get('/v5/group/votes?proposal_id=2', { 'At-Block-Height': '8' })).json.votes
    expect(votes.map((v: { weight: string | null }) => v.weight)).toEqual([null])
    const before = (await api.get('/v5/group/votes?proposal_id=2', { 'At-Block-Height': '7' })).json.votes
    expect(before[0].weight).toBe('1')
  })

  test('G19 decision of a submitted proposal after a members change', async () => {
    const p = (await api.get('/v5/group/proposal/2', { 'At-Block-Height': '8' })).json.proposal
    expect(p.decision).toEqual({ required_yes_weight: '2', missing_yes_weight: '2', can_still_pass: true })
  })

  test('G15 an aborted proposal is served with its status and no decision', async () => {
    const p = (await api.get('/v5/group/proposal/2')).json.proposal
    expect(p).toMatchObject({ status: 'PROPOSAL_STATUS_ABORTED', decision: null, earliest_execution: null })
  })

  test('members are listed in the node order and the group is served at its height', async () => {
    const g = (await api.get('/v5/group/get/1')).json.group
    expect(g).toMatchObject({ version: '4', total_weight: '3' })
    expect(g.policy).toMatchObject({ version: '3' })
    expect(g.members.map((m: { address: string }) => m.address)).toEqual([HB, HD])
    const old = (await api.get('/v5/group/get/1', { 'At-Block-Height': '2' })).json.group
    expect(old.version).toBe('2')
    expect(old.members.map((m: { address: string }) => m.address)).toEqual([HA, HB, addr(3)])
  })

  test('a withdrawn and a pruned proposal stay served', async () => {
    expect((await api.get('/v5/group/proposal/3')).json.proposal.status).toBe('PROPOSAL_STATUS_WITHDRAWN')
  })
})

describe('tally of a proposal that ended without a tally', () => {
  let s: Scenario
  let api: GroupApi
  const reweigh = (height: number, who: string, weight: string) =>
    blk(height, at(height), {
      txs: [
        groupTx(
          '/cosmos.group.v1.MsgUpdateGroupMembers',
          { admin: HP1, groupId: '1', memberUpdates: [member(who, weight, '')] },
          [gev('EventUpdateGroup', { group_id: '1' })]
        ),
      ],
    })
  beforeAll(async () => {
    s = await openScenario()
    api = await openGroupApi(s)
    await s.run([
      blk(1, at(1)),
      blk(2, at(2), {
        txs: [
          createCorporationTx(
            1,
            1,
            HP1,
            [member(HA, '1', 'a'), member(HB, '1', 'b'), member(HC, '1', 'c')],
            thresholdPolicy('2', 20)
          ),
        ],
      }),
      blk(3, at(3), { txs: [submit(1, HA)] }),
      blk(4, at(4), { txs: [voteTx(1, HA)] }),
      blk(5, at(5), {
        txs: [
          groupTx('/cosmos.group.v1.MsgWithdrawProposal', { proposalId: '1', address: HA }, [
            gev('EventWithdrawProposal', { proposal_id: '1' }),
          ]),
        ],
      }),
      blk(6, at(6), { txs: [submit(2, HB)] }),
      blk(7, at(7), { txs: [voteTx(2, HB)] }),
      blk(8, at(8), {
        txs: [
          groupTx(
            '/cosmos.group.v1.MsgUpdateGroupPolicyDecisionPolicy',
            { admin: HP1, groupPolicyAddress: HP1, decisionPolicy: thresholdPolicy('3', 20) },
            [gev('EventUpdateGroupPolicy', { address: HP1 })]
          ),
        ],
      }),
      reweigh(9, HA, '5'),
      reweigh(10, HB, '7'),
      blk(11, at(11)),
    ])
  }, 120000)
  afterAll(async () => {
    await api?.close()
    await s?.t.close()
  })

  test('a withdrawn and an aborted proposal keep the tally they ended with when weights change', async () => {
    const zero = { yes_count: '0', abstain_count: '0', no_count: '0', no_with_veto_count: '0' }
    const live = (await api.get('/v5/group/proposal/1', { 'At-Block-Height': '4' })).json.proposal
    expect(live.status).toBe('PROPOSAL_STATUS_SUBMITTED')
    expect(live.tally.yes_count).toBe('1')
    for (const id of ['1', '2']) {
      const one = (await api.get(`/v5/group/proposal/${id}`)).json.proposal
      expect(one.final_tally_result).toEqual(zero)
      expect(one.tally).toEqual(one.final_tally_result)
    }
    const all = (await api.get('/v5/group/proposals')).json.proposals as Row[]
    expect(all.map((p) => p.status)).toEqual(['PROPOSAL_STATUS_ABORTED', 'PROPOSAL_STATUS_WITHDRAWN'])
    for (const p of all) expect(p.tally).toEqual(p.final_tally_result)
  })
})
