// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GR-QRY-3 List Proposals (L4325-4366) and IDX-GR-QRY-4 Get Proposal (L4367-4379)
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { proposalJson } from './_expected'
import { close, enc, type Fx, open, shapeProposal } from './_fixture'
import type { GroupState, ProposalState } from './_model'
import { allBlocks, jattr, located, parseNs } from './_recording'

jest.setTimeout(240_000)

let fx: Fx
const LIST = '/v5/group/proposals'
const ONE = '/v5/group/proposal'
const SUBMITTED = 'PROPOSAL_STATUS_SUBMITTED'

beforeAll(async () => {
  fx = await open('groupprop')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const list = (query = '', h?: number) => get(fx.api, `${LIST}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const one = (id: string | number, query = '', h?: number) =>
  get(fx.api, `${ONE}/${id}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const ids = (body: any): string[] => body.proposals.map((p: any) => p.id)
const desc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(b) - Number(a))
const asc = (xs: string[]): string[] => [...xs].sort((a, b) => Number(a) - Number(b))
const state = (id: string, h = 961): ProposalState => fx.m.proposalAt(id, h) as ProposalState
const all = (h = 961): ProposalState[] => fx.m.proposalIds(h).map((id) => state(id, h))
const isCouncil = (p: ProposalState): boolean => p.group_policy_address === fx.m.councilAccount

// The proposals the recording submits to a policy that anchors neither a corporation nor the council (group 20)
const hidden = (): string[] => {
  const seen = new Set<string>()
  for (const b of allBlocks()) {
    for (const l of located(b)) {
      if (l.ev.type.endsWith('EventSubmitProposal')) seen.add(jattr(l.ev, 'proposal_id'))
    }
  }
  return [...seen].filter((id) => fx.m.proposalAt(id, 961) === null).sort((a, b) => Number(a) - Number(b))
}

// One Proposal object against the model at the block (messages by @type only)
function expectProposal(actual: any, id: string, h: number, voteOf?: string): void {
  const { messages, ...rest } = actual
  expect(rest).toEqual(proposalJson(fx.m, id, h, voteOf))
  expect(messages.map((x: any) => x['@type'])).toEqual(state(id, h).messages.map((x: any) => x['@type']))
}

async function expectPage(query: string, want: string[], h = 961, voteOf?: string): Promise<any> {
  const body = expectOk(await list(`${query}${query ? '&' : ''}limit=1024`, h))
  expect(ids(body)).toEqual(desc(want))
  expect(body.block_height).toBe(String(h))
  for (const p of body.proposals) expectProposal(p, p.id, h, voteOf)
  return body
}

describe('Q33 response, order and bounds', () => {
  it('answers { proposals, block_height }: the 152 anchored proposals, id descending, limit 64 by default', async () => {
    const body = expectOk(await list())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'proposals'])
    expect(body.block_height).toBe('961')
    expect(ids(body)).toEqual(desc(fx.m.proposalIds(961)).slice(0, 64))
    expect(fx.m.proposalIds(961)).toHaveLength(152)
    expect(ids(expectOk(await list('limit=1024')))).toHaveLength(152)
  })

  it('G12 G16-G21 every proposal of the last block is the Proposal object the model gives (registry, fields, derived values)', async () => {
    const body = expectOk(await list('limit=1024'))
    for (const p of body.proposals) {
      shapeProposal(p)
      expect(Object.hasOwn(p, 'voter_vote')).toBe(false)
      expectProposal(p, p.id, 961)
    }
  })

  it('limit 1 to 1024; sort id, %2Bid, -id; min_id inclusive, max_id exclusive; empty range; bad values 400', async () => {
    expect(expectOk(await list('limit=1')).proposals).toHaveLength(1)
    for (const bad of ['0', '1025', 'abc', '-1']) expectProblem(await list(`limit=${bad}`), 400)
    expect(ids(expectOk(await list('sort=id&limit=1024')))).toEqual(asc(fx.m.proposalIds(961)))
    expect(ids(expectOk(await list('sort=%2Bid&limit=3')))).toEqual(['1', '2', '3'])
    expect(ids(expectOk(await list('sort=-id&limit=3')))).toEqual(desc(fx.m.proposalIds(961)).slice(0, 3))
    expect(ids(expectOk(await list('min_id=5&max_id=9&sort=id')))).toEqual(['5', '6', '7', '8'])
    expect(expectOk(await list('min_id=9&max_id=9')).proposals).toEqual([])
    expect(expectOk(await list('min_id=9&max_id=5')).proposals).toEqual([])
    for (const bad of ['sort=submit_time', 'min_id=x', 'max_id=-1']) expectProblem(await list(bad), 400)
  })

  it('a hidden proposal is never in a page: the ids skip the proposals of the plain group', async () => {
    const h = hidden()
    expect(h.length).toBeGreaterThan(0)
    for (const id of h) expect(ids(expectOk(await list('limit=1024')))).not.toContain(id)
    expect(ids(expectOk(await list(`min_id=${h[0]}&max_id=${Number(h[h.length - 1]) + 1}`)))).toEqual([])
  })

  it('pages of 40 with max_id walk every proposal once', async () => {
    const seen: string[] = []
    let page = expectOk(await list('limit=40'))
    const pinned = Number(page.block_height)
    while (page.proposals.length > 0) {
      seen.push(...ids(page))
      page = expectOk(await list(`limit=40&max_id=${ids(page).at(-1)}`, pinned))
    }
    expect(seen).toEqual(desc(fx.m.proposalIds(961)))
  })
})

describe('Q30 filters', () => {
  it('corporation_id: the proposals of the policy of the corporation', async () => {
    let nonEmpty = 0
    for (const id of fx.m.corpIds(961)) {
      const policy = (fx.m.corpAt(id, 961) as any).policy_address
      const want = all()
        .filter((p) => p.group_policy_address === policy)
        .map((p) => p.id)
      if (want.length > 0) nonEmpty++
      await expectPage(`corporation_id=${id}`, want)
    }
    expect(nonEmpty).toBeGreaterThan(20)
  })

  it('corporation_id: a corporation that does not exist gives an empty list', async () => {
    expectOk(await list('corporation_id=1'))
    expect(expectOk(await list('corporation_id=9999')).proposals).toEqual([])
    expect(expectOk(await list('corporation_id=4', 16)).proposals).toEqual([])
  })

  it('group_policy_address: a corporation policy or the council account', async () => {
    const policy = (fx.m.corpAt('1', 961) as any).policy_address
    await expectPage(
      `group_policy_address=${policy}`,
      all()
        .filter((p) => p.group_policy_address === policy)
        .map((p) => p.id)
    )
    const council = all()
      .filter(isCouncil)
      .map((p) => p.id)
    expect(council.length).toBe(15)
    await expectPage(`group_policy_address=${fx.m.councilAccount}`, council)
    expect(expectOk(await list(`group_policy_address=${makeAccount(5)}`)).proposals).toEqual([])
  })

  it('council: true keeps the 15 council proposals, false the corporation proposals', async () => {
    const council = all()
      .filter(isCouncil)
      .map((p) => p.id)
    await expectPage('council=true', council)
    await expectPage(
      'council=false',
      all()
        .filter((p) => !isCouncil(p))
        .map((p) => p.id)
    )
    expectProblem(await list('council=maybe'), 400)
  })

  it('G20 council_proposal_id: the corporation proposals whose council_proposal_id is this council proposal', async () => {
    let checked = 0
    for (const c of all()
      .filter(isCouncil)
      .map((p) => p.id)) {
      const want = all()
        .filter((p) => p.council_proposal_id === c)
        .map((p) => p.id)
      if (want.length > 0) checked++
      await expectPage(`council_proposal_id=${c}`, want)
    }
    expect(checked).toBeGreaterThan(5)
    expect(expectOk(await list('council_proposal_id=9999')).proposals).toEqual([])
    expectProblem(await list('council_proposal_id=abc'), 400)
  })

  it('status: each of the five values, by the status at the response block', async () => {
    const statuses = [
      'PROPOSAL_STATUS_SUBMITTED',
      'PROPOSAL_STATUS_ACCEPTED',
      'PROPOSAL_STATUS_REJECTED',
      'PROPOSAL_STATUS_ABORTED',
      'PROPOSAL_STATUS_WITHDRAWN',
    ]
    for (const s of statuses)
      await expectPage(
        `status=${s}`,
        all()
          .filter((p) => p.status === s)
          .map((p) => p.id)
      )
    expect(expectOk(await list('status=PROPOSAL_STATUS_SUBMITTED')).proposals).toEqual([])
    // proposal 3 is submitted at block 27 and accepted at 31
    expect(ids(expectOk(await list('status=PROPOSAL_STATUS_SUBMITTED&limit=1024', 30)))).toContain('3')
    expect(ids(expectOk(await list('status=PROPOSAL_STATUS_ACCEPTED&limit=1024', 30)))).not.toContain('3')
    expect(ids(expectOk(await list('status=PROPOSAL_STATUS_ACCEPTED&limit=1024', 31)))).toContain('3')
  })

  it('400 for a status that is not one of the five: unspecified, lower case, a code, the executor result', async () => {
    expectOk(await list('status=PROPOSAL_STATUS_ACCEPTED'))
    for (const bad of [
      'PROPOSAL_STATUS_UNSPECIFIED',
      'proposal_status_accepted',
      '2',
      'ACCEPTED',
      'PROPOSAL_EXECUTOR_RESULT_SUCCESS',
    ]) {
      expectProblem(await list(`status=${bad}`), 400)
    }
  })

  it('proposer: the proposals whose proposers include the account', async () => {
    const proposers = new Set(all().flatMap((p) => p.proposers))
    expect(proposers.size).toBeGreaterThan(30)
    for (const who of [...proposers].filter((_, i) => i % 7 === 0)) {
      await expectPage(
        `proposer=${who}`,
        all()
          .filter((p) => p.proposers.includes(who))
          .map((p) => p.id)
      )
    }
    expect(expectOk(await list(`proposer=${makeAccount(9)}`)).proposals).toEqual([])
  })

  it('400 for an account that is not bech32 in proposer, pending_voter, vote_of', async () => {
    expectOk(await list(`proposer=${makeAccount(9)}`))
    for (const p of ['proposer', 'pending_voter', 'vote_of']) {
      expectProblem(await list(`${p}=notanaccount`), 400)
      expectProblem(await list(`${p}=`), 400)
    }
  })

  it('Q31 pending_voter: submitted, voting period not ended, a current member that has not voted', async () => {
    const heights = [19, 27, 28, 29, 30, 48, 56, 64, 70, 72, 100, 107, 111, 113, 120, 138, 153, 255]
    let positive = 0
    for (const h of heights) {
      const t = fx.m.timeNs(h)
      const members = new Map<string, Set<string>>()
      for (const p of all(h)) {
        const g = fx.m.groupAt(fx.m.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState
        members.set(p.id, new Set(g.members.map((x) => x.address)))
      }
      const votes = fx.m.votesAt(h)
      const candidates = new Set([...members.values()].flatMap((s) => [...s]))
      for (const who of [...candidates].filter((_, i) => i % 4 === 0)) {
        const want = all(h)
          .filter(
            (p) =>
              p.status === SUBMITTED &&
              parseNs(p.voting_period_end) > t &&
              members.get(p.id)?.has(who) &&
              !votes.some((v) => v.proposal_id === p.id && v.voter === who)
          )
          .map((p) => p.id)
        if (want.length > 0) positive++
        await expectPage(`pending_voter=${who}`, want, h)
      }
    }
    expect(positive).toBeGreaterThan(3)
  })

  it('Q31 pending_voter_corporation_id: the same with the policy address of the corporation (the council proposals of a member)', async () => {
    const heights = [27, 28, 29, 30]
    for (const h of heights) {
      const t = fx.m.timeNs(h)
      for (const corp of ['1', '2', '3']) {
        const who = (fx.m.corpAt(corp, h) as any).policy_address
        const want = all(h)
          .filter(
            (p) =>
              p.status === SUBMITTED &&
              parseNs(p.voting_period_end) > t &&
              (fx.m.groupAt(fx.m.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState).members.some(
                (x) => x.address === who
              ) &&
              !fx.m.votesAt(h).some((v) => v.proposal_id === p.id && v.voter === who)
          )
          .map((p) => p.id)
        await expectPage(`pending_voter_corporation_id=${corp}`, want, h)
      }
    }
    expect(expectOk(await list('pending_voter_corporation_id=9999')).proposals).toEqual([])
    expectProblem(await list('pending_voter_corporation_id=abc'), 400)
  })

  it('Q31 pending_voter with pending_voter_corporation_id: both must hold', async () => {
    const h = 29
    const t = fx.m.timeNs(h)
    const pendingFor = (p: ReturnType<typeof all>[number], who: string): boolean =>
      p.status === SUBMITTED &&
      parseNs(p.voting_period_end) > t &&
      (fx.m.groupAt(fx.m.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState).members.some(
        (x) => x.address === who
      ) &&
      !fx.m.votesAt(h).some((v) => v.proposal_id === p.id && v.voter === who)
    const policies = ['1', '2', '3'].map((corp) => (fx.m.corpAt(corp, h) as any).policy_address as string)
    const members = new Set(
      all(h).flatMap((p) =>
        (fx.m.groupAt(fx.m.groupOfPolicy.get(p.group_policy_address) as string, h) as GroupState).members.map(
          (x) => x.address
        )
      )
    )
    let positive = 0
    let narrowed = 0
    for (const [i, corp] of ['1', '2', '3'].entries()) {
      for (const who of [...new Set([...policies, ...members])]) {
        const want = all(h)
          .filter((p) => pendingFor(p, who) && pendingFor(p, policies[i]))
          .map((p) => p.id)
        if (want.length > 0) positive++
        if (want.length < all(h).filter((p) => pendingFor(p, policies[i])).length) narrowed++
        await expectPage(`pending_voter=${who}&pending_voter_corporation_id=${corp}`, want, h)
      }
    }
    expect(positive).toBeGreaterThan(0)
    expect(narrowed).toBeGreaterThan(0)
    expect(expectOk(await list(`pending_voter=${policies[0]}&pending_voter_corporation_id=9999`, h)).proposals).toEqual(
      []
    )
  })

  it('G21 vote_of adds voter_vote to every proposal and does not filter', async () => {
    const voter = fx.m.votesAt(961)[0].voter
    const body = expectOk(await list(`vote_of=${voter}&limit=1024`))
    expect(ids(body)).toEqual(desc(fx.m.proposalIds(961)))
    for (const p of body.proposals) {
      shapeProposal(p)
      expectProposal(p, p.id, 961, voter)
      expect(['VOTE_OPTION_YES', null]).toContain(p.voter_vote)
    }
    const voted = body.proposals.filter((p: any) => p.voter_vote !== null)
    expect(voted.length).toBeGreaterThan(0)
    expect(voted.length).toBeLessThan(body.proposals.length)
    const stranger = expectOk(await list(`vote_of=${makeAccount(11)}&limit=1024`))
    expect(stranger.proposals.every((p: any) => p.voter_vote === null)).toBe(true)
    // the implicit EXEC_TRY vote of a proposer counts as a vote
    const p1 = state('1')
    const withProposer = expectOk(await list(`vote_of=${p1.proposers[0]}&limit=1024`))
    expect(withProposer.proposals.find((p: any) => p.id === '1').voter_vote).toBe('VOTE_OPTION_YES')
  })

  it('vote_of combines with the filters: council=true&vote_of gives voter_vote on the council proposals only', async () => {
    const who = (fx.m.corpAt('1', 961) as any).policy_address
    await expectPage(
      'council=true',
      all()
        .filter(isCouncil)
        .map((p) => p.id)
    )
    const body = expectOk(await list(`council=true&vote_of=${who}&limit=1024`))
    expect(ids(body)).toEqual(
      desc(
        all()
          .filter(isCouncil)
          .map((p) => p.id)
      )
    )
    for (const p of body.proposals) expectProposal(p, p.id, 961, who)
  })

  it('modified_after: submitted, voted, tallied, executed, withdrawn or aborted strictly after the time', async () => {
    for (const h of [27, 31, 37, 200, 500]) {
      const t = fx.m.timeNs(h)
      const want = all()
        .filter((p) => p.modified_ns > t)
        .map((p) => p.id)
      const body = expectOk(await list(`modified_after=${enc(fx.m.timeOf(h))}&limit=1024`))
      expect(ids(body)).toEqual(desc(want))
    }
    expect(expectOk(await list('modified_after=2999-01-01T00:00:00Z')).proposals).toEqual([])
    expect(ids(expectOk(await list('modified_after=2000-01-01T00:00:00Z&limit=1024')))).toHaveLength(152)
    for (const bad of ['yesterday', '2026-12-15', '2026-12-15T19:32:19+01:00']) {
      expectProblem(await list(`modified_after=${enc(bad)}`), 400)
    }
  })

  it('filters combine with AND', async () => {
    const who = (fx.m.corpAt('1', 961) as any).policy_address
    await expectPage(
      `council=false&status=PROPOSAL_STATUS_ACCEPTED&proposer=${state('1').proposers[0]}`,
      all()
        .filter(
          (p) =>
            !isCouncil(p) && p.status === 'PROPOSAL_STATUS_ACCEPTED' && p.proposers.includes(state('1').proposers[0])
        )
        .map((p) => p.id)
    )
    expect(expectOk(await list(`council=true&corporation_id=1`)).proposals).toEqual([])
    await expectPage(
      `group_policy_address=${who}&council=false`,
      all()
        .filter((p) => p.group_policy_address === who)
        .map((p) => p.id)
    )
  })
})

describe('A19 and Q43 the status, tally and decision follow the blocks', () => {
  it('the list at every height with a pending proposal agrees with the model', async () => {
    const heights: number[] = []
    for (let h = 17; h <= 961; h++) {
      if (all(h).some((p) => p.status === SUBMITTED)) heights.push(h)
    }
    expect(heights.length).toBeGreaterThan(60)
    for (const h of heights) {
      const body = expectOk(await list('limit=1024', h))
      expect(ids(body)).toEqual(desc(fx.m.proposalIds(h)))
      for (const p of body.proposals) expectProposal(p, p.id, h)
    }
  })

  it('proposal 3 of the council over blocks 26 to 38: not there, submitted, tallying, accepted with a failed run, then executed', async () => {
    const seen: Record<number, any> = {}
    for (const h of [26, 27, 28, 29, 30, 31, 34, 36, 37, 38]) {
      const res = await one(3, '', h)
      if (h === 26) {
        expectProblem(res, 404)
        continue
      }
      seen[h] = expectOk(res).proposal
      expectProposal(seen[h], '3', h)
    }
    expect(seen[27].status).toBe(SUBMITTED)
    expect(seen[27].tally.yes_count).toBe('0')
    expect(seen[28].tally.yes_count).toBe('1')
    expect(seen[30].tally.yes_count).toBe('3')
    expect(seen[30].decision).toEqual({ required_yes_weight: '1.9998', missing_yes_weight: '0', can_still_pass: true })
    expect(seen[31].status).toBe('PROPOSAL_STATUS_ACCEPTED')
    expect(seen[31].executor_result).toBe('PROPOSAL_EXECUTOR_RESULT_FAILURE')
    expect(seen[31].decision).toBeNull()
    expect(seen[31].executed_height).toBeNull()
    // a failed proposal is final (L4561)
    expect(seen[31].earliest_execution).toBeNull()
    expect(seen[36].earliest_execution).toBeNull()
    expect(seen[37].executor_result).toBe('PROPOSAL_EXECUTOR_RESULT_SUCCESS')
    expect(seen[37].executed_height).toBe('37')
    expect(seen[37].exec_tx_hash).toMatch(/^[0-9A-F]{64}$/)
    expect(seen[37].earliest_execution).toBeNull()
    expect(seen[37].final_tally_result).toEqual(seen[37].tally)
  })

  it('L4561 earliest_execution is null unless submitted, or accepted and not run: a failed proposal is final', async () => {
    let failed = 0
    for (const p of all()) {
      const body = expectOk(await one(p.id)).proposal
      const waiting =
        p.status === 'PROPOSAL_STATUS_SUBMITTED' ||
        (p.status === 'PROPOSAL_STATUS_ACCEPTED' && p.executor_result.endsWith('NOT_RUN'))
      if (p.status === 'PROPOSAL_STATUS_ACCEPTED' && p.executor_result.endsWith('FAILURE')) failed++
      if (waiting) expect(body.earliest_execution).not.toBeNull()
      else expect(body.earliest_execution).toBeNull()
    }
    expect(failed).toBe(23)
  })

  it('G19 decision for a percentage policy (council) and a threshold policy, at the heights where proposals are submitted', async () => {
    const kinds = new Set<string>()
    for (const h of [19, 27, 28, 48, 100, 120]) {
      for (const p of all(h).filter((x) => x.status === SUBMITTED)) {
        const body = expectOk(await one(p.id, '', h)).proposal
        expect(body.decision).toEqual(fx.m.decision(p, h))
        kinds.add(isCouncil(p) ? 'percentage' : 'threshold')
        expect(typeof body.decision.can_still_pass).toBe('boolean')
      }
    }
    expect([...kinds].sort()).toEqual(['percentage', 'threshold'])
  })
})

describe('GR-QRY-4 L4367-4379 get proposal', () => {
  it('answers { proposal, block_height }, a pruned proposal included (every proposal of the recording is pruned)', async () => {
    const body = expectOk(await one(2))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'proposal'])
    expect(body.block_height).toBe('961')
    shapeProposal(body.proposal)
    expectProposal(body.proposal, '2', 961)
  })

  it('every anchored proposal answers the object of the list', async () => {
    for (const p of all()) expectProposal(expectOk(await one(p.id)).proposal, p.id, 961)
  })

  it('voter_vote is not a parameter of Get: vote_of answers 400', async () => {
    expectOk(await one(2))
    expectProblem(await one(2, `vote_of=${makeAccount(1)}`), 400)
  })

  it('G1 L4376 404 for a proposal of a policy that anchors neither a corporation nor the council, and for an id never used', async () => {
    expectOk(await one(25))
    for (const id of hidden()) expectProblem(await one(id), 404)
    expectProblem(await one(9999), 404)
  })

  it('Q43 404 before the proposal is submitted, and 400 above the last block', async () => {
    expectProblem(await one(1, '', 18), 404)
    expectOk(await one(1, '', 19))
    expectProblem(await one(1, '', 962), 400)
  })

  it('400 for an id that is not a positive uint64, an unknown parameter', async () => {
    expectOk(await one(1))
    for (const bad of ['0', 'abc', '-1', '1.5']) expectProblem(await one(bad), 400)
    expectProblem(await one(1, 'foo=1'), 400)
  })
})

describe('L181 parameters that do not exist in this version', () => {
  it('400 for an unknown parameter of List Proposals, and for include_deleted', async () => {
    expectOk(await list('limit=1'))
    expectProblem(await list('foo=1'), 400)
    expectProblem(await list('include_deleted=true'), 400)
    expectProblem(await list('voter=abc'), 400)
    expectProblem(await list('', 962), 400)
  })
})
