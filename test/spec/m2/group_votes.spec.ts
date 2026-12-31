// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GR-QRY-5 List Votes (L4381-4400)
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { voteJson } from './_expected'
import { close, type Fx, OBJECTS, open, shape } from './_fixture'
import type { VoteRow } from './_model'

jest.setTimeout(180_000)

let fx: Fx
const VOTES = '/v5/group/votes'

beforeAll(async () => {
  fx = await open('groupvotes')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const votes = (query: string, h?: number) => get(fx.api, `${VOTES}?${query}`, h === undefined ? {} : at(h))
const all = (h = 961): VoteRow[] => fx.m.votesAt(h)
const key = (v: { proposal_id: string; voter: string }) => `${v.proposal_id}/${v.voter}`
const without = (o: any) => {
  const { id: _id, ...rest } = o
  return rest
}

// Rows of the response against the model; the row id is only checked for shape and order
function expectVotes(got: any[], want: VoteRow[], h: number): void {
  expect(got.map(key)).toEqual(want.map(key))
  got.forEach((v, i) => {
    expect(v.id).toMatch(/^[1-9][0-9]*$/)
    expect(without(v)).toEqual(voteJson(fx.m, want[i], h))
  })
}

describe('Q36 response and the sources of votes', () => {
  it('answers { votes, block_height } with the 253 votes of the recording in row order, every one as the model has it', async () => {
    const want = [...all()].sort((a, b) => a.seq - b.seq)
    expect(want).toHaveLength(253)
    const body = expectOk(await votes('proposal_id=1&limit=1024'))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'votes'])
    expect(body.block_height).toBe('961')
    // by proposal across all proposals
    const seen: any[] = []
    for (const id of fx.m.proposalIds(961)) {
      const res = expectOk(await votes(`proposal_id=${id}&sort=id&limit=1024`))
      seen.push(...res.votes)
    }
    expect(seen).toHaveLength(253)
    const byRow = [...seen].sort((a, b) => Number(a.id) - Number(b.id))
    expectVotes(byRow, want, 961)
  })

  it('every vote has the fields of the registry, ids are unique decimal strings', async () => {
    const body = expectOk(await votes('proposal_id=2&limit=1024'))
    expect(body.votes.length).toBeGreaterThan(0)
    for (const v of body.votes) shape(OBJECTS.vote, v)
    const rows = new Set<string>()
    for (const v of body.votes) rows.add(v.id)
    expect(rows.size).toBe(body.votes.length)
  })

  it('G11 G23 the implicit YES vote of each proposer of an EXEC_TRY submission is a vote, with the submission time and empty metadata', async () => {
    const p = fx.m.proposalAt('1', 961) as any
    const body = expectOk(await votes('proposal_id=1&limit=1024'))
    for (const who of p.proposers) {
      const v = body.votes.find((x: any) => x.voter === who)
      expect(v).toBeDefined()
      expect(v.option).toBe('VOTE_OPTION_YES')
      expect(v.metadata).toBe('')
      expect(v.submit_time).toBe(p.submit_time)
    }
  })

  it('G22 via_proposal_id names the corporation proposal that executed the vote; direct votes have null', async () => {
    const via = all().filter((v) => v.via_proposal_id)
    expect(via).toHaveLength(45)
    const v = via[0]
    const body = expectOk(await votes(`proposal_id=${v.proposal_id}&voter=${v.voter}`))
    expect(body.votes).toHaveLength(1)
    expect(body.votes[0].via_proposal_id).toBe(v.via_proposal_id)
    expect(body.votes[0].voter_corporation_id).toBe(fx.m.corporationOfPolicy(v.voter))
    const direct = all().find((x) => !x.via_proposal_id) as VoteRow
    const d = expectOk(await votes(`proposal_id=${direct.proposal_id}&voter=${direct.voter}`)).votes[0]
    expect(d.via_proposal_id).toBeNull()
  })
})

describe('Q36 filters', () => {
  it('proposal_id: the votes on that proposal', async () => {
    for (const id of ['1', '2', '3', '50', '151']) {
      const want = all()
        .filter((v) => v.proposal_id === id)
        .sort((a, b) => a.seq - b.seq)
      const body = expectOk(await votes(`proposal_id=${id}&sort=id&limit=1024`))
      expectVotes(body.votes, want, 961)
    }
  })

  it('voter: the votes of that account, in every proposal', async () => {
    const voters = [...new Set(all().map((v) => v.voter))]
    expect(voters.length).toBeGreaterThan(50)
    for (const who of voters.filter((_, i) => i % 6 === 0)) {
      const want = all()
        .filter((v) => v.voter === who)
        .sort((a, b) => a.seq - b.seq)
      const body = expectOk(await votes(`voter=${who}&sort=id&limit=1024`))
      expectVotes(body.votes, want, 961)
    }
  })

  it('proposal_id and voter combine with AND: the single vote, or none', async () => {
    const v = all()[5]
    expectVotes(expectOk(await votes(`proposal_id=${v.proposal_id}&voter=${v.voter}`)).votes, [v], 961)
    expect(expectOk(await votes(`proposal_id=${v.proposal_id}&voter=${makeAccount(4)}`)).votes).toEqual([])
  })

  it('an unknown proposal, a proposal of the plain group and an account that never voted give an empty list, not 404', async () => {
    expectOk(await votes('proposal_id=1'))
    expect(expectOk(await votes('proposal_id=9999')).votes).toEqual([])
    for (const id of ['26', '27', '28', '29']) expect(expectOk(await votes(`proposal_id=${id}`)).votes).toEqual([])
    expect(expectOk(await votes(`voter=${makeAccount(4)}`)).votes).toEqual([])
  })

  it('400 when neither proposal_id nor voter is given, for a malformed value, an unknown parameter', async () => {
    expectOk(await votes('proposal_id=1'))
    expectProblem(await get(fx.api, VOTES), 400)
    expectProblem(await votes('limit=10'), 400)
    expectProblem(await votes('proposal_id=0'), 400)
    expectProblem(await votes('proposal_id=abc'), 400)
    expectProblem(await votes('proposal_id=-1'), 400)
    expectProblem(await votes('voter=notanaccount'), 400)
    expectProblem(await votes('voter='), 400)
    expectProblem(await votes('proposal_id=1&foo=1'), 400)
    expectProblem(await votes('proposal_id=1&include_deleted=true'), 400)
  })
})

describe('pagination on the indexer row id', () => {
  it('default sort is -id, sort=id ascending, limit 64 by default, 1 to 1024', async () => {
    const asc = expectOk(await votes(`voter=${all()[0].voter}&sort=id&limit=1024`)).votes
    const desc = expectOk(await votes(`voter=${all()[0].voter}`)).votes
    expect(desc.map((v: any) => v.id)).toEqual([...asc].reverse().map((v: any) => v.id))
    expect(expectOk(await votes('proposal_id=2&limit=1')).votes).toHaveLength(1)
    for (const bad of ['0', '1025', 'abc']) expectProblem(await votes(`proposal_id=2&limit=${bad}`), 400)
    for (const bad of ['sort=voter', 'sort=proposal_id', 'min_id=x', 'max_id=-1']) {
      expectProblem(await votes(`proposal_id=2&${bad}`), 400)
    }
  })

  it('the cursor recipe walks the votes of a voter once; min_id inclusive, max_id exclusive', async () => {
    const who = [
      ...all()
        .reduce((m, v) => m.set(v.voter, (m.get(v.voter) ?? 0) + 1), new Map<string, number>())
        .entries(),
    ].sort((a, b) => b[1] - a[1])[0][0]
    const full = expectOk(await votes(`voter=${who}&sort=id&limit=1024`)).votes
    expect(full.length).toBeGreaterThan(3)
    const seen: string[] = []
    let page = expectOk(await votes(`voter=${who}&limit=2`))
    const pinned = Number(page.block_height)
    while (page.votes.length > 0) {
      seen.push(...page.votes.map((v: any) => v.id))
      page = expectOk(await votes(`voter=${who}&limit=2&max_id=${page.votes.at(-1).id}`, pinned))
    }
    expect(seen).toEqual(full.map((v: any) => v.id).reverse())
    const ids: string[] = full.map((v: any) => v.id)
    expect(
      expectOk(await votes(`voter=${who}&min_id=${ids[1]}&max_id=${ids[3]}&sort=id`)).votes.map((v: any) => v.id)
    ).toEqual(ids.slice(1, 3))
    expect(expectOk(await votes(`voter=${who}&min_id=${ids[1]}&max_id=${ids[1]}`)).votes).toEqual([])
  })
})

describe('G22 weight and Q43 At-Block-Height', () => {
  it('weight is the member weight in the group of the proposal policy, or the weight the final tally used for a closed proposal', async () => {
    const body = expectOk(await votes('proposal_id=3&limit=1024'))
    expect(body.votes).toHaveLength(3)
    for (const v of body.votes) expect(v.weight).toBe('1')
    for (const v of all().filter((x) => x.proposal_id === '50')) {
      const got = expectOk(await votes(`proposal_id=50&voter=${v.voter}`)).votes[0]
      expect(got.weight).toBe(voteJson(fx.m, v, 961).weight)
    }
  })

  it('votes are served as of the response block: proposal 3 at blocks 27, 28, 29, 30, 31', async () => {
    const counts: number[] = []
    for (const h of [27, 28, 29, 30, 31]) {
      const want = all(h)
        .filter((v) => v.proposal_id === '3')
        .sort((a, b) => a.seq - b.seq)
      const body = expectOk(await votes('proposal_id=3&sort=id&limit=1024', h))
      expect(body.block_height).toBe(String(h))
      expectVotes(body.votes, want, h)
      counts.push(body.votes.length)
    }
    expect(counts).toEqual([0, 1, 2, 3, 3])
  })

  it('every sampled height agrees with the model for the votes of one voter', async () => {
    const who = all()[0].voter
    for (const h of [19, 20, 100, 300, 600, 961]) {
      const want = all(h)
        .filter((v) => v.voter === who)
        .sort((a, b) => a.seq - b.seq)
      expectVotes(expectOk(await votes(`voter=${who}&sort=id&limit=1024`, h)).votes, want, h)
    }
  })

  it('400 above the last processed block', async () => {
    expectOk(await votes('proposal_id=1', 961))
    expectProblem(await votes('proposal_id=1', 962), 400)
  })
})
