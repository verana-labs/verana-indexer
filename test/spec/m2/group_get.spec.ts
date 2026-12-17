// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GR-QRY-1 Get Corporation Group (L4283-4304) and IDX-GR-QRY-2 List Corporations By Member (L4306-4323)
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { groupJson } from './_expected'
import { close, type Fx, OBJECTS, open, shape } from './_fixture'
import { accountOfValoper, type GroupState, valoperOf } from './_model'

jest.setTimeout(120_000)

let fx: Fx
const GET = '/v5/group/get'
const BY = '/v5/group/corporations-by-member'

beforeAll(async () => {
  fx = await open('groupget')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const byCorp = (id: string | number, query = '', h?: number) =>
  get(fx.api, `${GET}/${id}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const byMember = (query: string, h?: number) => get(fx.api, `${BY}?${query}`, h === undefined ? {} : at(h))

// Member order is not stated by the spec: lists are compared by address
const sorted = (g: any) => ({
  ...g,
  members: [...g.members].sort((a: any, b: any) => (a.address < b.address ? -1 : 1)),
})

describe('GR-QRY-1 L4283-4304 get corporation group', () => {
  it('answers { group, block_height }; group holds the echo, the group fields, the policy and the members', async () => {
    const body = expectOk(await byCorp(4))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'group'])
    expect(body.block_height).toBe('961')
    expect(Object.keys(body.group).sort()).toEqual(
      ['corporation_id', 'created_at', 'group_id', 'members', 'metadata', 'policy', 'total_weight', 'version'].sort()
    )
    expect(body.group.corporation_id).toBe('4')
    expect(Object.keys(body.group.policy).sort()).toEqual([
      'address',
      'created_at',
      'decision_policy',
      'metadata',
      'version',
    ])
    shape(OBJECTS.group, body.group)
  })

  it('every corporation of the last block has the group state of the model', async () => {
    for (const id of fx.m.corpIds(961)) {
      const body = expectOk(await byCorp(id))
      expect(sorted(body.group)).toEqual(sorted(groupJson(fx.m, id, 961)))
      expect(body.group.policy.address).toBe((fx.m.corpAt(id, 961) as any).policy_address)
    }
  })

  it('E-encodings: versions and total_weight are strings, group_id a decimal string, times keep the sub-second part', async () => {
    const g = expectOk(await byCorp(4)).group
    expect(g.group_id).toBe('5')
    expect(g.version).toBe('2')
    expect(g.policy.version).toBe('2')
    expect(g.total_weight).toBe('3')
    expect(g.created_at).toBe(fx.m.timeOf(17))
    expect(g.created_at).toMatch(/\.[0-9]{9}Z$/)
    expect(g.policy.created_at).toBe(fx.m.timeOf(17))
    for (const x of g.members) expect(x.added_at).toBe(fx.m.timeOf(17))
    for (const x of g.members) expect(typeof x.weight).toBe('string')
  })

  it('G3 decision_policy is the proto JSON with its @type: Threshold or Percentage, with the windows in seconds', async () => {
    const kinds = new Set<string>()
    for (const id of fx.m.corpIds(961)) {
      const p = expectOk(await byCorp(id)).group.policy.decision_policy
      kinds.add(p['@type'])
      if (p['@type'].endsWith('ThresholdDecisionPolicy')) expect(typeof p.threshold).toBe('string')
      else expect(typeof p.percentage).toBe('string')
      expect(p.windows.voting_period).toMatch(/^[0-9]+s$/)
      expect(p.windows.min_execution_period).toMatch(/^[0-9]+s$/)
    }
    expect([...kinds].sort()).toEqual([
      '/cosmos.group.v1.PercentageDecisionPolicy',
      '/cosmos.group.v1.ThresholdDecisionPolicy',
    ])
  })

  it('G2 the group of a genesis corporation has version 1 and that of a created corporation version 2 (G8)', async () => {
    expect(expectOk(await byCorp(1)).group.version).toBe('1')
    expect(expectOk(await byCorp(1)).group.policy.version).toBe('1')
    expect(expectOk(await byCorp(1)).group.group_id).toBe('2')
    expect(expectOk(await byCorp(4)).group.version).toBe('2')
  })

  it('G1 the admin is not surfaced and the council group is not returned', async () => {
    const g = expectOk(await byCorp(1)).group
    expect(Object.hasOwn(g, 'admin')).toBe(false)
    expect(Object.hasOwn(g.policy, 'admin')).toBe(false)
    expect(g.group_id).not.toBe('1')
  })

  it('Q43 At-Block-Height: 404 before the corporation, and the group of the block after', async () => {
    expectProblem(await byCorp(4, '', 16), 404)
    const g = expectOk(await byCorp(4, '', 17)).group
    expect(sorted(g)).toEqual(sorted(groupJson(fx.m, '4', 17)))
    for (const h of [17, 40, 400, 919, 961]) {
      for (const id of fx.m.corpIds(h).filter((_, i) => i % 9 === 0)) {
        expect(sorted(expectOk(await byCorp(id, '', h)).group)).toEqual(sorted(groupJson(fx.m, id, h)))
      }
    }
  })

  it('404 for a corporation that does not exist at the block; 400 for a bad id, an unknown parameter, a block too high', async () => {
    expectOk(await byCorp(56))
    expectProblem(await byCorp(57), 404)
    expectProblem(await byCorp(99999), 404)
    for (const bad of ['0', 'abc', '-1', '1.5']) expectProblem(await byCorp(bad), 400)
    expectProblem(await byCorp(1, 'foo=1'), 400)
    expectProblem(await byCorp(1, '', 962), 400)
  })
})

describe('GR-QRY-2 L4306-4323 corporations by member', () => {
  const membersOf = (h = 961) => {
    const out = new Map<string, { corporation_id: string; weight: string; metadata: string; added_at: string }[]>()
    for (const id of fx.m.corpIds(h)) {
      const g = fx.m.groupAt(fx.m.groupOfCorp.get(id) as string, h) as GroupState
      for (const x of g.members) {
        const l = out.get(x.address) ?? []
        l.push({ corporation_id: id, weight: x.weight, metadata: x.metadata, added_at: x.added_at })
        out.set(x.address, l)
      }
    }
    return out
  }
  const byIdDesc = (l: any[]) => [...l].sort((a, b) => Number(b.corporation_id) - Number(a.corporation_id))

  it('answers { memberships, block_height } with { corporation_id, weight, metadata, added_at } each, id descending', async () => {
    const [account] = [...membersOf().entries()].find(([, l]) => l.length >= 4) as [string, any[]]
    const body = expectOk(await byMember(`account=${account}`))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'memberships'])
    expect(body.block_height).toBe('961')
    expect(body.memberships).toEqual(byIdDesc(membersOf().get(account) as any[]))
    expect(body.memberships.length).toBeGreaterThanOrEqual(4)
    for (const m of body.memberships) shape(OBJECTS.membership, m)
  })

  it('Q28 every member account of the recording gets the corporations whose group it belongs to', async () => {
    const all = membersOf()
    expect(all.size).toBeGreaterThan(60)
    for (const [account, want] of [...all.entries()].filter((_, i) => i % 3 === 0)) {
      expect(expectOk(await byMember(`account=${account}`)).memberships).toEqual(byIdDesc(want))
    }
  })

  it('Q28 the council membership is not here: a corporation policy account gets no membership', async () => {
    const policy = (fx.m.corpAt('1', 961) as any).policy_address
    expect(fx.m.councilMembers(961).map((x) => x.address)).toContain(policy)
    expect(expectOk(await byMember(`account=${policy}`)).memberships).toEqual([])
  })

  it('an account that is a member of no group gets an empty list', async () => {
    expectOk(await byMember(`account=${[...membersOf().keys()][0]}`))
    expect(expectOk(await byMember(`account=${makeAccount(3)}`)).memberships).toEqual([])
  })

  it('Q29 min_id and max_id bound the corporation_id, sort picks the direction, limit pages', async () => {
    const account = 'verana17cgjxe8v46zpugmvnd8a7hx9y9wynlz7gmfm8m'
    const want = byIdDesc(membersOf().get(account) as any[])
    expect(want.map((x) => x.corporation_id)).toEqual(['45', '44', '43', '42'])
    const q = (extra: string) => byMember(`account=${account}&${extra}`)
    expect(expectOk(await q('sort=id')).memberships.map((x: any) => x.corporation_id)).toEqual(['42', '43', '44', '45'])
    expect(expectOk(await q('sort=%2Bid')).memberships.map((x: any) => x.corporation_id)).toEqual([
      '42',
      '43',
      '44',
      '45',
    ])
    expect(expectOk(await q('sort=-id')).memberships.map((x: any) => x.corporation_id)).toEqual([
      '45',
      '44',
      '43',
      '42',
    ])
    expect(expectOk(await q('min_id=43&max_id=45&sort=id')).memberships.map((x: any) => x.corporation_id)).toEqual([
      '43',
      '44',
    ])
    expect(expectOk(await q('limit=2')).memberships.map((x: any) => x.corporation_id)).toEqual(['45', '44'])
    expect(expectOk(await q('limit=2&max_id=44')).memberships.map((x: any) => x.corporation_id)).toEqual(['43', '42'])
    expect(expectOk(await q('min_id=44&max_id=44')).memberships).toEqual([])
    for (const bad of ['limit=0', 'limit=1025', 'sort=weight', 'min_id=x']) expectProblem(await q(bad), 400)
  })

  it('Q43 At-Block-Height serves the memberships of the block', async () => {
    const account = 'verana17cgjxe8v46zpugmvnd8a7hx9y9wynlz7gmfm8m'
    for (const h of [16, 17, 100, 400, 961]) {
      const want = byIdDesc(membersOf(h).get(account) ?? [])
      const body = expectOk(await byMember(`account=${account}`, h))
      expect(body.memberships).toEqual(want)
      expect(body.block_height).toBe(String(h))
    }
  })

  it('400 when account is missing, not bech32, of another prefix, or has a bad checksum', async () => {
    const good = makeAccount(3)
    expectOk(await byMember(`account=${good}`))
    expectProblem(await get(fx.api, BY), 400)
    expectProblem(await byMember('account='), 400)
    expectProblem(await byMember('account=notanaccount'), 400)
    expectProblem(await byMember(`account=${valoperOf(good)}`), 400)
    expectProblem(await byMember(`account=${good.slice(0, -1)}${good.endsWith('q') ? 'p' : 'q'}`), 400)
    expect(accountOfValoper(valoperOf(good))).toBe(good)
  })

  it('400 for an unknown parameter, and A11 for the trust parameters of M8b', async () => {
    const good = makeAccount(3)
    expectOk(await byMember(`account=${good}`))
    expectProblem(await byMember(`account=${good}&foo=1`), 400)
    for (const q of ['trust_data=summary', 'trust_sections=services', 'trust_service_types=LinkedDomains']) {
      const res = await byMember(`account=${good}&${q}`)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} is not available in this version`)
    }
    expectProblem(await byMember(`account=${good}`, 962), 400)
  })
})
