// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CO-QRY-1 Get Corporation (spec L1794-1883): C1-C16, Q15-Q17 of the digest, ruling A11
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { openProposals } from './_expected'
import { close, expectCorp, type Fx, heightsOf, OBJECTS, open, shape } from './_fixture'
import type { CorpState } from './_model'

jest.setTimeout(120_000)

let fx: Fx
const CO = '/v5/corporation/get'

beforeAll(async () => {
  fx = await open('coget')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const byId = (id: string | number, query = '', h?: number) =>
  get(fx.api, `${CO}/${id}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))

describe('Q15 L1822 get by id', () => {
  it('answers { corporation, block_height } with the response block as a decimal string', async () => {
    const body = expectOk(await byId(4))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'corporation'])
    expect(body.block_height).toBe('961')
    expect(body.corporation.id).toBe('4')
  })

  it('C1-C10 every corporation of the last block has the stored and derived fields the model gives', async () => {
    const ids = fx.m.corpIds(961)
    expect(ids).toHaveLength(56)
    for (const id of ids) expectCorp(fx.m, expectOk(await byId(id)).corporation, id, 961)
  })

  it('L1755-1782 the object holds the fields up to M5b (registry); the M4 fields are optional here', async () => {
    for (const id of ['1', '3', '4', '9', '13', '56'])
      shape(OBJECTS.corp, expectOk(await byId(id)).corporation, 'M5b', [
        'sponsor_corporation_id',
        'sponsorship_active',
        'delegate_count',
      ])
    const c = expectOk(await byId(4)).corporation
    expect(c.trust_deposit).toBeNull()
    for (const later of ['resolved_names', 'trust_data']) {
      expect(Object.hasOwn(c, later)).toBe(false)
    }
  })

  it('E7 the id fields are decimal strings and the counters are numbers', async () => {
    const c = expectOk(await byId(13)).corporation
    for (const k of ['id', 'vs_id', 'group_id']) expect(c[k]).toMatch(/^[1-9][0-9]*$/)
    expect(typeof c.verifiable_service_count).toBe('number')
    expect(c.verifiable_service_count).toBe(66)
    expect(typeof c.open_proposals).toBe('number')
    expect(typeof c.council_member).toBe('boolean')
    expect(typeof c.group.member_count).toBe('number')
    expect(typeof c.group.total_weight).toBe('string')
  })

  it('C6 group_id comes from the EventCreateGroup of the create batch, or from the genesis group of a seeded corporation', async () => {
    const want = (id: string) => fx.m.groupOfCorp.get(id)
    expect(expectOk(await byId(1)).corporation.group_id).toBe('2')
    expect(expectOk(await byId(3)).corporation.group_id).toBe('4')
    expect(expectOk(await byId(4)).corporation.group_id).toBe('5')
    for (const id of ['2', '9', '30', '56']) expect(expectOk(await byId(id)).corporation.group_id).toBe(want(id))
  })

  it('C7 council_member: the corporations of the council group only', async () => {
    const flags = await Promise.all(
      ['1', '2', '3', '4', '9'].map(async (id) => expectOk(await byId(id)).corporation.council_member)
    )
    expect(flags).toEqual([true, true, true, false, false])
  })

  it('C9 group is the summary of the group: member_count, total_weight and the decision policy with its @type', async () => {
    const c = expectOk(await byId(4)).corporation
    expect(Object.keys(c.group).sort()).toEqual(['decision_policy', 'member_count', 'total_weight'])
    expect(c.group.member_count).toBe(3)
    expect(c.group.total_weight).toBe('3')
    expect(c.group.decision_policy['@type']).toMatch(/^\/cosmos\.group\.v1\.(Threshold|Percentage)DecisionPolicy$/)
    const g = fx.m.groupAt('5', 961)
    expect(c.group.decision_policy).toEqual(g?.policy.decision_policy)
  })
})

describe('Q43 At-Block-Height shows the corporation as it was', () => {
  it('404 before the create_corporation block, 200 from it (corporation 4 at block 17)', async () => {
    expectProblem(await byId(4, '', 16), 404)
    const c = expectOk(await byId(4, '', 17)).corporation
    expect(c.created).toBe('2026-12-15T19:30:40Z')
    expect(c.modified).toBe(fx.m.timeOf(17))
    expectCorp(fx.m, c, '4', 17)
  })

  it('C3 update_corporation changes vs_id and vid at blocks 68 and 71, and opens no transition window', async () => {
    const seen: string[] = []
    for (const h of [67, 68, 70, 71]) {
      const c = expectOk(await byId(9, '', h)).corporation
      seen.push(c.vs_id)
      expect(c.vid).toBe((fx.m.vsAt(c.vs_id, h) as any).vid)
      expectCorp(fx.m, c, '9', h)
    }
    expect(seen).toEqual(['9', '12', '12', '9'])
    for (const id of ['9', '12']) {
      for (const h of [68, 71]) {
        expect(
          expectOk(await get(fx.api, `/v5/verifiable-service/get/${id}`, at(h))).verifiable_service.former_vids
        ).toEqual([])
      }
    }
  })

  it('C5 modified is the block time of the creation at 67 and of the updates at 68 and 71', async () => {
    // created has whole seconds (co); modified is the block time of the creation item, with its sub-second part
    const born = expectOk(await byId(9, '', 67)).corporation
    const made = (fx.m.modifiedOf('corp', '9', 67) as { time: string }).time
    expect(born.modified).toBe(made)
    expect(born.created).toBe(made.replace(/\.\d+Z$/, 'Z'))
    expect(expectOk(await byId(9, '', 68)).corporation.modified).toBe(fx.m.timeOf(68))
    expect(expectOk(await byId(9, '', 70)).corporation.modified).toBe(fx.m.timeOf(68))
    expect(expectOk(await byId(9, '', 71)).corporation.modified).toBe(fx.m.timeOf(71))
  })

  it('C8 verifiable_service_count follows the registrations of the corporation', async () => {
    const heights = heightsOf('vs', 'register_verifiable_service')
    expect(heights.length).toBeGreaterThan(20)
    for (const h of [17, 67, 75, 89, 105, 127, 400, 961]) {
      const c = expectOk(await byId(4, '', h)).corporation
      expect(c.verifiable_service_count).toBe(fx.m.vsOfCorp('4', h).length)
    }
    expect(expectOk(await byId(13, '', 961)).corporation.verifiable_service_count).toBe(66)
    expect(expectOk(await byId(13, '', 300)).corporation.verifiable_service_count).toBe(fx.m.vsOfCorp('13', 300).length)
  })

  it('C10 open_proposals counts the submitted proposals of the policy that can still receive votes', async () => {
    let positive = 0
    for (const h of [19, 48, 56, 64, 70, 72, 100, 107, 111, 113, 120, 138, 400, 961]) {
      const ids = fx.m.corpIds(h)
      for (const id of ids.slice(0, 20)) {
        const c = expectOk(await byId(id, '', h)).corporation
        const policy = (fx.m.corpAt(id, h) as CorpState).policy_address
        expect(c.open_proposals).toBe(openProposals(fx.m, policy, h))
        if (c.open_proposals > 0) positive++
      }
    }
    expect(positive).toBeGreaterThan(0)
  })

  it('the model agrees with the corporation at heights over the whole recording', async () => {
    for (const h of [17, 18, 40, 68, 71, 150, 300, 600, 873, 918, 919, 961]) {
      for (const id of fx.m.corpIds(h).filter((_, i) => i % 6 === 0)) {
        expectCorp(fx.m, expectOk(await byId(id, '', h)).corporation, id, h)
      }
    }
  })
})

describe('Q15 and Q41 errors', () => {
  it('404 when no corporation has that id at the response block', async () => {
    expectOk(await byId(56))
    expectProblem(await byId(57), 404)
    expectProblem(await byId(99999), 404)
  })

  it.each(['0', 'abc', '-1', '1.5', '18446744073709551616'])('400 for the id %s', async (id) => {
    expectOk(await byId(1))
    expectProblem(await get(fx.api, `${CO}/${id}`), 400)
  })

  it('400 for an unknown query parameter', async () => {
    expectOk(await byId(1))
    expectProblem(await byId(1, 'foo=1'), 400)
    expectProblem(await byId(1, 'include_deleted=true'), 400)
  })

  it('A11 the trust parameters answer 400 naming the parameter', async () => {
    expectOk(await byId(1))
    for (const q of ['trust_data=summary', 'trust_sections=services', 'trust_service_types=LinkedDomains']) {
      const res = await byId(1, q)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} is not available in this version`)
    }
  })

  it('400 for an At-Block-Height above the last processed block', async () => {
    expectOk(await byId(1, '', 961))
    expectProblem(await byId(1, '', 962), 400)
  })
})

describe('N5 L1945 spendable_balance is proxied from the bank module at the response block', () => {
  const policy = (id: number) => (fx.m.corpAt(String(id), 961) as CorpState).policy_address
  const coins = [
    { denom: 'ubar', amount: '5' },
    { denom: 'uvna', amount: '1000000' },
    { denom: 'uzed', amount: '7' },
  ]

  it('serves every denom of the policy address, every page, and sends the response block', async () => {
    fx.node.spendable.set(policy(4), coins)
    fx.node.spendablePage = 2
    fx.node.spendableRequests.length = 0
    try {
      expect(expectOk(await byId(4)).corporation.spendable_balance).toEqual(coins)
      expect(fx.node.spendableRequests.map((r) => [r.address, r.key === null, r.height])).toEqual([
        [policy(4), true, '961'],
        [policy(4), false, '961'],
      ])
      fx.node.spendableRequests.length = 0
      expect(expectOk(await byId(4, '', 930)).corporation.spendable_balance).toEqual(coins)
      expect(fx.node.spendableRequests[0].height).toBe('930')
    } finally {
      fx.node.spendablePage = 1000
    }
  })

  it('is [] when the account holds nothing', async () => {
    expect(expectOk(await byId(3)).corporation.spendable_balance).toEqual([])
  })

  it('is null with HTTP 200 when the node fails, and at a block of an earlier chain', async () => {
    fx.node.spendableMode = 'error'
    try {
      expect(expectOk(await byId(4)).corporation.spendable_balance).toBeNull()
    } finally {
      fx.node.spendableMode = 'ok'
    }
    expect(expectOk(await byId(4, '', 500)).corporation.spendable_balance).toBeNull()
  })

  it('is null when no node is configured', async () => {
    const { startApi } = await import('./_harness')
    const bare = await startApi(fx.db)
    try {
      expect(expectOk(await get(bare, `${CO}/4`)).corporation.spendable_balance).toBeNull()
    } finally {
      await bare.close()
    }
  })
})
