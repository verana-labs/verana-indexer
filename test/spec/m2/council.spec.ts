// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-COUNCIL-QRY-1 Get Council (L4408-4494) and IDX-COUNCIL-QRY-2 List Validators (L4495-4534)
import { makeAccount } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { memberJson, policyJsonOf, seatJson } from './_expected'
import { close, type Fx, OBJECTS, open, shape } from './_fixture'
import { type GroupState, valoperOf } from './_model'

jest.setTimeout(120_000)

let fx: Fx
const GET = '/v5/council/get'
const VALS = '/v5/council/validators'

beforeAll(async () => {
  fx = await open('council')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const council = (query = '', h?: number) =>
  get(fx.api, `${GET}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const validators = (query = '', h?: number) =>
  get(fx.api, `${VALS}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const group = (h = 961): GroupState => fx.m.groupAt('1', h) as GroupState
const seat = (h = 961) => ({ ...seatJson(fx.m, fx.m.seatsAt(h)[0], h), id: '1' })
const byCorp = (a: any, b: any) => Number(a.corporation_id) - Number(b.corporation_id)

const answer = (extra: Partial<{ members_without_validator: string[]; validators_without_seat: string[] }> = {}) => ({
  authority: fx.m.councilAccount,
  group_id: '1',
  members: group().members.map((x) => x.address),
  members_without_validator: [(fx.m.corpAt('3', 961) as any).policy_address],
  validators_without_seat: [] as string[],
  ...extra,
})

describe('COUNCIL-QRY-1 Council', () => {
  it('answers { council, block_height } with the fields of Council and none of a later milestone (registry)', async () => {
    const body = expectOk(await council())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'council'])
    expect(body.block_height).toBe('961')
    shape(OBJECTS.council, body.council)
  })

  it('K1-K3 authority is the council account (the policy of group 1), group_id 1, version and total_weight strings, members', async () => {
    const c = expectOk(await council()).council
    expect(c.authority).toBe(fx.m.councilAccount)
    expect(c.authority).toBe(group().policy.address)
    expect(c.group_id).toBe('1')
    expect(c.version).toBe(String(group().version))
    expect(c.total_weight).toBe('3')
    // order of the member addresses is the node's, not specified here
    expect([...c.members].sort()).toEqual(
      group()
        .members.map((x) => x.address)
        .sort()
    )
    expect(c.members).toHaveLength(3)
  })

  it('K2 L4427 member_corporations: per member the corporation, weight, metadata, added_at and the seated validator or null', async () => {
    const c = expectOk(await council()).council
    const got = [...c.member_corporations].sort(byCorp)
    expect(got).toHaveLength(3)
    const want = group()
      .members.map((x) => ({
        corporation_id: fx.m.corporationOfPolicy(x.address),
        policy_address: x.address,
        weight: x.weight,
        metadata: x.metadata,
        added_at: memberJson(x).added_at,
        validator: null as any,
      }))
      .sort(byCorp)
    const s = fx.m.seatsAt(961)[0]
    for (const w of want) {
      if (w.policy_address === s.account) {
        w.validator = { account: s.account, valoper: valoperOf(s.account), corporation_id: w.corporation_id }
      }
    }
    expect(got).toEqual(want)
    expect(got.map((x: any) => x.corporation_id)).toEqual(['1', '2', '3'])
    expect(got.map((x: any) => x.validator !== null)).toEqual([true, false, false])
  })

  it('K2 the policy holds address, version, decision_policy and metadata, the decision policy with its @type', async () => {
    const p = expectOk(await council()).council.policy
    const want = policyJsonOf(group())
    expect(p).toMatchObject({
      address: want.address,
      version: want.version,
      decision_policy: want.decision_policy,
      metadata: want.metadata,
    })
    expect(p.decision_policy).toEqual({
      '@type': '/cosmos.group.v1.PercentageDecisionPolicy',
      percentage: '0.6666',
      windows: { voting_period: '30s', min_execution_period: '10s' },
    })
  })

  it('K5 L4428-4429 the two mismatch lists are proxied from GET /poa/v1/council with the response block as height', async () => {
    fx.node.council = answer({
      members_without_validator: ['verana1aaa', 'verana1bbb'],
      validators_without_seat: ['verana1ccc'],
    })
    fx.node.councilHeights.length = 0
    try {
      const c = expectOk(await council()).council
      expect(c.members_without_validator).toEqual(['verana1aaa', 'verana1bbb'])
      expect(c.validators_without_seat).toEqual(['verana1ccc'])
      expect(fx.node.councilHeights.at(-1)).toBe('961')
      const past = expectOk(await council('', 930)).council
      expect(past.members_without_validator).toEqual(['verana1aaa', 'verana1bbb'])
      expect(fx.node.councilHeights.at(-1)).toBe('930')
      // a block of the earlier chain has no node configured: null (L5491)
      expect(expectOk(await council('', 500)).council.members_without_validator).toBeNull()
      fx.node.council = answer()
      const empty = expectOk(await council()).council
      expect(empty.validators_without_seat).toEqual([])
      expect(empty.members_without_validator).toEqual([(fx.m.corpAt('3', 961) as any).policy_address])
    } finally {
      fx.node.council = null
    }
  })

  it('K5 both lists are null with HTTP 200 when the node fails, and when no node is configured', async () => {
    fx.node.council = answer()
    fx.node.councilMode = 'error'
    try {
      const c = expectOk(await council()).council
      expect(c.members_without_validator).toBeNull()
      expect(c.validators_without_seat).toBeNull()
      expect(c.authority).toBe(fx.m.councilAccount)
      expect(c.member_corporations).toHaveLength(3)
    } finally {
      fx.node.councilMode = 'ok'
      fx.node.council = null
    }
    const { startApi } = await import('./_harness')
    const bare = await startApi(fx.db)
    try {
      const c = expectOk(await get(bare, GET)).council
      expect(c.members_without_validator).toBeNull()
      expect(c.validators_without_seat).toBeNull()
    } finally {
      await bare.close()
    }
  })

  it('K5 the other fields do not depend on the node: they equal the indexed state', async () => {
    const a = expectOk(await council()).council
    fx.node.council = answer({ members_without_validator: [] })
    try {
      const b = expectOk(await council()).council
      const { members_without_validator: _1, validators_without_seat: _2, ...restA } = a
      const { members_without_validator: _3, validators_without_seat: _4, ...restB } = b
      expect(restB).toEqual(restA)
    } finally {
      fx.node.council = null
    }
  })

  it('Q43 At-Block-Height serves the council of the block, from the initial height on', async () => {
    for (const h of [1, 17, 300, 919, 961]) {
      const body = expectOk(await council('', h))
      expect(body.block_height).toBe(String(h))
      expect(body.council.group_id).toBe('1')
      expect(body.council.version).toBe(String(group(h).version))
      expect(body.council.total_weight).toBe(group(h).total_weight)
      expect(body.council.member_corporations).toHaveLength(group(h).members.length)
    }
    expectProblem(await council('', 962), 400)
  })

  it('A11 the trust parameters answer 400 naming the parameter; unknown parameters are 400', async () => {
    expectOk(await council())
    for (const q of ['trust_data=summary', 'trust_sections=services', 'trust_service_types=LinkedDomains']) {
      const res = await council(q)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} is not available in this version`)
    }
    expectProblem(await council('foo=1'), 400)
    expectProblem(await council('limit=1'), 400)
  })
})

describe('COUNCIL-QRY-2 validators', () => {
  it('answers { validators, block_height } with the one seat of the genesis validator, as the model has it', async () => {
    const body = expectOk(await validators())
    expect(Object.keys(body).sort()).toEqual(['block_height', 'validators'])
    expect(body.block_height).toBe('961')
    expect(body.validators).toHaveLength(1)
    const [v] = body.validators
    expect(v.id).toMatch(/^[1-9][0-9]*$/)
    shape(OBJECTS.seat, v)
    shape(OBJECTS.validatorRef, v.validator)
    expect({ ...v, id: '1' }).toEqual(seat())
  })

  it('N1 N5-N8 L4523-4527 the seat of a genesis validator: SEATED, not jailed, bond in uvna, added at genesis time and the initial height', async () => {
    const [v] = expectOk(await validators()).validators
    expect(v.status).toBe('SEATED')
    expect(v.jailed).toBe(false)
    expect(v.council_member).toBe(true)
    expect(v.tokens).toEqual({ denom: 'uvna', amount: '1000000' })
    expect(v.added_at).toBe(fx.m.chains[0].genesisTime)
    expect(v.added_height).toBe('1')
    expect(v.add_proposal_id).toBeNull()
    for (const k of [
      'removed_at',
      'removed_height',
      'removal',
      'remove_proposal_id',
      'unbonded_at',
      'unbonded_height',
    ]) {
      expect(v[k]).toBeNull()
    }
    expect(v.validator.account).toBe(group().members.find((x) => x.address === v.validator.account)?.address)
    expect(v.validator.valoper).toBe(valoperOf(v.validator.account))
    expect(v.validator.corporation_id).toBe('1')
  })

  it('the restart at block 919 does not seat the validator a second time', async () => {
    expect(expectOk(await validators('', 918)).validators).toHaveLength(1)
    expect(expectOk(await validators('', 919)).validators).toHaveLength(1)
    expect(expectOk(await validators('limit=1024')).validators).toHaveLength(1)
    expect(expectOk(await validators('', 919)).validators[0].id).toBe(
      expectOk(await validators('', 918)).validators[0].id
    )
  })

  it('N3 account takes the account or the valoper form', async () => {
    const s = seat()
    expect(expectOk(await validators(`account=${s.validator.account}`)).validators).toHaveLength(1)
    expect(expectOk(await validators(`account=${s.validator.valoper}`)).validators).toHaveLength(1)
    expect(expectOk(await validators(`account=${makeAccount(2)}`)).validators).toEqual([])
    expect(expectOk(await validators(`account=${valoperOf(makeAccount(2))}`)).validators).toEqual([])
  })

  it('corporation_id: the seats of the corporation whose policy is the validator account', async () => {
    expect(expectOk(await validators('corporation_id=1')).validators).toHaveLength(1)
    expect(expectOk(await validators('corporation_id=2')).validators).toEqual([])
    expect(expectOk(await validators('corporation_id=9999')).validators).toEqual([])
  })

  it('status: SEATED keeps the seat, UNBONDING and UNBONDED none; jailed true none, false the seat', async () => {
    expect(expectOk(await validators('status=SEATED')).validators).toHaveLength(1)
    expect(expectOk(await validators('status=UNBONDING')).validators).toEqual([])
    expect(expectOk(await validators('status=UNBONDED')).validators).toEqual([])
    expect(expectOk(await validators('jailed=true')).validators).toEqual([])
    expect(expectOk(await validators('jailed=false')).validators).toHaveLength(1)
    expect(expectOk(await validators('status=SEATED&jailed=false&corporation_id=1')).validators).toHaveLength(1)
    expect(expectOk(await validators('status=SEATED&jailed=true')).validators).toEqual([])
  })

  it('400 for a malformed filter value', async () => {
    expectOk(await validators('status=SEATED'))
    for (const bad of [
      'account=notanaccount',
      'account=',
      `account=${makeAccount(2).toUpperCase()}x`,
      'corporation_id=abc',
      'corporation_id=-1',
      'status=seated',
      'status=BONDED',
      'status=1',
      'jailed=maybe',
      'jailed=1',
    ]) {
      expectProblem(await validators(bad), 400)
    }
  })

  it('pagination on the row id: limit, sort, min_id, max_id', async () => {
    const id = expectOk(await validators()).validators[0].id
    expect(expectOk(await validators('limit=1')).validators).toHaveLength(1)
    for (const bad of ['limit=0', 'limit=1025', 'limit=x', 'sort=status', 'min_id=x', 'max_id=-1']) {
      expectProblem(await validators(bad), 400)
    }
    expect(expectOk(await validators(`min_id=${id}`)).validators).toHaveLength(1)
    expect(expectOk(await validators(`max_id=${id}`)).validators).toEqual([])
    expect(expectOk(await validators(`min_id=${id}&max_id=${id}`)).validators).toEqual([])
    expect(expectOk(await validators('sort=id')).validators).toHaveLength(1)
    expect(expectOk(await validators('sort=%2Bid')).validators).toHaveLength(1)
    expect(expectOk(await validators('sort=-id')).validators).toHaveLength(1)
  })

  it('Q43 At-Block-Height: the seat is there from the initial height; 400 above the last block', async () => {
    for (const h of [1, 17, 500]) {
      const body = expectOk(await validators('', h))
      expect(body.validators).toHaveLength(1)
      expect(body.block_height).toBe(String(h))
    }
    expectProblem(await validators('', 962), 400)
  })

  it('A11 the trust parameters answer 400 naming the parameter; unknown parameters are 400', async () => {
    expectOk(await validators())
    for (const q of ['trust_data=summary', 'trust_sections=services', 'trust_service_types=LinkedDomains']) {
      const res = await validators(q)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} is not available in this version`)
    }
    expectProblem(await validators('foo=1'), 400)
    expectProblem(await validators('include_deleted=true'), 400)
  })
})
