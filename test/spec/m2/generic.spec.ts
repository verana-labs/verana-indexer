// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The M2 items of the generic methods: IDX-INDEXER-QRY-5 changes, QRY-6 events (routing and filters), QRY-7 entity history
import { checkItem, checkOrder, type Filter, makeAccount, queryOf, select } from '../m1b/_expect'
import { allEvents, at, expectOk, expectProblem, get, walkChanges } from '../m1b/_http'
import { close, type Fx, open } from './_fixture'
import { corpItems, groupItems, inM2, lineOf, lineOfExp, proposalItems, vsItems } from './_items'
import type { GroupState } from './_model'
import { loadRecording, located, parseNs, SEG1, SEG2 } from './_recording'

jest.setTimeout(300_000)

const recs = [loadRecording(SEG1), loadRecording(SEG2)]
let fx: Fx
let events: any[] = []

const M2_TYPES = [
  'VERIFIABLE_SERVICE',
  'CORPORATION',
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'GROUP',
  'GROUP_PROPOSAL',
  'VALIDATOR',
]
// The CGF of the network (owner 0) is a later milestone
const isM2 = (i: any): boolean => {
  if (!M2_TYPES.includes(i.entity_type) || !inM2(i)) return false
  if (i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION') return gfOwner('gfv', i.entity_key) !== null
  if (i.entity_type === 'GOVERNANCE_FRAMEWORK_DOCUMENT') return gfOwner('gfd', i.entity_key) !== null
  return true
}

beforeAll(async () => {
  fx = await open('generic')
  events = await allEvents(fx.api)
}, 600_000)

afterAll(async () => {
  await close(fx)
})

// The owner of a CGF version or document: the corporation that created it, or the genesis corporation
let gfOwners: Map<string, string> | null = null
function gfOwner(kind: 'gfv' | 'gfd', id: string): string | null {
  if (!gfOwners) {
    gfOwners = new Map()
    for (const [corp, gf] of fx.m.gfOfCorp) {
      gfOwners.set(`gfv/${gf.gfv}`, corp)
      gfOwners.set(`gfd/${gf.gfd}`, corp)
    }
    for (const b of fx.m.chains.flatMap((c) => c.blocks)) {
      for (const l of located(b)) {
        if (l.ev.type === 'create_corporation') {
          gfOwners.set(`gfv/${l.ev.attrs.gfv_id}`, l.ev.attrs.corporation_id)
          gfOwners.set(`gfd/${l.ev.attrs.gfd_id}`, l.ev.attrs.corporation_id)
        }
      }
    }
  }
  return gfOwners.get(`${kind}/${id}`) ?? null
}

// The corporation an item belongs to, or null for the network scope (council group and proposals, validators)
function subjectCorp(i: any): string | null {
  switch (i.entity_type) {
    case 'CORPORATION':
      return i.entity_key
    case 'GOVERNANCE_FRAMEWORK_VERSION':
      return gfOwner('gfv', i.entity_key)
    case 'GOVERNANCE_FRAMEWORK_DOCUMENT':
      return gfOwner('gfd', i.entity_key)
    case 'GROUP': {
      for (const [corp, gid] of fx.m.groupOfCorp) if (gid === i.entity_key) return corp
      return null
    }
    case 'GROUP_PROPOSAL': {
      const p = fx.m.proposalAt(i.entity_key, 961)
      return p ? fx.m.corporationOfPolicy(p.group_policy_address) : null
    }
    default:
      return null
  }
}

const uniq = (xs: string[]): string[] => [...new Set(xs)].sort()
const numSort = (xs: string[]): string[] => [...new Set(xs)].sort((a, b) => Number(a) - Number(b))

// vs_ids, vids, corporation_ids, network of an item by the membership table (L1395-1412) and the DID lookup at its block
function routeOf(i: any) {
  const h = Number(i.height)
  const t = fx.m.timeNs(h)
  let vsIds: string[] = []
  let owners: string[] = []
  if (i.entity_type === 'VERIFIABLE_SERVICE') {
    vsIds = [i.entity_key]
    owners = [fx.m.ownerOf(i.entity_key)]
  } else {
    const corp = subjectCorp(i)
    if (corp) {
      vsIds = fx.m.vsOfCorp(corp, h).map((s) => s.id)
      const own = fx.m.corpAt(corp, h)?.vs_id
      if (own) vsIds.push(own)
      owners = [corp]
    }
  }
  const set = new Set(vsIds)
  const vids = fx.m
    .rowsAt(h)
    .filter((r) => set.has(r.vs_id))
    .filter((r) => {
      if (r.replaced_at === null || parseNs(r.replaced_at) > t) return true
      return parseNs(r.replaced_at) <= t && t < parseNs(r.transition_until as string)
    })
    .map((r) => r.vid)
  if (i.corporation_id) owners.push(i.corporation_id)
  return { vs_ids: numSort(vsIds), vids: uniq(vids), corporation_ids: numSort(owners), network: vsIds.length === 0 }
}

const GROUP_SIGNER: Record<string, string> = {
  MsgSubmitProposal: 'proposers',
  MsgVote: 'voter',
  MsgExec: 'executor',
  MsgWithdrawProposal: 'address',
  MsgLeaveGroup: 'address',
  MsgUpdateGroupMembers: 'admin',
  MsgUpdateGroupMetadata: 'admin',
  MsgUpdateGroupPolicyDecisionPolicy: 'admin',
  MsgUpdateGroupPolicyMetadata: 'admin',
  MsgUpdateGroupPolicyAdmin: 'admin',
  MsgCreateGroupWithPolicy: 'admin',
}

// The accounts the event concerns (L5190-5200)
function accountsOf(i: any): string[] {
  const out: string[] = []
  const add = (v: any) => {
    for (const a of Array.isArray(v) ? v : v ? [v] : []) out.push(String(a).toLowerCase())
  }
  add(i.signer)
  const field = GROUP_SIGNER[i.msg ?? '']
  if (field && i.message) add(i.message[field])
  if (i.entity_type === 'GROUP') {
    if (i.origin === 'GENESIS') add((fx.m.groupAt(i.entity_key, 1) as GroupState).members.map((x) => x.address))
    else if (i.msg === 'MsgCreateCorporation') add((i.message.members ?? []).map((x: any) => x.address))
    else if (i.msg === 'MsgUpdateGroupMembers') add((i.message.member_updates ?? []).map((x: any) => x.address))
    if (i.event?.type === 'cosmos.group.v1.EventLeaveGroup') add(JSON.parse(i.attributes.address))
  }
  return uniq(out)
}

// The M2 events the checks run on: none until the M2 handlers produce items
const m2Events = () => {
  const m2 = events.filter(isM2)
  expect(m2.length).toBeGreaterThan(900)
  return m2
}

describe('QRY-6 routing fields of the M2 events', () => {
  it('the recordings give events of every M2 entity type', () => {
    const seen = new Set(events.filter(isM2).map((e) => e.entity_type))
    expect([...seen].sort()).toEqual(
      [
        'CORPORATION',
        'GOVERNANCE_FRAMEWORK_DOCUMENT',
        'GOVERNANCE_FRAMEWORK_VERSION',
        'GROUP',
        'GROUP_PROPOSAL',
        'VALIDATOR',
        'VERIFIABLE_SERVICE',
      ].sort()
    )
  })

  it('every M2 event is an IndexerEvent of the recording: type, fields, order', () => {
    const m2 = events.filter(isM2)
    expect(m2.length).toBeGreaterThan(900)
    for (const e of m2) {
      expect(e.type).toBe('indexer-event')
      checkItem(e, recs)
    }
    checkOrder(events, recs)
  })

  it('vs_ids, corporation_ids, network follow the membership table; vids hold the identifiers matching at the event block', () => {
    for (const e of m2Events()) {
      const want = routeOf(e)
      expect({ id: e.id, vs_ids: numSort(e.vs_ids) }).toEqual({ id: e.id, vs_ids: want.vs_ids })
      expect({ id: e.id, corporation_ids: numSort(e.corporation_ids) }).toEqual({
        id: e.id,
        corporation_ids: want.corporation_ids,
      })
      expect({ id: e.id, vids: uniq(e.vids) }).toEqual({ id: e.id, vids: want.vids })
      expect({ id: e.id, network: e.network }).toEqual({ id: e.id, network: want.network })
    }
  })

  it('accounts: the signer, the signer field of an x/group message, the members a GROUP item adds, voters and proposers; lower case, sorted, once', () => {
    for (const e of m2Events()) {
      expect({ id: e.id, accounts: e.accounts }).toEqual({ id: e.id, accounts: accountsOf(e) })
    }
  })

  it('exchange_id is null for every M2 event', () => {
    for (const e of m2Events()) expect(e.exchange_id).toBeNull()
  })

  it('L1412 the council group, the council proposals and the validator seat are network scope', () => {
    const net = events.filter((e) => isM2(e) && e.network)
    expect(net.length).toBeGreaterThan(10)
    for (const e of net) {
      expect(e.vs_ids).toEqual([])
      expect(['GROUP', 'GROUP_PROPOSAL', 'VALIDATOR']).toContain(e.entity_type)
    }
    expect(net.some((e) => e.entity_type === 'VALIDATOR' && e.origin === 'GENESIS')).toBe(true)
    expect(net.some((e) => e.entity_type === 'GROUP' && e.entity_key === '1')).toBe(true)
    expect(net.some((e) => e.entity_type === 'GROUP_PROPOSAL' && e.entity_key === '3')).toBe(true)
    // the group events of a corporation are linked to every entry of it
    const g = events.find((e) => e.entity_type === 'GROUP' && e.entity_key === '5' && e.height === '17')
    expect(g).toBeDefined()
    expect(g.network).toBe(false)
    expect(g.vs_ids).toEqual(['4'])
    expect(g.corporation_ids).toContain('4')
  })

  it('the rotation of block 114 is linked to the old and the new identifier of entry 16 (L5230-5260)', () => {
    const e = events.find((x) => x.height === '114' && x.event?.type === 'rotate_verifiable_identifier')
    expect(e).toBeDefined()
    expect(e.vs_ids).toEqual(['16'])
    expect(uniq(e.vids)).toEqual(
      uniq(['did:example:18f1843ed0411eb19be4f76336ee7208', 'did:example:18f184403b21e70a8e077c6c3807a073'])
    )
    expect(e.corporation_ids).toEqual(['12'])
    expect(e.origin).toBe('PROPOSAL')
  })

  it('a corporation event after a registration is linked to the new entry too (corporation 9 at 68 and 71, entries 9 and 12)', () => {
    for (const h of ['68', '71']) {
      const e = events.find((x) => x.height === h && x.event?.type === 'update_corporation')
      expect(e).toBeDefined()
      expect(e.vs_ids).toEqual(expect.arrayContaining(['9', '12']))
      expect(e.corporation_ids).toContain('9')
    }
  })
})

describe('QRY-6 filters with the M2 events', () => {
  const run = async (f: Filter, extra = '') => {
    const q = [queryOf(f), extra].filter(Boolean).join('&')
    return allEvents(fx.api, q)
  }
  const ids = (xs: any[]) => xs.map((e) => e.id)
  const check = async (f: Filter) => {
    const got = await run(f)
    expect(ids(got)).toEqual(ids(select(events, f)))
    return got
  }

  it('vs_ids: the events linked to the entries, own and corporation events of the entry', async () => {
    const got = await check({ vs_ids: ['16'] })
    expect(got.length).toBeGreaterThan(4)
    expect(got.some((e) => e.event?.type === 'rotate_verifiable_identifier')).toBe(true)
    await check({ vs_ids: ['1', '2', '3'] })
    await check({ vs_ids: ['4', '9999'] })
    expect(await run({ vs_ids: ['9999'] })).toEqual([])
  })

  it('vs_ids of an entry of a corporation: its corporation and group events come too (every entry of the corporation)', async () => {
    const got = await run({ vs_ids: ['4'] })
    const types = new Set(got.map((e) => e.entity_type))
    expect(types).toContain('CORPORATION')
    expect(types).toContain('GROUP')
    expect(types).toContain('VERIFIABLE_SERVICE')
    expect(got.some((e) => e.entity_type === 'GROUP_PROPOSAL')).toBe(true)
  })

  it('vids: events linked to an entry that the identifier matches at the event block, CURRENT and FORMER', async () => {
    const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
    const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'
    const old = await check({ vids: [OLD] })
    expect(old.some((e) => e.height === '114' && e.event?.type === 'rotate_verifiable_identifier')).toBe(true)
    const nw = await check({ vids: [NEW] })
    // before block 114 the old identifier is the current one: its events are those linked to entry 16 until then
    const before = old.filter((e) => Number(e.height) < 114)
    expect(before.length).toBeGreaterThan(0)
    for (const e of before) expect(e.vs_ids).toContain('16')
    // the new identifier matches nothing before the rotation
    expect(nw.filter((e) => Number(e.height) < 114)).toEqual([])
    await check({ vids: [OLD, NEW, 'did:example:nobody'] })
    expect(await run({ vids: ['did:example:nobody'] })).toEqual([])
  })

  it('the FORMER window of the identifier ends: no event after transition_until is linked by the old identifier alone', async () => {
    const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
    const until = parseNs('2026-12-15T19:33:19Z')
    const old = await run({ vids: [OLD] })
    expect(old.length).toBeGreaterThan(0)
    for (const e of old) {
      if (parseNs(e.time) >= until) expect(e.vids).toContain(OLD)
    }
    const late = old.filter((e) => parseNs(e.time) >= until)
    expect(late).toEqual([])
  })

  it('corporation_id: the events linked to an entry of the corporation and its acting events', async () => {
    for (const c of ['1', '9', '12', '13', '56']) {
      const got = await check({ corporation_id: c })
      expect(got.length).toBeGreaterThan(0)
      for (const e of got) expect(e.corporation_ids).toContain(c)
    }
    expect(await run({ corporation_id: '9999' })).toEqual([])
  })

  it('corporation_ids: the union of the corporations, an empty list selects nothing (rule 4)', async () => {
    expect((await check({ corporation_ids: ['9', '12'] })).length).toBeGreaterThan(0)
    await check({ corporation_ids: ['1', '2', '3', '4', '5'] })
    expect(await run({}, 'corporation_ids=')).toEqual([])
    // the corporation branch is the union of corporation_id and the list: an empty list adds nothing to corporation_id
    expect(ids(await run({ corporation_id: '9' }, 'corporation_ids='))).toEqual(ids(await run({ corporation_id: '9' })))
    // a branch of only empty lists selects nothing, and so does its intersection with the entry branch
    expect(await run({ vs_ids: ['12'] }, 'corporation_ids=')).toEqual([])
    const both = await check({ corporation_id: '9', corporation_ids: ['12'] })
    expect(ids(both)).toEqual(ids(select(events, { corporation_id: '9', corporation_ids: ['12'] })))
  })

  it('entry and corporation branches intersect: vs_ids and corporation_id together', async () => {
    const got = await check({ vs_ids: ['12'], corporation_id: '9' })
    expect(got.length).toBeGreaterThan(0)
    expect(await run({ vs_ids: ['12'], corporation_id: '1' })).toEqual([])
    await check({ vids: ['did:example:18f1843ed0411eb19be4f76336ee7208'], corporation_ids: ['12'] })
  })

  it('accounts: the events that concern the account (a signer, a member added to a group, a voter, a proposer)', async () => {
    const policy4 = (fx.m.corpAt('4', 961) as any).policy_address
    const members4 = (fx.m.groupAt('5', 961) as GroupState).members.map((x) => x.address)
    for (const a of members4) {
      const got = await check({ accounts: [a] })
      expect(got.length).toBeGreaterThan(0)
      for (const e of got) expect(e.accounts).toContain(a)
    }
    // a policy address signs none of the M2 messages; it concerns the delegate authorizations it grants
    expect((await check({ accounts: [policy4] })).filter((e) => e.entity_type !== 'DELEGATE_AUTHORIZATION')).toEqual([])
    // a member of a group is concerned by the GROUP items that add it, though it signs nothing there
    const proposer = (fx.m.proposalAt('1', 961) as any).proposers[0]
    const got = await run({ accounts: [proposer] })
    expect(got.some((e) => e.entity_type === 'GROUP_PROPOSAL')).toBe(true)
    await check({ accounts: [members4[0], members4[1]] })
  })

  it('accounts: a GENESIS GROUP item concerns the members of the seeded group; an account with no event matches nothing', async () => {
    const member = (fx.m.groupAt('2', 1) as GroupState).members[0].address
    const got = await run({ accounts: [member] })
    expect(got.some((e) => e.origin === 'GENESIS' && e.entity_type === 'GROUP' && e.entity_key === '2')).toBe(true)
    expect(await run({ accounts: [makeAccount(21)] }, '')).toEqual([])
  })

  it('network=true adds the council group, council proposals and validator events to the filtered set', async () => {
    const net = await check({ network: true })
    expect(net.every((e) => e.network)).toBe(true)
    expect(net.some((e) => e.entity_type === 'VALIDATOR')).toBe(true)
    const withEntry = await check({ vs_ids: ['16'], network: true })
    expect(withEntry.length).toBeGreaterThan(net.length)
    await check({ corporation_id: '9', network: true })
  })

  it('a filter combined with after_block_height and after_id keeps the events after the point only', async () => {
    const all16 = await run({ vs_ids: ['16'] })
    expect(all16.length).toBeGreaterThan(3)
    const mid = all16[2]
    expect(ids(await run({ vs_ids: ['16'] }, `after_id=${mid.id}`))).toEqual(ids(all16.slice(3)))
    const h = Number(mid.height)
    expect(ids(await run({ vs_ids: ['16'] }, `after_block_height=${h}`))).toEqual(
      ids(all16.filter((e) => Number(e.height) > h))
    )
  })

  it('400 for corporation_ids and accounts above 64 entries, a malformed list', async () => {
    const n = Array.from({ length: 65 }, (_, i) => String(i + 1))
    expectProblem(await get(fx.api, `/v5/indexer/events?corporation_ids=${n.join(',')}`), 400)
    expectProblem(await get(fx.api, '/v5/indexer/events?vs_ids=abc'), 400)
    expectProblem(await get(fx.api, '/v5/indexer/events?corporation_id=abc'), 400)
    expectProblem(await get(fx.api, '/v5/indexer/events?accounts=notanaccount'), 400)
  })
})

describe('QRY-5 changes with the M2 items', () => {
  const exp = (): string[] => {
    const lines = new Set<string>()
    for (const id of fx.m.vsIds(961)) for (const e of vsItems(id)) lines.add(lineOfExp(e))
    for (const id of fx.m.corpIds(961)) for (const e of corpItems(fx.m, id)) lines.add(lineOfExp(e))
    for (const gid of ['1']) for (const e of groupItems(fx.m, gid)) lines.add(lineOfExp(e))
    for (const id of fx.m.proposalIds(961)) for (const e of proposalItems(fx.m, id)) lines.add(lineOfExp(e))
    const seat = fx.m.seatsAt(961)[0]
    lines.add(['1', '-', '-', '-', '-', 'VALIDATOR', seat.account].join('|'))
    return [...lines].sort()
  }

  it('the blocks of List Changes hold exactly the M2 items of the recordings, each once, in processing order', async () => {
    const pages = await walkChanges(fx.api, 1, 961)
    const items = pages.flatMap((p) => p.body.activity)
    const m2 = items.filter(isM2)
    for (const i of m2) checkItem(i, recs)
    checkOrder(items, recs)
    expect(m2.map(lineOf).sort()).toEqual(exp())
    // the entity types and keys of the M2 items
    expect(new Set(m2.map((i) => i.entity_type)).size).toBe(7)
  })

  it('block 17: the four group items come before the corporation, entry and CGF items of create_corporation', async () => {
    const body = expectOk(await get(fx.api, '/v5/indexer/changes', at(17)))
    const m2 = body.activity.filter(isM2)
    expect(m2.map((i: any) => i.entity_type).slice(0, 4)).toEqual(['GROUP', 'GROUP', 'GROUP', 'GROUP'])
    expect(
      m2
        .map((i: any) => i.entity_type)
        .slice(4)
        .sort()
    ).toEqual(['CORPORATION', 'GOVERNANCE_FRAMEWORK_DOCUMENT', 'GOVERNANCE_FRAMEWORK_VERSION', 'VERIFIABLE_SERVICE'])
    expect(body.block_height).toBe('17')
    expect(m2.map((i: any) => i.event.type).slice(0, 4)).toEqual([
      'cosmos.group.v1.EventCreateGroup',
      'cosmos.group.v1.EventCreateGroupPolicy',
      'cosmos.group.v1.EventUpdateGroup',
      'cosmos.group.v1.EventUpdateGroupPolicy',
    ])
  })

  it('block 1 holds the GENESIS items first: corporations, entries, groups, the validator seat', async () => {
    const body = expectOk(await get(fx.api, '/v5/indexer/changes', at(1)))
    const m2 = body.activity.filter(isM2)
    expect(m2.every((i: any) => i.origin === 'GENESIS')).toBe(true)
    const types = m2.map((i: any) => i.entity_type)
    for (const [t, n] of [
      ['CORPORATION', 3],
      ['VERIFIABLE_SERVICE', 3],
      ['GOVERNANCE_FRAMEWORK_VERSION', 3],
      ['GOVERNANCE_FRAMEWORK_DOCUMENT', 3],
      ['GROUP', 4],
      ['VALIDATOR', 1],
    ] as const) {
      expect(types.filter((x: string) => x === t)).toHaveLength(n)
    }
  })

  it('blocks 19 and 20 hold the proposal items of the first proposals', async () => {
    const b19 = expectOk(await get(fx.api, '/v5/indexer/changes', at(19))).activity.filter(isM2)
    expect(
      b19.some((i: any) => i.entity_type === 'GROUP_PROPOSAL' && i.event.type === 'cosmos.group.v1.EventSubmitProposal')
    ).toBe(true)
    expect(b19.some((i: any) => i.event.type === 'cosmos.group.v1.EventVote')).toBe(true)
    const b20 = expectOk(await get(fx.api, '/v5/indexer/changes', at(20))).activity.filter(isM2)
    expect(b20.some((i: any) => i.event.type === 'cosmos.group.v1.EventExec')).toBe(true)
  })

  it('the proposals and the group of the plain policy (block 199) give no item', async () => {
    expect(expectOk(await get(fx.api, '/v5/indexer/changes', at(17))).activity.filter(isM2).length).toBeGreaterThan(0)
    const body = expectOk(await get(fx.api, '/v5/indexer/changes', at(199)))
    expect(body.activity.filter((i: any) => i.entity_type === 'GROUP' || i.entity_type === 'GROUP_PROPOSAL')).toEqual(
      []
    )
  })
})

describe('QRY-7 entity history of GROUP, GROUP_PROPOSAL and VALIDATOR', () => {
  const H = '/v5/indexer/history'
  const q = (type: string, key: string, extra = '', h?: number) =>
    get(fx.api, `${H}?entity_type=${type}&entity_key=${key}${extra ? `&${extra}` : ''}`, h === undefined ? {} : at(h))
  const whole = async (type: string, key: string, h?: number) => expectOk(await q(type, key, 'sort=id&limit=1024', h))

  it('GROUP: the envelope, newest first, and the items of the group events of the recording', async () => {
    const body = expectOk(await q('GROUP', '5'))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('GROUP')
    expect(body.entity_key).toBe('5')
    const asc = await whole('GROUP', '5')
    expect(asc.activity.map(lineOf)).toEqual(groupItems(fx.m, '5').map(lineOfExp))
    expect(asc.activity).toHaveLength(4)
    for (const i of asc.activity) checkItem(i, recs)
  })

  it('GROUP of the council group and of a seeded corporation group carry one GENESIS item', async () => {
    for (const gid of ['1', '2', '3', '4']) {
      const body = await whole('GROUP', gid)
      expect(body.activity.map(lineOf)).toEqual(groupItems(fx.m, gid).map(lineOfExp))
      expect(body.activity[0].origin).toBe('GENESIS')
      expect(body.activity[0].changes).toMatchObject({ group_id: gid })
    }
  })

  it('every corporation group has the items the recording gives it', async () => {
    for (const id of fx.m.corpIds(961)) {
      const gid = fx.m.groupOfCorp.get(id) as string
      const body = await whole('GROUP', gid)
      expect(body.activity.map(lineOf)).toEqual(groupItems(fx.m, gid).map(lineOfExp))
    }
  })

  it('GROUP_PROPOSAL: submit, votes, exec and prune items of a proposal, in order', async () => {
    for (const id of ['1', '2', '3', '4', '50', '100', '151']) {
      const body = await whole('GROUP_PROPOSAL', id)
      expect(body.entity_type).toBe('GROUP_PROPOSAL')
      expect(body.entity_key).toBe(id)
      expect(body.activity.map(lineOf)).toEqual(proposalItems(fx.m, id).map(lineOfExp))
      for (const i of body.activity) checkItem(i, recs)
      const first = body.activity[0]
      expect(first.event.type).toBe('cosmos.group.v1.EventSubmitProposal')
      expect(first.previous).toEqual({})
    }
  })

  it('GROUP_PROPOSAL of the council proposal 3 has network scope events; its items name the proposal in the attributes', async () => {
    const body = await whole('GROUP_PROPOSAL', '3')
    for (const i of body.activity) expect(JSON.parse(i.attributes.proposal_id)).toBe('3')
    const submit = body.activity[0]
    expect(submit.msg).toBe('MsgSubmitProposal')
    expect(submit.msg_type_url).toBe('/cosmos.group.v1.MsgSubmitProposal')
    expect(submit.msg_type).toBeNull()
    expect(submit.event).toEqual({ module: 'group', type: 'cosmos.group.v1.EventSubmitProposal' })
  })

  it('VALIDATOR: the genesis seat gives one GENESIS item, keyed by the account in lower case', async () => {
    const seat = fx.m.seatsAt(961)[0]
    const body = await whole('VALIDATOR', seat.account)
    expect(body.entity_type).toBe('VALIDATOR')
    expect(body.entity_key).toBe(seat.account)
    // the later items of the account are its payouts
    const genesis = body.activity.filter((i: { origin: string }) => i.origin === 'GENESIS')
    expect(genesis).toHaveLength(1)
    expect(
      body.activity.every(
        (i: { origin: string; event: { type: string } | null }) =>
          i.origin === 'GENESIS' || i.event?.type === 'pay_validator'
      )
    ).toBe(true)
    const [g] = genesis
    expect(g.origin).toBe('GENESIS')
    expect(g.height).toBe('1')
    expect(g.changes).toMatchObject({ status: 'SEATED', jailed: false })
    expect(g.previous).toEqual({})
    expect(g.event).toBeNull()
  })

  it('At-Block-Height cuts the timeline; 404 before the first item', async () => {
    expectProblem(await q('GROUP', '5', '', 16), 404)
    expect((await whole('GROUP', '5', 17)).activity).toHaveLength(4)
    expectProblem(await q('GROUP_PROPOSAL', '1', '', 18), 404)
    expect((await whole('GROUP_PROPOSAL', '1', 19)).activity.length).toBeGreaterThan(0)
    expect((await whole('VALIDATOR', fx.m.seatsAt(961)[0].account, 1)).activity).toHaveLength(1)
  })

  it('404 for a group, a proposal or an account that has no item; the plain group and its proposals are not surfaced', async () => {
    expectOk(await q('GROUP', '5'))
    expectProblem(await q('GROUP', '9999'), 404)
    expectProblem(await q('GROUP', '20'), 404)
    for (const id of ['26', '27', '28', '29']) expectProblem(await q('GROUP_PROPOSAL', id), 404)
    expectProblem(await q('GROUP_PROPOSAL', '9999'), 404)
    expectProblem(await q('VALIDATOR', makeAccount(21)), 404)
  })

  it('400 for a key that has not the format of its type, and for the types with a history method of their own', async () => {
    expectOk(await q('GROUP', '5'))
    for (const [t, k] of [
      ['GROUP', 'abc'],
      ['GROUP', '0'],
      ['GROUP_PROPOSAL', 'abc'],
      ['GROUP_PROPOSAL', '-1'],
      ['VALIDATOR', 'notanaccount'],
      ['VALIDATOR', '5'],
    ]) {
      expectProblem(await q(t, k), 400)
    }
    expectProblem(await q('VERIFIABLE_SERVICE', '16'), 400)
    expectProblem(await q('CORPORATION', '9'), 400)
  })

  it('pagination: limit, max_id, min_id, sort', async () => {
    const full = await whole('GROUP_PROPOSAL', '3')
    const ids: string[] = full.activity.map((i: any) => i.id)
    expect(ids.length).toBeGreaterThan(5)
    expect(expectOk(await q('GROUP_PROPOSAL', '3', 'limit=2')).activity.map((i: any) => i.id)).toEqual(
      [...ids].reverse().slice(0, 2)
    )
    expect(
      expectOk(await q('GROUP_PROPOSAL', '3', `min_id=${ids[1]}&max_id=${ids[3]}&sort=id`)).activity.map(
        (i: any) => i.id
      )
    ).toEqual(ids.slice(1, 3))
    for (const bad of ['limit=0', 'limit=1025', 'sort=height']) expectProblem(await q('GROUP_PROPOSAL', '3', bad), 400)
  })
})
