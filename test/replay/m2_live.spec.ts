// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of live responses and recordings
// Live acceptance of the M2 methods against running services and a node
//   IDX5_LIVE_API=http://localhost:3001 IDX5_LIVE_NODE=http://idx5-chain-<name>:1317 \
//   IDX5_LIVE_M2_RECORDINGS=<seg1.jsonl.gz>[,<seg2.jsonl.gz>] jest --selectProjects replay test/replay/m2_live.spec.ts
// The recordings are those of the live chain (kit `chain.sh record`); the expected values come from the independent
// model of test/spec/m2 built over them, the node answers are the second oracle where the node serves the field.
import { describe, expect, test } from '@jest/globals'
import { withoutM5a1 } from '../helper/m5a1_fields'
import { checkItem, checkOrder, type Filter, queryOf, select } from '../spec/m1b/_expect'
import {
  corpJson,
  current,
  former,
  groupJson,
  identifierRows,
  lookup,
  proposalJson,
  seatJson,
  voteJson,
  vsJson,
} from '../spec/m2/_expected'
import { withoutEcosystems, withoutGf, withoutSponsorship } from '../spec/m2/_fixture'
import { corpItems, groupItems, inM2, lineOf, lineOfExp, proposalItems, useSource, vsItems } from '../spec/m2/_items'
import { Model, type ProposalState } from '../spec/m2/_model'
import { loadChain, loadRecording, parseNs } from '../spec/m2/_recording'

const API = process.env.IDX5_LIVE_API
const NODE = process.env.IDX5_LIVE_NODE ?? ''
const PATHS = (process.env.IDX5_LIVE_M2_RECORDINGS ?? '').split(',').filter(Boolean)
const live = API && PATHS.length > 0 ? describe : describe.skip

interface Reply {
  status: number
  headers: Headers
  text: string
  json: any
}

async function call(base: string, path: string, headers: Record<string, string> = {}): Promise<Reply> {
  const res = await fetch(`${base}${path}`, { headers })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text, json }
}
const api = (path: string, h?: number): Promise<Reply> =>
  call(API as string, path, h === undefined ? {} : { 'At-Block-Height': String(h) })
const node = (path: string, h?: number): Promise<Reply> =>
  call(NODE, path, h === undefined ? {} : { 'x-cosmos-block-height': String(h) })

const ok = (r: Reply): any => {
  expect({ status: r.status, text: r.status === 200 ? '' : r.text.slice(0, 300) }).toEqual({ status: 200, text: '' })
  return r.json
}
const out = (text: string) => process.stdout.write(`${text}\n`)
const enc = encodeURIComponent
const asc = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

// events up to the last block of the recordings: the chain goes on while the checks run
async function allEvents(query = ''): Promise<any[]> {
  const events: any[] = []
  let after = ''
  for (;;) {
    const body = ok(await api(`/v5/indexer/events?limit=1024${query ? `&${query}` : ''}${after}`))
    events.push(...body.events)
    if (body.events.length < 1024) return events.filter((e) => last === 0 || Number(e.height) <= last)
    after = `&after_id=${body.next_after_id}`
  }
}

async function walkChanges(from: number, until: number): Promise<any[]> {
  const items: any[] = []
  let h: number | null = from
  while (h !== null && h <= until) {
    const body = ok(await api('/v5/indexer/changes?limit=1024', h))
    items.push(...body.activity)
    h = body.next_change_at === null ? null : Number(body.next_change_at)
  }
  return items
}

async function wholeHistory(path: string, query = ''): Promise<any> {
  return ok(await api(`${path}?${['sort=id', 'limit=1024', query].filter(Boolean).join('&')}`))
}

const chains = PATHS.map((p) => loadChain(p))
const recs = PATHS.map((p) => loadRecording(p))
let m: Model
let events: any[] = []
let last = 0

// the heights where any M2 entity of the model has a new version, with the entity that changed
function changes(): Map<number, { corps: Set<string>; vs: Set<string>; groups: Set<string>; proposals: Set<string> }> {
  const by = new Map<number, { corps: Set<string>; vs: Set<string>; groups: Set<string>; proposals: Set<string> }>()
  const at = (h: number) => {
    let e = by.get(h)
    if (!e) {
      e = { corps: new Set(), vs: new Set(), groups: new Set(), proposals: new Set() }
      by.set(h, e)
    }
    return e
  }
  for (const [id, l] of m.corps) for (const v of l) at(v.h).corps.add(id)
  for (const [id, l] of m.vs) for (const v of l) at(v.h).vs.add(id)
  for (const [id, l] of m.groups) for (const v of l) at(v.h).groups.add(id)
  for (const [id, l] of m.proposals) for (const v of l) at(v.h).proposals.add(id)
  return by
}

// the node lists votes by voter address, the indexer by row id
const byVoter = (votes: any[]): any[] => [...votes].sort((x, y) => (x.voter < y.voter ? -1 : 1))
const pick = (o: any, keys: string[]): any => Object.fromEntries(keys.map((k) => [k, o?.[k]]))
const canon = (v: unknown): string =>
  JSON.stringify(v, (_, x) =>
    x && typeof x === 'object' && !Array.isArray(x)
      ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => a.localeCompare(b)))
      : x
  )

live('M2 methods against the running services', () => {
  beforeAll(async () => {
    m = Model.build(PATHS)
    useSource(chains)
    last = m.lastHeight
    events = await allEvents()
    out(`model over ${PATHS.length} recording(s), heights ${chains[0].initialHeight}-${last}, ${events.length} events`)
  }, 900_000)

  // Parity with the node routes that exist
  describe('parity with the node', () => {
    async function nodeCorp(id: string, h: number) {
      return node(`/co/v1/get?corporation_id=${id}`, h)
    }

    async function checkCorp(id: string, h: number): Promise<void> {
      const a = await api(`/v5/corporation/get/${id}`, h)
      const n = await nodeCorp(id, h)
      if (n.status !== 200 || !n.json?.corporation) {
        expect([id, h, a.status]).toEqual([id, h, 404])
        return
      }
      const c = ok(a).corporation
      const nc = n.json.corporation
      expect({ id, h, ...pick(c, ['id', 'policy_address', 'created', 'language', 'vs_id']) }).toEqual({
        id,
        h,
        ...pick({ ...nc, vs_id: nc.vs_id === '0' ? null : nc.vs_id }, [
          'id',
          'policy_address',
          'created',
          'language',
          'vs_id',
        ]),
      })
      // vid of the own entry and the service count come from the node's VS list of the same block
      if (nc.vs_id === '0') {
        expect({ id, h, vid: c.vid }).toEqual({ id, h, vid: null })
        return
      }
      const own = await node(`/vs/v1/get?id=${nc.vs_id}`, h)
      expect({ id, h, vid: c.vid }).toEqual({ id, h, vid: own.json.verifiable_service.vid })
    }

    async function checkVs(id: string, h: number): Promise<void> {
      const a = await api(`/v5/verifiable-service/get/${id}`, h)
      const n = await node(`/vs/v1/get?id=${id}`, h)
      if (n.status !== 200 || !n.json?.verifiable_service) {
        expect([id, h, a.status]).toEqual([id, h, 404])
        return
      }
      const body = ok(a)
      const keys = ['id', 'corporation_id', 'vid', 'vs_account', 'msg_types', 'period', 'fee_spend_limit', 'created']
      expect({ id, h, ...pick(body.verifiable_service, keys) }).toEqual({
        id,
        h,
        ...pick(n.json.verifiable_service, keys),
      })
      expect({ id, h, budget: canon(body.verifiable_service.budget ?? null) }).toEqual({
        id,
        h,
        budget: canon(n.json.budget ?? null),
      })
      // by vid the node answers the same entry
      const byVid = await node(`/vs/v1/get?vid=${enc(n.json.verifiable_service.vid)}`, h)
      if (byVid.status === 200) expect(byVid.json.verifiable_service.id).toBe(id)
    }

    async function checkGroup(corp: string, gid: string, h: number): Promise<void> {
      const a = await api(`/v5/group/get/${corp}`, h)
      const info = await node(`/cosmos/group/v1/group_info/${gid}`, h)
      if (info.status !== 200) {
        expect([corp, gid, h, a.status]).toEqual([corp, gid, h, 404])
        return
      }
      const g = ok(a).group
      expect({ corp, h, ...pick(g, ['group_id', 'version', 'total_weight', 'metadata', 'created_at']) }).toEqual({
        corp,
        h,
        group_id: info.json.info.id,
        version: info.json.info.version,
        total_weight: info.json.info.total_weight,
        metadata: info.json.info.metadata,
        created_at: info.json.info.created_at,
      })
      const pol = await node(`/cosmos/group/v1/group_policy_info/${g.policy.address}`, h)
      const pi = pol.json.info
      expect({
        corp,
        h,
        policy: pick(g.policy, ['address', 'version', 'decision_policy', 'metadata', 'created_at']),
      }).toEqual({
        corp,
        h,
        policy: {
          address: pi.address,
          version: pi.version,
          decision_policy: pi.decision_policy,
          metadata: pi.metadata,
          created_at: pi.created_at,
        },
      })
      const mem = await node(`/cosmos/group/v1/group_members/${gid}?pagination.limit=1000`, h)
      const want = mem.json.members.map((x: any) => ({
        address: x.member.address,
        weight: x.member.weight,
        metadata: x.member.metadata,
        added_at: x.member.added_at,
      }))
      expect({ corp, h, members: g.members }).toEqual({ corp, h, members: want })
    }

    async function checkProposal(id: string, h: number): Promise<void> {
      const a = await api(`/v5/group/proposal/${id}`, h)
      const n = await node(`/cosmos/group/v1/proposal/${id}`, h)
      if (n.status !== 200) {
        // the node prunes a proposal after its execution window; the indexer keeps it
        return
      }
      const p = ok(a).proposal
      const np = n.json.proposal
      const keys = [
        'id',
        'group_policy_address',
        'metadata',
        'proposers',
        'submit_time',
        'group_version',
        'group_policy_version',
        'status',
        'final_tally_result',
        'voting_period_end',
        'executor_result',
        'title',
        'summary',
      ]
      expect({ id, h, ...pick(p, keys) }).toEqual({ id, h, ...pick(np, keys) })
      // the chain deletes the votes once the proposal is tallied; the indexer keeps them
      if (np.status === 'PROPOSAL_STATUS_SUBMITTED') {
        const nv = await node(`/cosmos/group/v1/votes_by_proposal/${id}?pagination.limit=1000`, h)
        const votes = ok(await api(`/v5/group/votes?proposal_id=${id}&sort=id&limit=1024`, h)).votes
        expect({
          id,
          h,
          votes: byVoter(votes.map((v: any) => pick(v, ['voter', 'option', 'metadata', 'submit_time']))),
        }).toEqual({
          id,
          h,
          votes: byVoter(
            (nv.json.votes ?? []).map((v: any) => pick(v, ['voter', 'option', 'metadata', 'submit_time']))
          ),
        })
      }
      if (np.status === 'PROPOSAL_STATUS_SUBMITTED') {
        const nt = await node(`/cosmos/group/v1/proposal_tally/${id}`, h)
        if (nt.status === 200) {
          const t = nt.json.tally
          expect({ id, h, tally: p.tally }).toEqual({
            id,
            h,
            tally: {
              yes_count: t.yes_count,
              abstain_count: t.abstain_count,
              no_count: t.no_count,
              no_with_veto_count: t.no_with_veto_count,
            },
          })
        }
      }
    }

    async function checkCouncil(h: number): Promise<void> {
      const n = await node('/poa/v1/council', h)
      const a = await api('/v5/council/get', h)
      if (n.status !== 200) return
      const c = ok(a).council
      expect({ h, authority: c.authority, group_id: c.group_id, members: c.members }).toEqual({
        h,
        authority: n.json.authority,
        group_id: n.json.group_id,
        members: n.json.members,
      })
      expect({ h, w: c.members_without_validator, v: c.validators_without_seat }).toEqual({
        h,
        w: n.json.members_without_validator ?? [],
        v: n.json.validators_without_seat ?? [],
      })
      const gi = await node(`/cosmos/group/v1/group_info/${n.json.group_id}`, h)
      expect({ h, version: c.version, total_weight: c.total_weight }).toEqual({
        h,
        version: gi.json.info.version,
        total_weight: gi.json.info.total_weight,
      })
      expect(c.member_corporations.map((x: any) => x.policy_address)).toEqual(n.json.members)
    }

    const failures: string[] = []
    const soft = async (what: string, fn: () => Promise<void>): Promise<void> => {
      try {
        await fn()
      } catch (e) {
        failures.push(
          `${what}: ${String((e as Error).message)
            .replace(/\s+/g, ' ')
            .slice(0, 500)}`
        )
      }
    }

    test('at every height where an M2 entity changed, the block before, and the tip', async () => {
      const by = changes()
      // the node holds the blocks of its current chain only
      const first = chains[chains.length - 1].initialHeight
      const heights = [...by.keys()].filter((h) => h >= first).sort((x, y) => x - y)
      let checked = 0
      for (const h of heights) {
        const e = by.get(h) as NonNullable<ReturnType<typeof by.get>>
        for (const x of [h - 1, h]) {
          if (x < first || x > last) continue
          for (const id of e.corps) await soft(`corp ${id} ${x}`, () => checkCorp(id, x))
          for (const id of e.vs) await soft(`vs ${id} ${x}`, () => checkVs(id, x))
          for (const gid of e.groups) {
            const corp = [...m.groupOfCorp].find(([, g]) => g === gid)?.[0]
            if (corp) await soft(`group ${gid} ${x}`, () => checkGroup(corp, gid, x))
          }
          for (const id of e.proposals) await soft(`proposal ${id} ${x}`, () => checkProposal(id, x))
          if (e.groups.has(m.councilGroup)) await soft(`council ${x}`, () => checkCouncil(x))
          checked++
        }
      }
      // tip of the recording: every entity
      for (const id of m.corpIds(last)) {
        await soft(`corp ${id} tip`, () => checkCorp(id, last))
        await soft(`group of ${id} tip`, () => checkGroup(id, m.groupOfCorp.get(id) as string, last))
      }
      for (const id of m.vsIds(last)) await soft(`vs ${id} tip`, () => checkVs(id, last))
      for (const id of m.proposalIds(last)) await soft(`proposal ${id} tip`, () => checkProposal(id, last))
      await soft('council tip', () => checkCouncil(last))
      out(
        `node parity: ${heights.length} change heights, ${checked} height checks, tip ${last}, ${failures.length} failures`
      )
      expect(failures.slice(0, 8)).toEqual([])
    }, 3_600_000)

    test('the validator seats: jailed and the staking record of the node at the tip', async () => {
      const seats = ok(await api('/v5/council/validators?limit=1024&sort=id', last)).validators
      expect(seats.length).toBeGreaterThan(0)
      for (const s of seats) {
        const v = await node(`/cosmos/staking/v1beta1/validators/${s.validator.valoper}`, last)
        if (v.status !== 200) continue
        expect({ valoper: s.validator.valoper, jailed: s.jailed }).toEqual({
          valoper: s.validator.valoper,
          jailed: v.json.validator.jailed,
        })
      }
    })
  })

  // The independent model over the live recording against every method at the interesting heights
  describe('model of the recording against the live API', () => {
    function interesting(): number[] {
      const set = new Set<number>()
      const first = chains[0].initialHeight
      for (const c of changes().keys()) for (const x of [c - 1, c, c + 1]) set.add(x)
      for (const id of m.proposalIds(last)) {
        const p = m.proposalAt(id, last) as ProposalState
        for (let h = Number((p as any).submit_h); h <= last; h++) {
          if (m.timeNs(h) > BigInt(0) && m.timeOf(h) > p.voting_period_end) {
            set.add(h - 1)
            set.add(h)
            break
          }
        }
      }
      for (let h = first; h <= last; h += 25) set.add(h)
      set.add(last)
      return [...set].filter((h) => h >= first && h <= last).sort((a, b) => a - b)
    }

    async function checkAt(h: number): Promise<void> {
      const vs = ok(await api('/v5/verifiable-service/list?limit=1024', h))
      expect(vs.verifiable_services.map((v: any) => v.id)).toEqual([...m.vsIds(h)].sort((a, b) => asc(b, a)))
      for (const v of vs.verifiable_services) {
        const { modified: _a, budget: _b, ...want } = vsJson(m, v.id, h)
        const { modified: _c, budget: _d, fee_allowance: _e, issued: _i, verified: _vf, ...got } = withoutEcosystems(v)
        expect({ h, ...got }).toEqual({ h, ...want })
      }
      const co = ok(await api('/v5/corporation/list?limit=1024', h))
      expect(co.corporations.map((c: any) => c.id)).toEqual([...m.corpIds(h)].sort((a, b) => asc(b, a)))
      for (const c of co.corporations) {
        const { modified: _a, ...want } = corpJson(m, c.id, h)
        const {
          modified: _c,
          spendable_balance: _s,
          ...got
        } = withoutM5a1('Corporation', withoutSponsorship(withoutGf(withoutEcosystems(c)))) as any
        const { spendable_balance: _w, ...wanted } = want as any
        expect({ h, ...got }).toEqual({ h, ...wanted })
        const g = ok(await api(`/v5/group/get/${c.id}`, h)).group
        const wantG = groupJson(m, c.id, h)
        const byAddr = (x: any) => ({
          ...x,
          members: [...x.members].sort((p: any, q: any) => (p.address < q.address ? -1 : 1)),
        })
        expect(byAddr(g)).toEqual(byAddr(wantG))
      }
      const pr = ok(await api('/v5/group/proposals?limit=1024', h))
      expect(pr.proposals.map((p: any) => p.id)).toEqual([...m.proposalIds(h)].sort((a, b) => asc(b, a)))
      for (const p of pr.proposals) {
        const { messages: _m, ...got } = p
        expect({ h, ...got }).toEqual({ h, ...proposalJson(m, p.id, h) })
      }
      const seats = ok(await api('/v5/council/validators?limit=1024&sort=id', h))
      expect(seats.validators.map(({ id: _i, ...v }: any) => v)).toEqual(
        m
          .seatsAt(h)
          .sort((a, b) => a.seq - b.seq)
          .map((s) => seatJson(m, s, h))
      )
    }

    test('every list and get at the change heights, the blocks around them and a grid agrees with the model', async () => {
      const hs = interesting()
      for (const h of hs) await checkAt(h)
      out(`model parity at ${hs.length} heights`)
    }, 3_600_000)

    test('votes of every proposal agree with the model, weights and via_proposal_id included', async () => {
      for (const h of [last, ...interesting().filter((_, i) => i % 7 === 0)]) {
        const votes = m.votesAt(h)
        for (const id of m.proposalIds(h)) {
          const want = votes.filter((v) => v.proposal_id === id).sort((a, b) => a.seq - b.seq)
          const body = ok(await api(`/v5/group/votes?proposal_id=${id}&sort=id&limit=1024`, h))
          expect(body.votes.map(({ id: _i, ...v }: any) => v)).toEqual(want.map((v) => voteJson(m, v, h)))
        }
      }
    }, 3_600_000)

    test('the history of every entity (entries, corporations, groups, proposals) is the one the recording gives', async () => {
      const upTo = last
      const eq = (got: any[], want: any[]) => {
        const g = got.filter((i) => inM2(i)).map(lineOf)
        const w = want.filter((e) => e.height <= upTo).map(lineOfExp)
        expect([...g].sort()).toEqual([...w].sort())
      }
      for (const id of m.vsIds(last)) {
        const body = await wholeHistory(`/v5/verifiable-service/history/${id}`)
        eq(body.activity, vsItems(id))
        for (const i of body.activity) checkItem(i, recs)
      }
      for (const id of m.corpIds(last))
        eq((await wholeHistory(`/v5/corporation/history/${id}`)).activity, corpItems(m, id))
      for (const gid of new Set([...m.groupOfCorp.values(), m.councilGroup])) {
        const body = ok(await api(`/v5/indexer/history?entity_type=GROUP&entity_key=${gid}&sort=id&limit=1024`))
        eq(body.activity, groupItems(m, gid))
      }
      for (const id of m.proposalIds(last)) {
        const body = ok(await api(`/v5/indexer/history?entity_type=GROUP_PROPOSAL&entity_key=${id}&sort=id&limit=1024`))
        eq(body.activity, proposalItems(m, id))
      }
    }, 3_600_000)

    test('validators: every seat of the recording with removal, proposal ids and unbonding as the model has them', async () => {
      const body = ok(await api('/v5/council/validators?limit=1024&sort=id'))
      expect(body.validators.map(({ id: _i, ...v }: any) => v)).toEqual(
        m
          .seatsAt(last)
          .sort((a, b) => a.seq - b.seq)
          .map((s) => seatJson(m, s, last))
      )
      for (const s of m.seatsAt(last)) {
        const one = ok(await api(`/v5/council/validators?account=${s.account}`)).validators
        expect(one.filter((v: any) => v.status === s.status)).not.toHaveLength(0)
        const byValoper = ok(await api(`/v5/council/validators?account=${s.valoper}`)).validators
        expect(byValoper.length).toBe(one.length)
      }
    })

    test('the blocks of List Changes hold exactly the M2 items of the recording, each once, in processing order', async () => {
      const items = await walkChanges(chains[0].initialHeight, last)
      const m2 = items.filter((i) => inM2(i) && Number(i.height) <= last)
      for (const i of m2) checkItem(i, recs)
      checkOrder(
        items.filter((i) => Number(i.height) <= last),
        recs
      )
      const lines = new Set<string>()
      for (const id of m.vsIds(last)) for (const e of vsItems(id)) lines.add(lineOfExp(e))
      for (const id of m.corpIds(last)) for (const e of corpItems(m, id)) lines.add(lineOfExp(e))
      for (const gid of new Set([...m.groupOfCorp.values(), m.councilGroup]))
        for (const e of groupItems(m, gid)) lines.add(lineOfExp(e))
      for (const id of m.proposalIds(last)) for (const e of proposalItems(m, id)) lines.add(lineOfExp(e))
      const got = new Set(m2.map(lineOf))
      const missing = [...lines].filter((l) => !got.has(l) && Number(l.split('|')[0]) <= last)
      expect(missing.slice(0, 5)).toEqual([])
    }, 3_600_000)
  })

  // Identifier matching
  describe('identifier matching', () => {
    function vidsOfInterest(): string[] {
      const seen = new Map<string, number>()
      for (const r of m.rows) seen.set(r.vid, (seen.get(r.vid) ?? 0) + 1)
      return [...seen.keys()]
    }

    // heights: before and after every row change, and the first block at or after each transition end
    function lookupHeights(): number[] {
      const set = new Set<number>([last])
      const first = chains[0].initialHeight
      for (const r of m.rows) {
        for (const h of [r.acquired_height, r.replaced_height ?? 0]) for (const x of [h - 1, h, h + 1]) set.add(x)
        if (r.transition_until) {
          const t = parseNs(r.transition_until)
          for (let h = first; h <= last; h++) {
            if (m.timeNs(h) >= t) {
              for (const x of [h - 1, h]) set.add(x)
              break
            }
          }
        }
      }
      return [...set].filter((h) => h >= first && h <= last).sort((a, b) => a - b)
    }

    test('Get by vid: the current holder and the former holders at every rotation, take-back and window end', async () => {
      let rotated = 0
      const vids = vidsOfInterest()
      for (const h of lookupHeights()) {
        for (const vid of vids) {
          const want = lookup(m, vid, h)
          const r = await api(`/v5/verifiable-service/get?vid=${enc(vid)}`, h)
          if (want.length === 0) {
            expect([vid, h, r.status]).toEqual([vid, h, 404])
            continue
          }
          const body = ok(r)
          const cur = current(m, vid, h)
          expect({ vid, h, current: body.verifiable_service?.id ?? null }).toEqual({ vid, h, current: cur })
          expect({ vid, h, former: body.former_holders }).toEqual({ vid, h, former: former(m, vid, h) })
          if (body.former_holders.length > 0) rotated++
        }
      }
      out(`vid lookups: ${vids.length} identifiers, ${rotated} lookups with former holders`)
      expect(rotated).toBeGreaterThan(0)
    }, 3_600_000)

    test('List with vid and include_former: the owners of every match (current and FORMER) of the lookup; without it, the current holders', async () => {
      for (const h of lookupHeights()) {
        for (const vid of vidsOfInterest()) {
          const body = ok(await api(`/v5/verifiable-service/list?vid=${enc(vid)}&include_former=true&limit=1024`, h))
          const want = [...new Set(lookup(m, vid, h).map((x) => x.body.vs_id))].sort((a, b) => asc(b, a))
          expect({ vid, h, ids: body.verifiable_services.map((v: any) => v.id) }).toEqual({ vid, h, ids: want })
          const cur = ok(await api(`/v5/verifiable-service/list?vid=${enc(vid)}&limit=1024`, h))
          const wantCur = lookup(m, vid, h)
            .filter((x) => x.body.match === 'CURRENT')
            .map((x) => x.body.vs_id)
            .sort((a, b) => asc(b, a))
          expect({ vid, h, ids: cur.verifiable_services.map((v: any) => v.id) }).toEqual({ vid, h, ids: wantCur })
          const co = ok(await api(`/v5/corporation/list?vid=${enc(vid)}&include_former=true&limit=1024`, h))
          const wantCo = [...new Set(lookup(m, vid, h).map((x) => x.body.corporation_id))].sort((a, b) => asc(b, a))
          expect({ vid, h, ids: co.corporations.map((c: any) => c.id) }).toEqual({ vid, h, ids: wantCo })
        }
      }
    }, 3_600_000)

    test('Identifier History by vid and by vs_id: rows, current and window_open as the model has them', async () => {
      for (const h of lookupHeights()) {
        for (const vid of vidsOfInterest()) {
          const r = await api(`/v5/verifiable-service/identifier-history?vid=${enc(vid)}`, h)
          const want = identifierRows(m, h, (x) => x.vid === vid)
          if (want.length === 0) {
            expect([vid, h, r.status]).toEqual([vid, h, 404])
            continue
          }
          expect({ vid, h, rows: ok(r).rows }).toEqual({ vid, h, rows: want })
        }
        for (const id of m.vsIds(h)) {
          const want = identifierRows(m, h, (x) => x.vs_id === id)
          expect({
            id,
            h,
            rows: ok(await api(`/v5/verifiable-service/identifier-history?vs_id=${id}`, h)).rows,
          }).toEqual({
            id,
            h,
            rows: want,
          })
        }
      }
    }, 3_600_000)

    test('QRY-6 vids filter: the events of the entries the identifier matches at the event block, rotations and take-backs included', async () => {
      let rotations = 0
      for (const vid of vidsOfInterest()) {
        const got = await allEvents(queryOf({ vids: [vid] }))
        expect(got.map((e) => e.id)).toEqual(select(events, { vids: [vid] }).map((e) => e.id))
        for (const e of got) expect(e.vids).toContain(vid)
        rotations += got.filter((e) => e.event?.type === 'rotate_verifiable_identifier').length
      }
      expect(rotations).toBeGreaterThan(0)
    }, 900_000)
  })

  // QRY-6 routing
  describe('QRY-6 routing and filters', () => {
    const M2_TYPES = [
      'VERIFIABLE_SERVICE',
      'CORPORATION',
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'GROUP',
      'GROUP_PROPOSAL',
      'VALIDATOR',
    ]
    const numSort = (xs: string[]): string[] => [...new Set(xs)].sort(asc)
    const uniq = (xs: string[]): string[] => [...new Set(xs)].sort()

    function subjectCorp(i: any): string | null {
      switch (i.entity_type) {
        case 'CORPORATION':
          return i.entity_key
        case 'GOVERNANCE_FRAMEWORK_VERSION':
        case 'GOVERNANCE_FRAMEWORK_DOCUMENT': {
          for (const [corp, gf] of m.gfOfCorp) {
            if (i.entity_key === (i.entity_type === 'GOVERNANCE_FRAMEWORK_VERSION' ? gf.gfv : gf.gfd)) return corp
          }
          return null
        }
        case 'GROUP': {
          for (const [corp, gid] of m.groupOfCorp) if (gid === i.entity_key) return corp
          return null
        }
        case 'GROUP_PROPOSAL': {
          const p = m.proposalAt(i.entity_key, last)
          return p ? m.corporationOfPolicy(p.group_policy_address) : null
        }
        default:
          return null
      }
    }

    function routeOf(i: any) {
      const h = Number(i.height)
      const t = m.timeNs(h)
      let vsIds: string[] = []
      let owners: string[] = []
      if (i.entity_type === 'VERIFIABLE_SERVICE') {
        vsIds = [i.entity_key]
        owners = [m.ownerOf(i.entity_key)]
      } else {
        const corp = subjectCorp(i)
        if (corp) {
          vsIds = m.vsOfCorp(corp, h).map((s) => s.id)
          const own = m.corpAt(corp, h)?.vs_id
          if (own) vsIds.push(own)
          owners = [corp]
        }
      }
      const set = new Set(vsIds)
      const vids = m
        .rowsAt(h)
        .filter((r) => set.has(r.vs_id))
        .filter((r) => {
          if (r.replaced_at === null || parseNs(r.replaced_at) > t) return true
          return parseNs(r.replaced_at) <= t && t < parseNs(r.transition_until as string)
        })
        .map((r) => r.vid)
      // network scope: no entry and no owner; the acting corporation alone does not link the event
      const network = vsIds.length === 0 && owners.length === 0
      if (i.corporation_id) owners.push(i.corporation_id)
      return { vs_ids: numSort(vsIds), vids: uniq(vids), corporation_ids: numSort(owners), network }
    }

    const m2Events = () =>
      events.filter(
        (e) =>
          M2_TYPES.includes(e.entity_type) &&
          inM2(e) &&
          !(e.entity_type.startsWith('GOVERNANCE_FRAMEWORK') && subjectCorp(e) === null)
      )

    test('every M2 event is an IndexerEvent with the routing fields of the membership table', () => {
      const m2 = m2Events()
      expect(m2.length).toBeGreaterThan(900)
      const bad: any[] = []
      for (const e of m2) {
        const want = routeOf(e)
        const got = {
          vs_ids: numSort(e.vs_ids),
          vids: uniq(e.vids),
          corporation_ids: numSort(e.corporation_ids),
          network: e.network,
        }
        if (canon(got) !== canon(want)) bad.push({ id: e.id, height: e.height, type: e.entity_type, got, want })
        expect(e.type).toBe('indexer-event')
        expect(e.exchange_id).toBeNull()
        checkItem(e, recs)
      }
      expect(bad.slice(0, 3)).toEqual([])
      checkOrder(events, recs)
    })

    test('network is true exactly for the council group, council proposals, validators and params; corporation group events carry the corporation entries', () => {
      const net = events.filter((e) => e.network)
      const kinds = new Set(net.map((e) => e.entity_type))
      for (const k of kinds)
        expect([
          'GROUP',
          'GROUP_PROPOSAL',
          'VALIDATOR',
          'MODULE_PARAMS',
          'EPOCH',
          'NETWORK_GOVERNANCE',
          'EXCHANGE_RATE',
          'GOVERNANCE_FRAMEWORK_VERSION',
          'GOVERNANCE_FRAMEWORK_DOCUMENT',
          'EXCHANGE_RATE_AUTHORIZATION',
        ]).toContain(k)
      for (const e of net.filter((x) => x.entity_type === 'GROUP')) expect(e.entity_key).toBe(m.councilGroup)
      for (const e of net.filter((x) => x.entity_type === 'GROUP_PROPOSAL')) {
        const p = m.proposalAt(e.entity_key, last) as ProposalState
        expect(p.group_policy_address).toBe(m.councilAccount)
      }
      const corpGroup = events.filter((e) => e.entity_type === 'GROUP' && e.entity_key !== m.councilGroup && inM2(e))
      expect(corpGroup.length).toBeGreaterThan(0)
      for (const e of corpGroup) {
        expect(e.network).toBe(false)
        expect(e.corporation_ids.length).toBeGreaterThan(0)
        const owner = [...m.groupOfCorp].find(([, g]) => g === e.entity_key)?.[0] as string
        if (m.vsOfCorp(owner, Number(e.height)).length) expect(e.vs_ids.length).toBeGreaterThan(0)
      }
      expect(kinds.has('VALIDATOR')).toBe(true)
    })

    async function filterCheck(f: Filter, extra = ''): Promise<any[]> {
      const got = await allEvents([queryOf(f), extra].filter(Boolean).join('&'))
      expect(got.map((e) => e.id)).toEqual(select(events, f).map((e) => e.id))
      return got
    }

    test('vs_ids, corporation_id, corporation_ids, accounts and network: each filter equals the selection over the unfiltered feed', async () => {
      const corps = m.corpIds(last)
      const sample = [corps[0], corps[Math.floor(corps.length / 2)], corps[corps.length - 1]]
      for (const c of sample) {
        const got = await filterCheck({ corporation_id: c })
        expect(got.length).toBeGreaterThan(0)
        for (const e of got) expect(e.corporation_ids).toContain(c)
        const entries = m.vsOfCorp(c, last).map((s) => s.id)
        if (entries.length) await filterCheck({ vs_ids: entries.slice(0, 3) })
      }
      await filterCheck({ corporation_ids: sample })
      await filterCheck({ network: true })
      await filterCheck({ network: false })
      await filterCheck({ vs_ids: [m.vsIds(last)[0]], network: true })
      await filterCheck({ corporation_id: sample[0], network: true })
      const accounts = [...new Set(events.flatMap((e) => e.accounts))].slice(0, 6)
      for (const a of accounts) {
        const got = await filterCheck({ accounts: [a] })
        for (const e of got) expect(e.accounts).toContain(a)
      }
      await filterCheck({ accounts: accounts.slice(0, 3) })
      expect(await allEvents('vs_ids=999999999')).toEqual([])
      expect(await allEvents('corporation_ids=')).toEqual([])
    }, 900_000)

    test('the validator account (a signer of the council proposal) and a proposer are concerned by their events', async () => {
      const seat = m.seatsAt(last).find((x) => x.add_proposal_id !== null) ?? m.seatsAt(last)[0]
      const got = await filterCheck({ accounts: [seat.account] })
      if (seat.add_proposal_id !== null) expect(got.some((e) => e.entity_type === 'VALIDATOR')).toBe(true)
    })
  })

  // Proposals live
  describe('proposals', () => {
    test('status at the voting end, pruning, execution failure and retry, weights: each proposal at its key heights equals the model', async () => {
      const kinds = new Set<string>()
      for (const id of m.proposalIds(last)) {
        const list = m.proposals.get(id) ?? []
        for (const v of list) {
          const h = v.h
          for (const x of [h - 1, h]) {
            if (x < chains[0].initialHeight) continue
            const r = await api(`/v5/group/proposal/${id}`, x)
            const want = m.proposalAt(id, x)
            if (!want) {
              expect([id, x, r.status]).toEqual([id, x, 404])
              continue
            }
            const body = ok(r).proposal
            const { messages: _m, ...got } = body
            expect({ id, x, ...got }).toEqual({ id, x, ...proposalJson(m, id, x) })
            kinds.add(`${want.status}/${want.executor_result}`)
          }
        }
      }
      out(`proposal status/result combinations seen: ${[...kinds].sort().join(', ')}`)
      expect(kinds.size).toBeGreaterThan(3)
    }, 3_600_000)

    test('List Proposals filters: status, council, corporation, proposer, pending voter, vote_of, council_proposal_id', async () => {
      const all = ok(await api('/v5/group/proposals?limit=1024&sort=id', last)).proposals
      expect(all.length).toBeGreaterThan(10)
      for (const status of new Set(all.map((p: any) => p.status))) {
        const got = ok(await api(`/v5/group/proposals?status=${status}&limit=1024&sort=id`, last)).proposals
        expect(got.map((p: any) => p.id)).toEqual(all.filter((p: any) => p.status === status).map((p: any) => p.id))
      }
      const council = ok(await api('/v5/group/proposals?council=true&limit=1024&sort=id', last)).proposals
      expect(council.map((p: any) => p.id)).toEqual(all.filter((p: any) => p.council).map((p: any) => p.id))
      expect(council.length).toBeGreaterThan(0)
      const nonCouncil = ok(await api('/v5/group/proposals?council=false&limit=1024&sort=id', last)).proposals
      expect(nonCouncil.map((p: any) => p.id)).toEqual(all.filter((p: any) => !p.council).map((p: any) => p.id))
      const proposer = all[0].proposers[0]
      const byProposer = ok(await api(`/v5/group/proposals?proposer=${proposer}&limit=1024&sort=id`, last)).proposals
      expect(byProposer.map((p: any) => p.id)).toEqual(
        all.filter((p: any) => p.proposers.includes(proposer)).map((p: any) => p.id)
      )
      const withCouncilId = all.filter((p: any) => p.council_proposal_id)
      for (const cid of new Set(withCouncilId.map((p: any) => p.council_proposal_id))) {
        const got = ok(await api(`/v5/group/proposals?council_proposal_id=${cid}&limit=1024&sort=id`, last)).proposals
        expect(got.map((p: any) => p.id)).toEqual(
          all.filter((p: any) => p.council_proposal_id === cid).map((p: any) => p.id)
        )
      }
      const voted = ok(await api(`/v5/group/proposals?vote_of=${proposer}&limit=1024&sort=id`, last)).proposals
      for (const p of voted) expect('voter_vote' in p).toBe(true)
      out(`proposals ${all.length}, council ${council.length}, with council_proposal_id ${withCouncilId.length}`)
    }, 900_000)
  })
})
