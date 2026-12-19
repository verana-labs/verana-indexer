// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The committed M2 recording: the behaviours the M0 recording lacks.
// The expected values come from the same independent model, built over the recording.
import { existsSync } from 'node:fs'
import { checkItem } from '../m1b/_expect'
import { at, expectOk, get } from '../m1b/_http'
import { corpJson, groupJson, proposalJson, seatJson, voteJson, vsJson } from './_expected'
import { close, corpCounters, type Fx, open, withoutEcosystems, withoutGf, withoutSponsorship } from './_fixture'
import { expectItems, whole } from './_history'
import { corpItems, groupItems, proposalItems, useSource, vsItems } from './_items'
import { Model } from './_model'
import { hasM2Recording, isGroupEvent, jattr, loadChain, loadRecording, located, M2_SEG1, M2_SEG2 } from './_recording'

jest.setTimeout(900_000)

const present = hasM2Recording()
const paths = present ? [M2_SEG1, ...(existsSync(M2_SEG2) ? [M2_SEG2] : [])] : []
const chains = present ? paths.map((p) => loadChain(p)) : []
const recs = present ? paths.map((p) => loadRecording(p)) : []

// Events of the recording by predicate: height, event, and the transaction message that holds it
interface Hit {
  height: number
  ev: any
  where: string
}
function hits(pred: (e: any) => boolean): Hit[] {
  const out: Hit[] = []
  for (const c of chains) {
    for (const b of c.blocks)
      for (const l of located(b)) if (pred(l.ev)) out.push({ height: b.height, ev: l.ev, where: l.where })
  }
  return out
}
const heights = (hs: Hit[]): number[] => [...new Set(hs.map((x) => x.height))]
const ofType = (t: string) => (e: any) => e.type === `cosmos.group.v1.${t}` || e.type === t

const classes: [string, Hit[]][] = present
  ? [
      ['leave group', hits(ofType('EventLeaveGroup'))],
      [
        'update of members, metadata or policy after the create batch',
        hits((e) => ofType('EventUpdateGroup')(e) || ofType('EventUpdateGroupPolicy')(e)).filter(
          (h) =>
            !located(chains.flatMap((c) => c.blocks).find((b) => b.height === h.height) as any).some(
              (l) => l.ev.type === 'create_corporation'
            )
        ),
      ],
      ['withdrawn proposal', hits(ofType('EventWithdrawProposal'))],
      ['tally error', hits(ofType('EventTallyError'))],
      ['proposal pruned in the end block', hits(ofType('EventProposalPruned')).filter((h) => h.where === 'end')],
      [
        'execution that failed',
        hits(ofType('EventExec')).filter((h) => (jattr(h.ev, 'result') ?? '').endsWith('FAILURE')),
      ],
      ['update_corporation', hits((e) => e.type === 'update_corporation')],
      ['rotation', hits((e) => e.type === 'rotate_verifiable_identifier')],
      [
        'rotation without transition',
        hits((e) => e.type === 'rotate_verifiable_identifier' && e.attrs.transition_until === e.attrs.now),
      ],
      ['update of an entry', hits((e) => e.module === 'vs' && e.type === 'update_verifiable_service')],
      [
        'registration by a proposal',
        hits((e) => e.module === 'vs' && e.type === 'register_verifiable_service' && e.attrs.msg !== undefined),
      ],
      ['validator seated', hits((e) => e.type === 'add_validator')],
      ['validator removed', hits((e) => e.type === 'remove_validator')],
      ['unbonding completed', hits((e) => e.type === 'complete_unbonding')],
      ['validator jailed', hits((e) => e.type === 'slash' && e.attrs.jailed !== undefined)],
    ]
  : []

const describeIf = present ? describe : describe.skip
let fx: Fx

describeIf('M2 recording of unit U6', () => {
  beforeAll(async () => {
    const m = Model.build(paths)
    useSource(chains)
    fx = await open('m2rec', { paths, m })
  }, 900_000)

  afterAll(async () => {
    await close(fx)
  })

  const last = () => fx.m.lastHeight

  // The heights worth a look: every class event, the block after each voting period end, and a regular grid
  function interesting(): number[] {
    const set = new Set<number>()
    for (const [, hs] of classes) for (const h of heights(hs)) for (const x of [h - 1, h, h + 1]) set.add(x)
    for (const id of fx.m.proposalIds(last())) {
      const p = fx.m.proposalAt(id, last()) as any
      for (let h = Number(p.submit_h); h <= last(); h++) {
        if (fx.m.timeNs(h) > BigInt(0) && fx.m.timeOf(h) > p.voting_period_end) {
          set.add(h - 1)
          set.add(h)
          break
        }
      }
    }
    for (let h = chains[0].initialHeight; h <= last(); h += 25) set.add(h)
    set.add(last())
    return [...set].filter((h) => h >= chains[0].initialHeight && h <= last()).sort((a, b) => a - b)
  }

  async function checkAt(h: number): Promise<void> {
    const api = fx.api
    const h1 = at(h)
    const vs = expectOk(await get(api, '/v5/verifiable-service/list?limit=1024', h1))
    expect(vs.verifiable_services.map((v: any) => v.id)).toEqual(
      [...fx.m.vsIds(h)].sort((a, b) => Number(b) - Number(a))
    )
    for (const v of vs.verifiable_services) {
      const { modified: _a, budget: _b, ...want } = vsJson(fx.m, v.id, h)
      const { modified: _c, budget: _d, fee_allowance: _e, issued: _i, verified: _vf, ...got } = withoutEcosystems(v)
      expect(got).toEqual(want)
    }
    const co = expectOk(await get(api, '/v5/corporation/list?limit=1024', h1))
    expect(co.corporations.map((c: any) => c.id)).toEqual([...fx.m.corpIds(h)].sort((a, b) => Number(b) - Number(a)))
    for (const c of co.corporations) {
      const { modified: _a, ...want } = corpJson(fx.m, c.id, h)
      const { modified: _c, ...got } = withoutSponsorship(withoutGf(withoutEcosystems(c)))
      // proxied: the node answers for the blocks of its own chain only
      const { spendable_balance: balance, ...stored } = got
      expect([null, []]).toContainEqual(balance)
      const all: Record<string, unknown> = { ...want, ...corpCounters(fx.m, c.id, h) }
      const { spendable_balance: _w, ...wanted } = all
      expect(stored).toEqual(wanted)
      const g = expectOk(await get(api, `/v5/group/get/${c.id}`, h1)).group
      const wantG = groupJson(fx.m, c.id, h)
      const byAddr = (x: any) => ({
        ...x,
        members: [...x.members].sort((p: any, q: any) => (p.address < q.address ? -1 : 1)),
      })
      expect(byAddr(g)).toEqual(byAddr(wantG))
    }
    const pr = expectOk(await get(api, '/v5/group/proposals?limit=1024', h1))
    expect(pr.proposals.map((p: any) => p.id)).toEqual([...fx.m.proposalIds(h)].sort((a, b) => Number(b) - Number(a)))
    for (const p of pr.proposals) {
      const { messages: _m, ...got } = p
      expect(got).toEqual(proposalJson(fx.m, p.id, h))
    }
    const seats = expectOk(await get(api, '/v5/council/validators?limit=1024&sort=id', h1))
    expect(seats.validators.map(({ id: _i, ...v }: any) => v)).toEqual(
      fx.m
        .seatsAt(h)
        .sort((a, b) => a.seq - b.seq)
        .map((s) => seatJson(fx.m, s, h))
    )
  }

  it('the recording has M2 behaviours beyond the M0 recording (the inventory of unit U6)', () => {
    const present = classes.filter(([, hs]) => hs.length > 0).map(([name]) => name)
    expect(present.length).toBeGreaterThan(0)
  })

  it('every list and get at the interesting heights agrees with the model', async () => {
    for (const h of interesting()) await checkAt(h)
  })

  for (const [name, hs] of classes) {
    const run = hs.length > 0 ? it : it.skip
    run(`behaviour: ${name}: the heights of its events and the blocks around them agree with the model`, async () => {
      for (const h of heights(hs))
        for (const x of [h - 1, h, h + 1]) if (x >= chains[0].initialHeight && x <= last()) await checkAt(x)
    })
  }

  it('votes of every proposal agree with the model, weights and via_proposal_id included', async () => {
    for (const h of [last(), ...interesting().filter((_, i) => i % 7 === 0)]) {
      const votes = fx.m.votesAt(h)
      for (const id of fx.m.proposalIds(h)) {
        const want = votes.filter((v) => v.proposal_id === id).sort((a, b) => a.seq - b.seq)
        const body = expectOk(await get(fx.api, `/v5/group/votes?proposal_id=${id}&sort=id&limit=1024`, at(h)))
        expect(body.votes.map(({ id: _i, ...v }: any) => v)).toEqual(want.map((v) => voteJson(fx.m, v, h)))
      }
    }
  })

  it('the history of every entity (entries, corporations, groups, proposals) is the one the recording gives', async () => {
    for (const id of fx.m.vsIds(last())) {
      const got = expectItems((await whole(fx, `/v5/verifiable-service/history/${id}`)).activity, vsItems(id), last())
      for (const i of got) checkItem(i, recs)
    }
    for (const id of fx.m.corpIds(last())) {
      expectItems((await whole(fx, `/v5/corporation/history/${id}`)).activity, corpItems(fx.m, id), last())
    }
    const gids = new Set([...fx.m.groupOfCorp.values(), fx.m.councilGroup])
    for (const gid of gids) {
      const body = expectOk(
        await get(fx.api, `/v5/indexer/history?entity_type=GROUP&entity_key=${gid}&sort=id&limit=1024`)
      )
      expectItems(body.activity, groupItems(fx.m, gid), last())
    }
    for (const id of fx.m.proposalIds(last())) {
      const body = expectOk(
        await get(fx.api, `/v5/indexer/history?entity_type=GROUP_PROPOSAL&entity_key=${id}&sort=id&limit=1024`)
      )
      expectItems(body.activity, proposalItems(fx.m, id), last())
    }
  })

  it('a group event of the recording that anchors neither a corporation nor the council gives no item', async () => {
    const hidden = hits((e) => isGroupEvent(e) && e.type.endsWith('EventSubmitProposal'))
      .map((x) => jattr(x.ev, 'proposal_id') as string)
      .filter((id) => fx.m.proposalAt(id, last()) === null)
    for (const id of hidden) {
      expect((await get(fx.api, `/v5/group/proposal/${id}`)).status).toBe(404)
      expect((await get(fx.api, `/v5/indexer/history?entity_type=GROUP_PROPOSAL&entity_key=${id}`)).status).toBe(404)
    }
  })

  it('validators: every seat of the recording, with removal, proposal ids and unbonding as the model has them', async () => {
    const body = expectOk(await get(fx.api, '/v5/council/validators?limit=1024&sort=id'))
    expect(body.validators.map(({ id: _i, ...v }: any) => v)).toEqual(
      fx.m
        .seatsAt(last())
        .sort((a, b) => a.seq - b.seq)
        .map((s) => seatJson(fx.m, s, last()))
    )
    for (const s of fx.m.seatsAt(last())) {
      const one = expectOk(await get(fx.api, `/v5/council/validators?account=${s.account}`)).validators
      expect(one.filter((v: any) => v.status === s.status)).not.toHaveLength(0)
    }
  })
})
