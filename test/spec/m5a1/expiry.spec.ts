// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Deleted and Expired Entries rules 1-4, the end_reason table and the sweep (spec L1028-1062, L2727-2731)

import { endSuite } from './_endsuite'
import { acJson, expectLike, joinsAt } from './_expected'
import { alive, blockItems, close, expectOk, type Fx, getAt, open, openFiles } from './_fixture'
import { World } from './_model'
import { DATASETS, loadChain, SYNTHETIC, syntheticNamed } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(600_000)

const hasEnds = (w: World): boolean => [...w.ac.values(), ...w.ptd].some((r) => r.end !== null)

describe.each(DATASETS.filter((d) => hasEnds(worldOf(d))))('rules and end reasons $name', (ds) => {
  const w = worldOf(ds)
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'end')
    await alive(fx, '/v5/trust-deposit/participations')
  }, 600_000)
  afterAll(() => close(fx))
  endSuite({ fx: () => fx, w })
})

describe('the end_reason table against the raw events', () => {
  describe.each(DATASETS.filter((d) => worldOf(d).ac.size > 0))('$name', (ds) => {
    const w = worldOf(ds)
    const events = () =>
      w.chains.flatMap((c) =>
        c.blocks.flatMap((b) => [
          ...b.txs.filter((t) => t.code === 0).flatMap((t) => t.events.map((e) => ({ e, h: b.height, tx: t.hash }))),
          ...b.finalize.map((e) => ({ e, h: b.height, tx: null as string | null })),
        ])
      )

    it('each revoke_accreditation ends one entry as REVOKED, or SLASHED when a slash of the batch precedes it', () => {
      const ends = [...w.ac.values()].filter((r) => r.end && ['REVOKED', 'SLASHED'].includes(r.end.reason))
      const revokes = events().filter((x) => x.e.type === 'revoke_accreditation')
      expect(ends.length).toBe(revokes.length)
      const slashed = w.chains
        .flatMap((c) => c.blocks)
        .flatMap((b) =>
          b.txs
            .filter((t) => t.code === 0)
            .flatMap((t) => {
              const seen = new Set<string>()
              const out: string[] = []
              for (const e of t.events) {
                const mi = String(e.attrs.msg_index ?? '0')
                if (e.type === 'slash_participation_trust_deposit')
                  seen.add(`${mi}/${e.attrs.vs_id}/${e.attrs.schema_id}/${e.attrs.role}`)
                if (
                  e.type === 'revoke_accreditation' &&
                  seen.has(`${mi}/${e.attrs.vs_id}/${e.attrs.schema_id}/${e.attrs.role}`)
                )
                  out.push(e.attrs.accreditation_id)
              }
              return out
            })
        )
      for (const r of ends)
        expect({ id: r.id, s: r.end?.reason }).toEqual({ id: r.id, s: slashed.includes(r.id) ? 'SLASHED' : 'REVOKED' })
    })

    it('each withdraw_onboarding_request with outcome deleted ends one entry, WITHDRAWN when it never had a window, else EXPIRED', () => {
      const deleted = events().filter(
        (x) => x.e.type === 'withdraw_onboarding_request' && x.e.attrs.outcome === 'deleted'
      )
      for (const x of deleted) {
        const r = w.ac.get(x.e.attrs.accreditation_id)
        expect(r?.end?.height).toBe(x.h)
        const st = w.stateOf(r as any, x.h - 1 >= (r as any).createdHeight ? x.h - 1 : x.h)
        expect(r?.end?.reason).toBe(st.effective_from === null ? 'WITHDRAWN' : 'EXPIRED')
      }
    })

    it('each expire_accreditation event sets the sweep height of one entry ended EXPIRED', () => {
      for (const x of events().filter((y) => y.e.type === 'expire_accreditation')) {
        const r = w.ac.get(x.e.attrs.accreditation_id)
        expect({ id: x.e.attrs.accreditation_id, r: r?.end?.reason, s: r?.end?.swept }).toEqual({
          id: x.e.attrs.accreditation_id,
          r: 'EXPIRED',
          s: x.h,
        })
      }
    })
  })
})

describe.each(SYNTHETIC)('synthetic $name', (syn) => {
  const w = new World(syn.files.map((f) => loadChain(f)))
  let fx: Fx
  beforeAll(async () => {
    fx = await openFiles(syn.name, syn.files, 'syn', w)
    await alive(fx, '/v5/trust-deposit/participations')
  }, 600_000)
  afterAll(() => close(fx))
  endSuite({ fx: () => fx, w })
})

describe('L1057 the backlog: at most 1,000 entries are swept per block, oldest first', () => {
  const syn = syntheticNamed('backlog')
  if (!syn) {
    it.skip('needs the synthetic backlog fixture', () => {})
    return
  }
  const w = new World(syn.files.map((f) => loadChain(f)))
  let fx: Fx
  const D = w.segStarts[w.segStarts.length - 1]
  const added = [...w.ac.values()].filter((r) => r.createdHeight >= D || (r.genesis && r.createdHeight === D))
  beforeAll(async () => {
    fx = await openFiles(syn.name, syn.files, 'synb', w)
    await alive(fx, '/v5/trust-deposit/participations')
  }, 600_000)
  afterAll(() => close(fx))

  const due = (): any[] => [...w.ac.values()].filter((r) => r.end?.reason === 'EXPIRED' && r.end.height === D)

  // the fixture adds 1,200 due entries to the two of the base chain that are due at the genesis time (ids 8 and 44)
  it('1,202 entries become due at the first block, 1,000 are swept there and 202 in the next block', () => {
    expect(due().length).toBe(1202)
    expect(w.sweeps.get(D)?.length).toBe(1000)
    expect(w.sweeps.get(D + 1)?.length).toBe(202)
  })

  it('the sweep takes the entries in the order of effective_until, then id', () => {
    const key = (r: any) => [parseKey(w.stateOf(r, D).effective_until as string), Number(r.id)] as const
    const order = [...(w.sweeps.get(D) ?? []), ...(w.sweeps.get(D + 1) ?? [])]
    const sorted = due()
      .sort((a, b) => key(a)[0] - key(b)[0] || key(a)[1] - key(b)[1])
      .map((r) => r.id)
    expect(order).toEqual(sorted)
  })

  it('every entry of the backlog is deleted at D with swept_height null until its own sweep block', async () => {
    for (const r of due()) {
      const swept = (w.sweeps.get(D) ?? []).includes(r.id) ? D : D + 1
      for (const h of [D, D + 1]) {
        const a = expectOk(await getAt(fx, `/v5/accreditation/get/${r.id}`, h)).accreditation
        expect({ id: r.id, h, d: a.deleted_height, s: a.swept_height }).toEqual({
          id: r.id,
          h,
          d: String(D),
          s: h >= swept ? String(swept) : null,
        })
      }
    }
  })

  it('List Changes holds 1,000 sweep items at D and 202 at the next block, none for the 202 at D', async () => {
    // the sweep event also changes the deposit that lists the entry, which is an item of its own entity (P6)
    const at = async (h: number) =>
      (await blockItems(fx, h)).filter(
        (i) => i.event?.type === 'expire_accreditation' && i.entity_type === 'ACCREDITATION'
      )
    expect((await at(D)).length).toBe(1000)
    expect((await at(D + 1)).length).toBe(202)
    expect((await at(D + 2)).length).toBe(0)
  })

  it('a swept entry leaves its participation list at its sweep block, an entry waiting for the sweep is still listed', async () => {
    const first = (w.sweeps.get(D + 1) ?? [])[0]
    const r = w.ac.get(first) as any
    const st = w.stateOf(r, D)
    const key = `vs_id=${st.vs_id}&schema_id=${st.schema_id}&role=${st.role}`
    expect(
      expectOk(await getAt(fx, `/v5/trust-deposit/participation?${key}`, D)).participation_trust_deposit
        .accreditation_ids
    ).toContain(first)
    const after = await getAt(fx, `/v5/trust-deposit/participation?${key}`, D + 1)
    if (after.status === 200) expect(after.json.participation_trust_deposit.accreditation_ids).not.toContain(first)
  })

  it('the entries added at D by the genesis hold the full state, and the model of them is complete', async () => {
    expect(added.length).toBeGreaterThanOrEqual(1200)
    for (const r of added.slice(0, 50)) {
      const st = w.stateOf(r, D + 1)
      const j = await joinsAt(fx, D + 1, [st.schema_id])
      expectLike(
        expectOk(await getAt(fx, `/v5/accreditation/get/${r.id}`, D + 1)).accreditation,
        acJson(w, r, D + 1, j),
        `${r.id}`
      )
    }
  })
})

function parseKey(t: string): number {
  return Date.parse(t.replace(/(\.\d+)?Z$/, 'Z'))
}

describe('R15 the skipped sweep', () => {
  const syn = syntheticNamed('skipped')
  if (!syn) {
    it.skip('needs the synthetic skipped-sweep fixture', () => {})
    return
  }
  const w = new World(syn.files.map((f) => loadChain(f)))
  let fx: Fx
  const skipped = (): any[] => [...w.ac.values()].filter((r) => r.end?.skipped)
  beforeAll(async () => {
    fx = await openFiles(syn.name, syn.files, 'syns', w)
    await alive(fx, '/v5/trust-deposit/participations')
  }, 600_000)
  afterAll(() => close(fx))

  it('exactly one entry is skipped; the model has it ended at D with no sweep', () => {
    expect(skipped().length).toBe(1)
    expect(skipped()[0].end.swept).toBeNull()
  })

  it('the entry is deleted at D, swept_height stays null, its id stays in the participation list for good', async () => {
    const r = skipped()[0]
    const e = r.end
    const st = w.stateOf(r, e.height)
    for (const h of [e.height, w.lastHeight]) {
      const a = expectOk(await getAt(fx, `/v5/accreditation/get/${r.id}`, h)).accreditation
      expect([a.deleted, a.deleted_height, a.end_reason, a.swept_height, a.deleted_at]).toEqual([
        true,
        String(e.height),
        'EXPIRED',
        null,
        st.effective_until,
      ])
      const d = expectOk(
        await getAt(
          fx,
          `/v5/trust-deposit/participation?vs_id=${st.vs_id}&schema_id=${st.schema_id}&role=${st.role}`,
          h
        )
      ).participation_trust_deposit
      expect(d.accreditation_ids).toContain(r.id)
      if (st.role === 'ECOSYSTEM')
        expect(
          expectOk(await getAt(fx, `/v5/credential-schema/get/${st.schema_id}`, h)).schema.root_accreditation_ids
        ).toContain(r.id)
    }
  })
})
