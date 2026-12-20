// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// A world that advances block by block over a running API, and a follower that mirrors Resolve through the stream
import type { Api } from '../m1b/_harness'
import type { WsClient } from '../m1b/_ws'
import { advance, type BlockInput, type EventSpec, type State, type Timeline } from './_contract'
import { at, CHANGES, DIDS, get, post, RESOLVE } from './_http'
import { baseline, clone, DID, ev, snapshot, svc, T, timeline, withNonEcsProbe } from './_world'

export const TXH = (n: number): string => n.toString(16).toUpperCase().padStart(64, '0')
export const EVT = (module: string, type: string, attrs: Record<string, string> = {}, n = 1): EventSpec => ({
  module,
  type,
  txHash: TXH(n),
  attrs,
})

// Follows one world over a running API
export class Chain {
  height: number
  state: State
  constructor(
    readonly api: Api,
    state: State,
    height: number
  ) {
    this.state = state
    this.height = height
  }
  async step(mut: ((s: State) => void) | null = null, block: Partial<BlockInput> = {}): Promise<number> {
    if (mut) mut(this.state)
    this.height += 1
    await advance(this.api, snapshot(this.height, clone(this.state), block.events ?? [], block.fetches ?? []))
    return this.height
  }
}

export interface Step {
  mut: ((s: State) => void) | null
  block: Partial<BlockInput>
}

// Six blocks after a base at 90: A breaks, idles, heals, B rotates, A gains a credential, A loses its DID Document
export const BASE_HEIGHT = 90
export const baseState = (): State => baseline()
export const STEPS: Step[] = [
  {
    mut: (s) => {
      ev(s, DID.a).credentials[0].proof.ok = false
    },
    block: { events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 11)], fetches: [DID.a] },
  },
  { mut: null, block: {} },
  {
    mut: (s) => {
      ev(s, DID.a).credentials[0].proof.ok = true
    },
    block: { events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 13)], fetches: [DID.a] },
  },
  {
    mut: (s) => {
      svc(s, '3').vids = [
        { vid: DID.b, acquiredHeight: 10, replacedHeight: 94, transitionUntil: T(400) },
        { vid: 'did:web:b2.test', acquiredHeight: 94, replacedHeight: null, transitionUntil: null },
      ]
      const copy = structuredClone(ev(s, DID.b))
      copy.did = 'did:web:b2.test'
      copy.keys = ['did:web:b2.test#k1']
      s.evaluations.push(copy)
    },
    block: {
      events: [EVT('vs', 'rotate_verifiable_identifier', { vs_id: '3', former: DID.b, vid: 'did:web:b2.test' }, 14)],
      fetches: ['did:web:b2.test'],
    },
  },
  {
    mut: (s) => void withNonEcsProbe(s),
    block: { events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 15)], fetches: [DID.a] },
  },
  {
    mut: (s) =>
      void Object.assign(ev(s, DID.a), { didDocumentFetchedAtBlock: null, didDocumentError: 'UNREACHABLE', keys: [] }),
    block: { events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 16)], fetches: [DID.a] },
  },
]

// The timeline of the base plus the first `n` steps (heights 91..)
export function timelineUpTo(n: number): Timeline {
  let state = baseState()
  const snaps = [snapshot(BASE_HEIGHT, clone(state))]
  for (let i = 0; i < n; i++) {
    const step = STEPS[i]
    if (step.mut) step.mut(state)
    snaps.push(snapshot(BASE_HEIGHT + 1 + i, clone(state), step.block.events ?? [], step.block.fetches ?? []))
    state = clone(state)
  }
  return timeline(snaps, { head: BASE_HEIGHT + n })
}

// The Chain positioned after the first `n` steps
export function chainAfter(api: Api, n: number): Chain {
  const state = baseState()
  for (let i = 0; i < n; i++) STEPS[i].mut?.(state)
  return new Chain(api, state, BASE_HEIGHT + n)
}

export async function playRest(chain: Chain, from: number): Promise<void> {
  for (let i = from; i < STEPS.length; i++) await chain.step(STEPS[i].mut, STEPS[i].block)
}

export const SELECTOR = { dids: [DID.a, DID.b, 'did:web:b2.test'], includeIssuers: true }
export const QUERY_CHANNELS = ['trust', 'credentials', 'identifiers']

const strip = (b: any): any => {
  const { evaluatedAtBlock: _a, evaluatedAtTime: _t, ...rest } = b
  return rest
}

// The non-normative follower: a mirror of Resolve results fed by List Indexed DIDs, Resolve at B-1 and the stream
export class Follower {
  mirror = new Map<string, any>()
  constructor(private readonly api: Api) {}

  private async resolve(did: string, vsId: string, h: number): Promise<any> {
    const res = await post(this.api, RESOLVE, { did, vsId, credentialClaims: true }, at(h))
    if (res.status !== 200) throw new Error(`resolve ${did} ${vsId} at ${h}: ${res.status} ${res.text}`)
    return strip(res.json)
  }

  async bootstrap(atBlock: number): Promise<void> {
    const q = `dids=${SELECTOR.dids.join(',')}`
    const list = await get(this.api, `${DIDS}?${q}`, at(atBlock))
    if (list.status !== 200) throw new Error(`dids at ${atBlock}: ${list.status} ${list.text}`)
    for (const d of list.json.dids) this.mirror.set(`${d.did}|${d.vsId}`, await this.resolve(d.did, d.vsId, atBlock))
  }

  // Applies a block message or a List Changes block entry
  async apply(entry: { block: string; changes: any[] }): Promise<void> {
    const signal = entry.changes.filter((c) => c.trust || c.credentials || c.identifiers)
    if (signal.length === 0) return
    const h = Number(entry.block)
    const keys = new Set([...this.mirror.keys(), ...signal.map((c) => `${c.did}|${c.vsId}`)])
    for (const k of keys) {
      const [did, vsId] = k.split('|')
      const r = await this.resolve(did, vsId, h)
      this.mirror.set(k, r)
    }
  }

  async catchUp(fromBlock: number, limit = 2): Promise<number> {
    let from: string | null = String(fromBlock)
    let last = fromBlock - 1
    while (from !== null) {
      const res = await post(this.api, CHANGES, { fromBlock: from, ...SELECTOR, channels: QUERY_CHANNELS, limit })
      if (res.status !== 200) throw new Error(`changes from ${from}: ${res.status} ${res.text}`)
      for (const b of res.json.blocks) {
        await this.apply(b)
        last = Number(b.block)
      }
      from = res.json.nextFromBlock
    }
    return last
  }

  // The resume pattern: subscribe again and buffer, catch up with List Changes from the block after the last one
  // seen, apply the buffered block messages the catch-up did not reach. `play` makes the chain produce the blocks that
  // arrive while the follower is away; `expected` is how many block messages the socket then holds.
  async resume(
    ws: WsClient,
    body: Record<string, unknown>,
    lastSeen: number,
    play: () => Promise<void>,
    expected: number
  ): Promise<void> {
    ws.send({ action: 'subscribe', ...body })
    const subscribed: any = await ws.until((m) => m.type === 'subscribed')
    await play()
    const reached = await this.catchUp(lastSeen + 1, 2)
    const buffered = (await ws.blocks(expected)).filter((m: any) => Number(m.block) >= Number(subscribed.block))
    for (const m of buffered) if (Number(m.block) > reached) await this.apply(m)
  }

  // Resolve of every pair at the tip, to compare with the mirror
  async tip(h: number): Promise<Map<string, any>> {
    const q = `dids=${SELECTOR.dids.join(',')}`
    const list = await get(this.api, `${DIDS}?${q}`, at(h))
    const out = new Map<string, any>()
    for (const d of list.json.dids) out.set(`${d.did}|${d.vsId}`, await this.resolve(d.did, d.vsId, h))
    return out
  }
}
