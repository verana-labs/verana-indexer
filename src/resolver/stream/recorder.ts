// The change envelopes of one block (spec: Resolver Change Stream): a channel is set for a pair when a source of it occurs
// at the block and its content at the end of the block differs from its content at the end of the block before.
// Independent of any subscription: the stored bits are filtered at read.
import { lastHolder } from '../eval/matching'
import { compareIds, pairKey } from '../eval/util'
import { expandRecord } from './render'
import {
  ACCREDITATION_ENTRY,
  CORPORATION,
  DEPOSIT,
  DIGEST,
  digestOf,
  ECOSYSTEM,
  EXCLUSION,
  eventKey,
  GENESIS_EVENTS,
  IDENTIFIER,
  isId,
  PARTICIPATION,
  RESOLVER,
  SERVICE,
  STATISTICS,
} from './sources'
import type {
  Bit,
  BlockRecord,
  BlockSources,
  CorporationEnvelope,
  GenesisSource,
  PairEnvelope,
  PairRef,
  ServiceTerms,
  StatMembers,
  StoredTrigger,
  StreamEvent,
  StreamView,
  Trigger,
} from './types'

type Json = Record<string, unknown>

// Canonical text of a value, for comparing contents
export function stable(v: unknown): string {
  return JSON.stringify(v, (_k, x) => {
    if (typeof x === 'bigint') return x.toString()
    if (x && typeof x === 'object' && !Array.isArray(x)) {
      return Object.fromEntries(Object.entries(x as Json).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
    }
    return x
  })
}

const same = (a: unknown, b: unknown): boolean => stable(a ?? null) === stable(b ?? null)
const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0)
// The texts of the items of a list whose order is no content
const unordered = (v: unknown): string[] | null => (Array.isArray(v) ? v.map(stable).sort(cmp) : null)
// Content that is a list, or lists by name: null when there is nothing in it, as for a pair that does not exist
const orNone = (content: unknown): unknown => {
  const lists = (Array.isArray(content) ? [content] : Object.values(content as Json)) as unknown[][]
  return lists.some((l) => l.length > 0) ? content : null
}

// The matches of a DID at the view's block, one per entry
const matchesOf = (view: StreamView, did: string) => view.resolver.cx.entriesOf(did)

// The pairs of a DID at the block: one per entry it matches; a DID that matches none keeps the pair of the last entry
// that held it
export async function pairsOfDid(view: StreamView, did: string): Promise<PairRef[]> {
  const matches = await matchesOf(view, did)
  if (matches.length > 0) return matches.map((e) => ({ did, vsId: e.vsId }))
  const last = lastHolder(await view.resolver.cx.rows(did))
  return last ? [{ did, vsId: last.vsId }] : []
}

// The pair is one Resolve evaluates at the block: its entry matches the DID, or the DID matches none and the entry held
// it last
export async function isPair(view: StreamView, p: PairRef): Promise<boolean> {
  return (await pairsOfDid(view, p.did)).some((x) => x.vsId === p.vsId)
}

// The identifiers an entry has at the block: the current one and the former ones in their window
export async function pairsOfEntry(view: StreamView, vsId: string): Promise<PairRef[]> {
  const vids = await view.reads.vidsOf(vsId)
  const found = await Promise.all(
    vids.map(async (did) => ((await matchesOf(view, did)).some((e) => e.vsId === vsId) ? did : null))
  )
  return found.filter((d): d is string => d !== null).map((did) => ({ did, vsId }))
}

// Every pair of the entry at the block: those of the identifiers it has, and those of the former ones that match no entry
// and kept its pair
async function allPairsOfEntry(view: StreamView, vsId: string): Promise<PairRef[]> {
  const refs = (await view.reads.vidsOf(vsId)).map((did) => ({ did, vsId }))
  const held = await Promise.all(refs.map((p) => isPair(view, p)))
  return refs.filter((_, i) => held[i])
}

export async function pairsOfCorporation(view: StreamView, corporationId: string): Promise<PairRef[]> {
  const entries = await view.reads.entriesOfCorporation(corporationId)
  return (await Promise.all(entries.map((vs) => pairsOfEntry(view, vs)))).flat()
}

class Sources {
  readonly pairs = new Map<string, { ref: PairRef; bits: Map<Bit, Set<number>> }>()
  readonly corps = new Map<string, Map<'corporation' | 'corporationDeposit', Set<number>>>()

  pair(ref: PairRef, bit: Bit, idx: number): void {
    const key = pairKey(ref)
    let e = this.pairs.get(key)
    if (!e) {
      e = { ref, bits: new Map() }
      this.pairs.set(key, e)
    }
    let s = e.bits.get(bit)
    if (!s) {
      s = new Set()
      e.bits.set(bit, s)
    }
    s.add(idx)
  }

  corp(id: string, bit: 'corporation' | 'corporationDeposit', idx: number): void {
    let m = this.corps.get(id)
    if (!m) {
      m = new Map()
      this.corps.set(id, m)
    }
    let s = m.get(bit)
    if (!s) {
      s = new Set()
      m.set(bit, s)
    }
    s.add(idx)
  }
}

interface Subjects {
  vs: Set<string>
  corp: Set<string>
  eco: Set<string>
}

type ResolveBody = Json | null

// Pairs compared at once; the Resolve bodies of a chunk are dropped before the next one
const RESOLVE_CHUNK = 128

class Recorder {
  private readonly triggers: StoredTrigger[]
  // the index of the first event trigger: the genesis trigger comes before it
  private readonly eventBase: number
  private readonly src = new Sources()
  private readonly bodies = new Map<StreamView, Map<string, Promise<ResolveBody>>>()

  constructor(
    private readonly prev: StreamView | null,
    private readonly cur: StreamView,
    private readonly block: BlockSources
  ) {
    // the genesis items come first, then the events in processing order, then the fetches
    const genesis: StoredTrigger[] = block.genesis
      ? [{ kind: 'GENESIS', event: null, txHash: null, did: null, idx: 0, bits: [] }]
      : []
    const events = block.events.map(
      (e, i): StoredTrigger => ({
        kind: 'EVENT',
        event: { module: e.module, type: e.type },
        txHash: e.txHash,
        did: null,
        idx: genesis.length + i,
        bits: [],
      })
    )
    const fetched = this.fetches.map(
      (did, i): StoredTrigger => ({
        kind: 'FETCH',
        event: null,
        txHash: null,
        did,
        idx: genesis.length + events.length + i,
        bits: [],
      })
    )
    this.triggers = [...genesis, ...events, ...fetched]
    this.eventBase = genesis.length
  }

  private get fetches(): string[] {
    return [...new Set(this.block.fetches)].sort(cmp)
  }

  // contents -------------------------------------------------------------------------------------------------------------

  // Resolve with `evidence` for the pair at the view's block, `match` null when the DID no longer matches the entry
  private body(view: StreamView | null, p: PairRef): Promise<ResolveBody> {
    if (view === null) return Promise.resolve(null)
    let m = this.bodies.get(view)
    if (!m) {
      m = new Map()
      this.bodies.set(view, m)
    }
    const key = pairKey(p)
    let r = m.get(key)
    if (!r) {
      r = view.resolver
        .resolve({ did: p.did, vsId: p.vsId, evidence: true })
        .then((o) => (o.kind === 'ok' ? o.body : null))
      m.set(key, r)
    }
    return r
  }

  private async ownerOf(view: StreamView | null, vsId: string): Promise<string | null> {
    if (view === null) return null
    return (await view.resolver.cx.entry(vsId))?.corporationId ?? null
  }

  private trustOf(b: ResolveBody): Json | null {
    if (!b) return null
    const out: Json = {
      trusted: b.trusted,
      expiresAtTime: b.expiresAtTime,
      failure: b.failure,
      vsId: b.vsId,
      corporationId: b.corporationId,
    }
    if (b.match !== undefined) out.match = b.match
    if (b.transitionUntil !== undefined) out.transitionUntil = b.transitionUntil
    return out
  }

  // The Linked VPs as Resolve derives them at T, with both forms of the credential set
  private async linkedVps(view: StreamView, p: PairRef) {
    const pe = await view.resolver.ev.pair(p)
    const material = pe.local.material
    if (!material) return []
    const digests = new Map(material.credentials.map((c) => [c.key, c.digestSri]))
    return view.resolver
      .presentationsJson(pe)
      .map((x, i) => ({
        entry: `${x.serviceId}\u0000${x.endpoint}`,
        signed: x.signatureValid === true,
        byDigest: [...new Set(material.presentations[i].credentialKeys.map((k) => digests.get(k) ?? k))].sort(cmp),
        byId: [...material.presentations[i].credentialIds].sort((a, b) => cmp(a ?? '', b ?? '')),
        notYetValid: x.notYetValid,
        verificationMethods: x.verificationMethods,
      }))
      .sort((a, b) => cmp(a.entry, b.entry))
  }

  // The stored records of the VTJSCs as `vtjscs` selects them, on an Ecosystem DID
  private async records(view: StreamView, p: PairRef): Promise<unknown[]> {
    const evidence = ((await this.body(view, p))?.evidence ?? null) as Json | null
    return (evidence?.vtjscs as unknown[] | undefined) ?? []
  }

  // The credential sets compare by `digestSri` only when the entry is signed at the end of both blocks
  private async presentationsChanged(prev: StreamView | null, cur: StreamView | null, p: PairRef): Promise<boolean> {
    const before = prev ? await this.linkedVps(prev, p) : []
    const after = cur ? await this.linkedVps(cur, p) : []
    if (before.length !== after.length) return true
    const changed = after.some((b, i) => {
      const a = before[i]
      const bySri = a.signed && b.signed
      return !same(
        [a.entry, bySri ? a.byDigest : a.byId, a.notYetValid, a.verificationMethods],
        [b.entry, bySri ? b.byDigest : b.byId, b.notYetValid, b.verificationMethods]
      )
    })
    if (changed) return true
    return !same(prev ? await this.records(prev, p) : [], cur ? await this.records(cur, p) : [])
  }

  // The service entries, every verification method of the DID Document and those listed under `assertionMethod`
  private async servicesContent(view: StreamView | null, p: PairRef): Promise<unknown> {
    if (view === null) return null
    const m = await view.reader.material(p.did)
    const evidence = ((await this.body(view, p))?.evidence ?? null) as Json | null
    return orNone({
      services: unordered(m?.services ?? []),
      methods: m ? await view.reads.verificationMethods(p.did) : [],
      assertionMethods: (evidence?.verificationMethods as unknown[] | undefined) ?? [],
    })
  }

  // sources ----------------------------------------------------------------------------------------------------------------

  private async accreditationVs(id: string): Promise<string | null> {
    return (await this.cur.reads.accreditationVs(id)) ?? (this.prev ? await this.prev.reads.accreditationVs(id) : null)
  }

  private async subjects(ev: StreamEvent): Promise<Subjects> {
    const a = ev.attrs
    const vs = new Set<string>()
    const corp = new Set<string>()
    const eco = new Set<string>()
    for (const k of ['vs_id', 'issuer_vs_id', 'verifier_vs_id']) if (isId(a[k])) vs.add(a[k])
    for (const v of ev.vsIds ?? []) vs.add(v)
    if (isId(a.corporation_id)) corp.add(a.corporation_id)
    for (const c of ev.corporationIds ?? []) corp.add(c)
    if (isId(a.ecosystem_id)) eco.add(a.ecosystem_id)
    for (const k of ['accreditation_id', 'issuer_accreditation_id', 'verifier_accreditation_id']) {
      if (!isId(a[k])) continue
      const v = await this.accreditationVs(a[k])
      if (v) vs.add(v)
    }
    if (isId(a.schema_id)) {
      const s =
        (await this.cur.reader.schema(a.schema_id)) ?? (this.prev ? await this.prev.reader.schema(a.schema_id) : null)
      if (s) eco.add(s.ecosystemId)
    }
    return { vs, corp, eco }
  }

  private async ecosystemOwners(ids: Iterable<string>): Promise<Set<string>> {
    const out = new Set<string>()
    for (const id of ids) {
      for (const view of [this.cur, this.prev]) {
        const e = view ? await view.reader.ecosystem(id) : null
        if (e) out.add(e.vsId)
      }
    }
    return out
  }

  // The pairs of the DIDs that identify an ecosystem as an identifier of the entry it moved from, within the window of
  // the move
  private async movedPairs(ecosystemIds: Iterable<string>): Promise<PairRef[]> {
    const { cur, prev } = this
    const out: PairRef[] = []
    // a window can end at the block itself
    for (const view of prev ? [cur, prev] : [cur]) {
      for (const id of ecosystemIds) {
        for (const move of (await view.reader.ecosystem(id))?.moves ?? []) {
          if (move.transitionUntil === null || view.time >= move.transitionUntil) continue
          for (const did of await view.reads.vidsOf(move.formerVsId)) {
            if ((await view.reader.ecosystemsOf(did)).includes(id)) out.push(...(await pairsOfDid(view, did)))
          }
        }
      }
    }
    return out
  }

  private async currentPair(vsId: string): Promise<PairRef | null> {
    const e = await this.cur.resolver.cx.entry(vsId)
    return e ? { did: e.currentVid, vsId } : null
  }

  // The pairs of the entry that can have an envelope at the block: those it has, and those that departed at the block
  private async envelopePairs(vsId: string): Promise<PairRef[]> {
    const refs = (await this.cur.reads.vidsOf(vsId)).map((did) => ({ did, vsId }))
    const kept = await Promise.all(refs.map(async (p) => (await isPair(this.cur, p)) || (await this.departed(p))))
    return refs.filter((_, i) => kept[i])
  }

  // the pairs of the entries at the block; a genesis also reaches the pairs the block before had
  private async entryPairs(vsIds: Iterable<string>, bits: Bit[], idx: number, both = false): Promise<void> {
    for (const vs of vsIds) {
      const pairs = await this.envelopePairs(vs)
      if (both && this.prev) pairs.push(...(await allPairsOfEntry(this.prev, vs)))
      for (const p of pairs) for (const b of bits) this.src.pair(p, b, idx)
    }
  }

  private async eventSources(ev: StreamEvent, idx: number): Promise<void> {
    const a = ev.attrs
    const digest = digestOf(ev)
    await this.route(new Set([eventKey(ev)]), await this.subjects(ev), idx, {
      vs: a.vs_id,
      accreditation: a.accreditation_id,
      identifiers: [a.vid, a.former],
      digests: digest ? [digest] : [],
    })
  }

  // The items of a genesis are a source of the channels an event of the same entity would be a source of; the content
  // compared keeps those that changed
  private async genesisSources(items: readonly GenesisSource[], idx: number): Promise<void> {
    for (const g of items) {
      const keys = GENESIS_EVENTS[g.entityType]
      if (!keys) continue
      const subj: Subjects = { vs: new Set(g.vsIds), corp: new Set(g.corporationIds), eco: new Set(g.ecosystemIds) }
      await this.route(keys, subj, idx, { identifiers: [], digests: g.digests }, true)
    }
  }

  // The sources of one event, or of the items of a genesis (`genesis`), by the source sets of the trigger tables
  private async route(
    keys: ReadonlySet<string>,
    subj: Subjects,
    idx: number,
    named: { vs?: string; accreditation?: string; identifiers: (string | undefined)[]; digests: readonly string[] },
    genesis = false
  ): Promise<void> {
    const { cur } = this
    const has = (set: ReadonlySet<string>): boolean => [...keys].some((k) => set.has(k))
    const reevaluate: Bit[] = ['trust', 'credentials']

    if (has(IDENTIFIER)) {
      if (genesis) await this.entryPairs(subj.vs, ['identifiers'], idx, true)
      const vs = isId(named.vs) ? named.vs : [...subj.vs][0]
      // a restart can give an entry a string that another entry holds or held last
      const strings =
        genesis && this.prev
          ? (await Promise.all([...subj.vs].map((id) => cur.reads.vidsOf(id)))).flat()
          : named.identifiers
      for (const did of strings) {
        if (!did) continue
        if (vs && !genesis) this.src.pair({ did, vsId: vs }, 'identifiers', idx)
        for (const p of await pairsOfDid(cur, did)) this.src.pair(p, 'identifiers', idx)
        // the pair a DID had at the block before and no longer has: the entry that held it last, when another entry takes the string
        if (this.prev) for (const p of await pairsOfDid(this.prev, did)) this.src.pair(p, 'identifiers', idx)
      }
    }

    if (has(RESOLVER)) await this.entryPairs(subj.vs, reevaluate, idx, genesis)

    // corporation: every pair of the entries it owns
    if (has(CORPORATION)) {
      for (const c of subj.corp) {
        this.src.corp(c, 'corporation', idx)
        await this.entryPairs(await cur.reads.entriesOfCorporation(c), reevaluate, idx)
      }
    }
    if (has(DEPOSIT) || has(CORPORATION)) {
      const owners = new Set(subj.corp)
      for (const vs of subj.vs) {
        const o = await this.ownerOf(cur, vs)
        if (o) owners.add(o)
      }
      if (has(DEPOSIT)) for (const c of owners) this.src.corp(c, 'corporationDeposit', idx)
    }

    // accreditations: the entry and, for an exclusion, the entries below
    if (has(ACCREDITATION_ENTRY) || has(PARTICIPATION) || has(EXCLUSION)) {
      const entries = new Set<string>()
      // the entry named, or that of the accreditation named; the items also reach the validator's
      if (has(ACCREDITATION_ENTRY) || has(PARTICIPATION)) {
        const own = isId(named.accreditation) ? await this.accreditationVs(named.accreditation) : null
        for (const vs of isId(named.vs) ? [named.vs] : own ? [own] : subj.vs) entries.add(vs)
      }
      if (has(EXCLUSION)) {
        for (const c of subj.corp) for (const vs of await cur.reads.entriesOfCorporation(c)) entries.add(vs)
        for (const vs of await cur.reads.descendants([...subj.vs], [...subj.corp])) entries.add(vs)
      }
      await this.entryPairs(entries, ['accreditations', ...reevaluate], idx, genesis)
    }
    if (has(DEPOSIT) || has(PARTICIPATION)) await this.entryPairs(subj.vs, ['accreditationsDeposit'], idx, genesis)

    if (has(ECOSYSTEM)) {
      const owners = await this.ecosystemOwners(subj.eco)
      const held = subj.vs.size > 0 ? new Set(await this.ecosystemEntryIds()) : new Set<string>()
      for (const vs of subj.vs) if (held.has(vs)) owners.add(vs)
      await this.entryPairs(owners, ['ecosystems'], idx, genesis)
      for (const p of await this.movedPairs(subj.eco)) this.src.pair(p, 'ecosystems', idx)
    }

    if (has(STATISTICS)) {
      const entries = new Set(subj.vs)
      for (const c of subj.corp) {
        const vs = await cur.reads.corporationVsId(c)
        if (vs) entries.add(vs)
      }
      for (const vs of await this.ecosystemOwners(subj.eco)) entries.add(vs)
      for (const vs of entries) {
        const p = await this.currentPair(vs)
        if (p) this.src.pair(p, 'statistics', idx)
      }
    }

    if (has(SERVICE)) {
      for (const vs of subj.vs) {
        const p = await this.currentPair(vs)
        if (p) this.src.pair(p, 'service', idx)
      }
    }

    if (has(DIGEST)) {
      for (const d of named.digests) {
        for (const did of await cur.reads.digestDids(d))
          for (const p of await pairsOfDid(cur, did)) for (const b of reevaluate) this.src.pair(p, b, idx)
      }
    }
  }

  private ecosystemEntriesMemo: Promise<string[]> | null = null
  private ecosystemEntryIds(): Promise<string[]> {
    if (!this.ecosystemEntriesMemo) {
      this.ecosystemEntriesMemo = (async () => {
        const out = new Set(await this.cur.reads.ecosystemEntries())
        if (this.prev) for (const vs of await this.prev.reads.ecosystemEntries()) out.add(vs)
        return [...out]
      })()
    }
    return this.ecosystemEntriesMemo
  }

  private async fetchSources(): Promise<void> {
    const fetches = this.fetches
    const base = this.eventBase + this.block.events.length
    if (fetches.length === 0) return
    for (const [i, did] of fetches.entries()) {
      const pairs = [...(await pairsOfDid(this.cur, did)), ...(this.prev ? await pairsOfDid(this.prev, did) : [])]
      for (const p of pairs) {
        for (const b of ['trust', 'credentials', 'presentations', 'services'] as Bit[]) this.src.pair(p, b, base + i)
      }
    }
    // a fetch of anyone's material that changes a VTJSC record an Ecosystem DID presents
    for (const [ecosystemId, idxs] of await this.recordFetches(fetches)) {
      for (const p of await this.ecosystemPairs(ecosystemId))
        for (const i of idxs) this.src.pair(p, 'presentations', base + i)
    }
  }

  // The pairs of the DIDs that identify the ecosystem at the block
  private async ecosystemPairs(ecosystemId: string): Promise<PairRef[]> {
    const out: PairRef[] = []
    for (const vs of await this.ecosystemOwners([ecosystemId])) out.push(...(await pairsOfEntry(this.cur, vs)))
    out.push(...(await this.movedPairs([ecosystemId])))
    return out
  }

  // Per ecosystem whose schema a VTJSC record named before or after it changed at the block, the positions of the fetches
  // that changed it: those whose material references the record, and that of the DID of the ecosystem it named, which reads
  // its records again. Read from the stored records, so that a replayed block gives the same
  private async recordFetches(fetches: readonly string[]): Promise<Map<string, Set<number>>> {
    const { cur, prev } = this
    const out = new Map<string, Set<number>>()
    const changes = await cur.reads.vtjscChanges()
    if (changes.length === 0) return out
    const references = await Promise.all(
      fetches.map(async (did) => {
        const m = await cur.reader.material(did)
        // the VTJSC of a credential that is not yet valid is read too
        const early = (m?.presentations ?? []).flatMap((p) => p.notYetValid)
        return new Set([...(m?.credentials ?? []), ...early].map((c) => c.vtjscUrl))
      })
    )
    for (const change of changes) {
      const ecosystemOf = async (id: string | null): Promise<string | null> => {
        if (id === null) return null
        const schema = (await cur.reader.schema(id)) ?? (prev ? await prev.reader.schema(id) : null)
        return schema?.ecosystemId ?? null
      }
      const former = await ecosystemOf(change.before)
      const named = new Set([former, await ecosystemOf(change.after)].filter((id): id is string => id !== null))
      const owner = former === null ? null : (await cur.reader.ecosystem(former))?.vsId
      const identifier = owner ? (await cur.resolver.cx.entry(owner))?.currentVid : undefined
      for (const ecosystemId of named) {
        for (const [i, did] of fetches.entries()) {
          if (!references[i].has(change.url) && did !== identifier) continue
          const idxs = out.get(ecosystemId) ?? new Set<number>()
          idxs.add(i)
          out.set(ecosystemId, idxs)
        }
      }
    }
    return out
  }

  // contents compared ---------------------------------------------------------------------------------------------------------

  // `departed`: the DID matches other entries at the block and no longer its own, which it matched at the block before.
  // The pair exists at the end of the block for this one envelope, with `match` null.
  private async pairBits(p: PairRef, sources: Map<Bit, Set<number>>, departed: boolean): Promise<Map<Bit, unknown>> {
    const { prev, cur } = this
    const out = new Map<Bit, unknown>()
    const compare = async (bit: Bit, content: (v: StreamView | null) => Promise<unknown>): Promise<boolean> => {
      if (!sources.has(bit)) return false
      return !same(await content(prev), await content(cur))
    }
    const exists = async (v: StreamView | null) => v !== null && ((departed && v === cur) || (await isPair(v, p)))
    const gated = (f: (v: StreamView) => Promise<unknown>) => async (v: StreamView | null) =>
      v !== null && (await exists(v)) ? orNone(await f(v)) : null

    if (sources.has('trust') || sources.has('credentials') || sources.has('identifiers')) {
      const body = await this.body(cur, p)
      // a pair that did not exist at the block before has empty content there
      const before = (await exists(prev)) ? await this.body(prev, p) : null
      if (body && sources.has('trust') && !same(this.trustOf(before), this.trustOf(body))) {
        out.set('trust', this.trustPayload(body, p))
      }
      if (sources.has('credentials') && !same(unordered(before?.credentials ?? []), unordered(body?.credentials ?? [])))
        out.set('credentials', true)
      const ids = (b: ResolveBody) => (b ? (b.evidence as Json).identifiers : null)
      if (sources.has('identifiers') && !same(ids(before), ids(body))) out.set('identifiers', true)
    }
    const held = async (v: StreamView | null) => ((await exists(v)) ? v : null)
    if (sources.has('presentations') && (await this.presentationsChanged(await held(prev), await held(cur), p)))
      out.set('presentations', true)
    if (await compare('services', async (v) => this.servicesContent(await held(v), p))) out.set('services', true)
    for (const dep of [false, true]) {
      const bit: Bit = dep ? 'accreditationsDeposit' : 'accreditations'
      if (
        await compare(
          bit,
          gated((v) => v.reads.accreditations(p.vsId, dep))
        )
      )
        out.set(bit, true)
    }
    if (
      await compare(
        'ecosystems',
        gated(async (v) => v.reads.ecosystems(await v.reader.ecosystemsOf(p.did)))
      )
    )
      out.set('ecosystems', true)

    // the entry's own content, whatever its identifier; the current identifier's envelope only
    if (sources.has('statistics')) {
      const change = statisticsChange(await this.stats(prev, p.vsId), await this.stats(cur, p.vsId))
      if (change) out.set('statistics', change)
    }
    if (sources.has('service')) {
      const before = await this.terms(prev, p.vsId)
      const after = await this.terms(cur, p.vsId)
      if (after && !same(before, after)) out.set('service', after)
    }
    return out
  }

  private trustPayload(b: Json, p: PairRef): Json {
    const out: Json = {
      trusted: b.trusted,
      evaluatedAtTime: b.evaluatedAtTime,
      evaluatedAtBlock: b.evaluatedAtBlock,
      expiresAtTime: b.expiresAtTime,
      failure: b.failure,
      vsId: p.vsId,
      corporationId: b.corporationId,
    }
    if (b.match !== undefined) out.match = b.match
    if (b.transitionUntil !== undefined) out.transitionUntil = b.transitionUntil
    return out
  }

  private stats(v: StreamView | null, vsId: string): Promise<StatMembers | null> {
    return v ? v.reads.statistics(vsId) : Promise.resolve(null)
  }

  private async terms(v: StreamView | null, vsId: string): Promise<Json | null> {
    const t: ServiceTerms | null = v ? await v.reads.service(vsId) : null
    if (!t) return null
    return {
      vsAccount: t.vsAccount,
      msgTypes: t.msgTypes,
      period: t.period === null ? null : `${t.period}s`,
      spendLimit: t.spendLimit,
      feeSpendLimit: t.feeSpendLimit,
    }
  }

  private triggersFor(sources: Map<Bit, Set<number>>, set: Set<Bit>): StoredTrigger[] {
    const by = new Map<number, Set<Bit>>()
    for (const [bit, idxs] of sources) {
      if (!set.has(bit)) continue
      for (const i of idxs) {
        let s = by.get(i)
        if (!s) {
          s = new Set()
          by.set(i, s)
        }
        s.add(bit)
      }
    }
    return [...by.entries()].sort(([a], [b]) => a - b).map(([i, bits]) => ({ ...this.triggers[i], bits: [...bits] }))
  }

  // The pairs of a corporation that a read does not expand its bits to: their DID does not match their entry at the block
  private async unmatchedPairs(corporationId: string): Promise<PairRef[]> {
    const { cur } = this
    const out: PairRef[] = []
    for (const vs of await cur.reads.entriesOfCorporation(corporationId))
      for (const p of await this.envelopePairs(vs))
        if (!(await matchesOf(cur, p.did)).some((e) => e.vsId === vs)) out.push(p)
    return out
  }

  // the pair was one at the block before, and the DID matches other entries now but not the entry
  private async departed(p: PairRef): Promise<boolean> {
    if (this.prev === null || (await matchesOf(this.cur, p.did)).length === 0) return false
    return isPair(this.prev, p)
  }

  // The match of a departed pair changes at the block: what Resolve derives for it is compared whenever it is named
  private withResolved(bits: Map<Bit, Set<number>>): Map<Bit, Set<number>> {
    const out = new Map(bits)
    const named = bits.get('identifiers')
    if (named)
      for (const bit of ['trust', 'credentials'] as const) out.set(bit, new Set([...named, ...(bits.get(bit) ?? [])]))
    return out
  }

  async run(): Promise<BlockRecord> {
    if (this.block.genesis) await this.genesisSources(this.block.genesis, 0)
    for (const [i, ev] of this.block.events.entries()) await this.eventSources(ev, this.eventBase + i)
    await this.fetchSources()

    const pairs: PairEnvelope[] = []
    // a pair whose DID matches other entries but not its own gets an envelope at this block only; after it, those
    // entries carry the change
    const entries: { ref: PairRef; bits: Map<Bit, Set<number>>; departed: boolean }[] = []
    for (const e of this.src.pairs.values()) {
      if (await isPair(this.cur, e.ref)) entries.push({ ...e, departed: false })
      else if (await this.departed(e.ref)) entries.push({ ...e, bits: this.withResolved(e.bits), departed: true })
    }
    const results: Map<Bit, unknown>[] = []
    for (let at = 0; at < entries.length; at += RESOLVE_CHUNK) {
      const part = entries.slice(at, at + RESOLVE_CHUNK)
      results.push(...(await Promise.all(part.map((e) => this.pairBits(e.ref, e.bits, e.departed)))))
      // a pair's bodies are read only by its own comparison
      this.bodies.clear()
    }
    for (const [i, e] of entries.entries()) {
      const bits = results[i]
      if (bits.size === 0) continue
      pairs.push({
        ...e.ref,
        bits: Object.fromEntries(bits),
        triggers: this.triggersFor(e.bits, new Set(bits.keys())),
      })
    }
    pairs.sort((a, b) => compareIds(a.vsId, b.vsId) || cmp(a.did, b.did))

    const corporations: CorporationEnvelope[] = []
    for (const [corporationId, bits] of [...this.src.corps].sort(([a], [b]) => compareIds(a, b))) {
      for (const [bit, idxs] of bits) {
        const dep = bit === 'corporationDeposit'
        const before = this.prev ? await this.prev.reads.corporation(corporationId, dep) : null
        const after = await this.cur.reads.corporation(corporationId, dep)
        if (same(before, after)) continue
        const triggers = [...idxs].sort((a, b) => a - b).map((i) => ({ ...this.triggers[i], bits: [bit] }))
        corporations.push({ corporationId, bit, triggers })
      }
    }
    return { pairs: await expandRecord({ pairs, corporations }, (c) => this.unmatchedPairs(c)), corporations }
  }
}

export async function recordBlock(prev: StreamView | null, cur: StreamView, block: BlockSources): Promise<BlockRecord> {
  return new Recorder(prev, cur, block).run()
}

const counters = (a: { issued: number; verified: number } | undefined, b: { issued: number; verified: number }) =>
  !a || a.issued !== b.issued || a.verified !== b.verified

// The members that changed, totals at the end of the block; null when none did
export function statisticsChange(prev: StatMembers | null, cur: StatMembers | null): Json | null {
  if (!cur) return null
  const out: Json = {}
  let any = false
  if (counters(prev?.service, cur.service)) {
    out.service = { ...cur.service }
    any = true
  }
  const changed = (
    before: Map<string, { issued: number; verified: number }> | undefined,
    after: Map<string, { issued: number; verified: number }>
  ) =>
    [...after]
      .filter(([id, c]) => counters(before?.get(id), c))
      .sort(([a], [b]) => compareIds(a, b))
      .map(([id, c]) => ({ id, issued: c.issued, verified: c.verified }))
  out.accreditations = changed(prev?.accreditations, cur.accreditations)
  out.ecosystems = changed(prev?.ecosystems, cur.ecosystems)
  out.credentialSchemas = changed(prev?.credentialSchemas, cur.credentialSchemas)
  out.participations = [...cur.participations]
    .filter(([k, p]) => prev?.participations.get(k)?.tu !== p.tu)
    .map(([, p]) => ({ schemaId: p.schemaId, role: p.role, tu: p.tu }))
    .sort((a, b) => compareIds(a.schemaId, b.schemaId) || cmp(a.role, b.role))
  if (cur.corporation && (!prev?.corporation || prev.corporation.tu !== cur.corporation.tu)) {
    out.corporation = { ...cur.corporation }
    any = true
  }
  for (const k of ['accreditations', 'ecosystems', 'credentialSchemas', 'participations']) {
    if ((out[k] as unknown[]).length > 0) any = true
  }
  return any ? out : null
}

export type { Trigger }
