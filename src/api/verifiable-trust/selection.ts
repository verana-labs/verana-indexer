// The DIDs a selector follows at one block: `dids` united with `vsAccounts`, intersected with `corporationId`, the
// one-hop validator extension, `schemaIds` added, then `includeIssuers`
import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { compareIds, pairKey } from '../../resolver/eval/util'
import type { PairRef } from '../../resolver/stream'
import { pairsOfDid, pairsOfEntry } from '../../resolver/stream'
import type { Selector, VtView } from './types'

export type { Selector } from './types'

// The account as stored: lower case bech32 of the decoded bytes
export function normaliseAccount(text: string): string {
  try {
    return toBech32('verana', fromBech32(text).data)
  } catch {
    return text.toLowerCase()
  }
}

const byPair = (a: PairRef, b: PairRef): number =>
  compareIds(a.vsId, b.vsId) || (a.did < b.did ? -1 : a.did > b.did ? 1 : 0)

export class Selection {
  constructor(
    // every indexed DID
    readonly all: boolean,
    private readonly found: Map<string, PairRef>
  ) {}

  has(p: PairRef): boolean {
    return this.all || this.found.has(pairKey(p))
  }

  // only for a selection that is not `all`
  pairs(): PairRef[] {
    return [...this.found.values()].sort(byPair)
  }
}

type Bag = Map<string, PairRef>
const add = (bag: Bag, ps: PairRef[]): void => {
  for (const p of ps) bag.set(pairKey(p), p)
}

async function pairsOfEntries(view: VtView, vsIds: Iterable<string>): Promise<PairRef[]> {
  return (await Promise.all([...new Set(vsIds)].map((v) => pairsOfEntry(view, v)))).flat()
}

// The pairs of the entries and of the entries one hop below them
async function withHop(view: VtView, vsIds: string[]): Promise<PairRef[]> {
  const below = vsIds.length === 0 ? [] : await view.sel.childEntries(vsIds)
  return pairsOfEntries(view, [...vsIds, ...below])
}

async function ofDids(view: VtView, dids: string[]): Promise<PairRef[]> {
  const direct = (await Promise.all(dids.map((d) => pairsOfDid(view, d)))).flat()
  // the one hop starts at the entries a DID matches, not at the last holder of one that matches none
  const matched = new Set((await Promise.all(dids.map((d) => view.resolver.cx.entriesOf(d)))).flat().map((e) => e.vsId))
  const below = matched.size === 0 ? [] : await view.sel.childEntries([...matched])
  return [...direct, ...(await pairsOfEntries(view, below))]
}

async function ofAccounts(prev: VtView | null, cur: VtView, accounts: string[]): Promise<PairRef[]> {
  const norm = [...new Set(accounts.map(normaliseAccount))]
  if (norm.length === 0) return []
  const entries = new Set(await cur.sel.entriesOfAccounts(norm))
  if (prev) for (const e of await prev.sel.entriesOfAccounts(norm)) entries.add(e)
  // the identifiers and the one-hop extension, at the block and at the block before
  const out = await withHop(cur, [...entries])
  if (prev) out.push(...(await withHop(prev, [...entries])))
  return out
}

async function ofCorporation(view: VtView, corporationId: string): Promise<PairRef[]> {
  return withHop(view, await view.reads.entriesOfCorporation(corporationId))
}

// The current identifier of every entry whose own evaluation holds a result it presents itself of one of the schemas
const ofSchemas = (view: VtView, schemaIds: Set<string>): Promise<PairRef[]> =>
  view.sel.presentingEntries([...schemaIds])

// R(d) of every root, at each of the views
async function issuersOf(views: VtView[], roots: PairRef[]): Promise<PairRef[]> {
  const out: PairRef[] = []
  for (const view of views) {
    const seen = new Set<string>()
    const stack = [...roots]
    while (stack.length) {
      const p = stack.pop() as PairRef
      const k = pairKey(p)
      if (seen.has(k)) continue
      seen.add(k)
      out.push(p)
      stack.push(...(await view.resolver.ev.pair(p)).edges)
    }
  }
  return out
}

// `prev` is the block before `cur`, null for a snapshot (List Indexed DIDs): vsAccounts, schemaIds and includeIssuers
// then read the snapshot block only
export async function select(prev: VtView | null, cur: VtView, s: Selector): Promise<Selection> {
  const unionGiven = s.dids !== undefined || s.vsAccounts !== undefined
  const bag: Bag = new Map()
  let all = false
  if (unionGiven) {
    const u: Bag = new Map()
    if (s.dids !== undefined) {
      add(u, await ofDids(cur, s.dids))
      if (prev) add(u, await ofDids(prev, s.dids))
    }
    if (s.vsAccounts !== undefined) add(u, await ofAccounts(prev, cur, s.vsAccounts))
    if (s.corporationId !== undefined) {
      const c: Bag = new Map()
      add(c, await ofCorporation(cur, s.corporationId))
      if (prev) add(c, await ofCorporation(prev, s.corporationId))
      for (const k of [...u.keys()]) if (!c.has(k)) u.delete(k)
    }
    for (const [k, p] of u) bag.set(k, p)
  } else if (s.corporationId !== undefined) {
    add(bag, await ofCorporation(cur, s.corporationId))
    if (prev) add(bag, await ofCorporation(prev, s.corporationId))
  } else if (s.schemaIds === undefined) all = true
  if (!all && s.schemaIds !== undefined && s.schemaIds.length > 0) {
    const ids = new Set(s.schemaIds)
    add(bag, await ofSchemas(cur, ids))
    if (prev) add(bag, await ofSchemas(prev, ids))
  }
  if (!all && s.includeIssuers === true && bag.size > 0) {
    add(bag, await issuersOf(prev ? [prev, cur] : [cur], [...bag.values()]))
  }
  return new Selection(all, bag)
}
