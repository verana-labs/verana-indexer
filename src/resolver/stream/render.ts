// The envelope a block stores and the one a subscription receives: the stored bits of a pair, filtered by the channels
// subscribed (one code path for the stream and for List Changes)
import { compareIds, pairKey } from '../eval/util'
import {
  type Bit,
  type BlockRecord,
  CHANNELS,
  type Channel,
  DEPOSIT_BIT,
  type PairEnvelope,
  type PairRef,
  type StoredTrigger,
  type Trigger,
} from './types'

export type Subscribed = Partial<Record<Channel, true | { includeDepositChanges?: boolean }>>

export interface WireEnvelope {
  did: string
  vsId: string
  triggers: Trigger[]
  [channel: string]: unknown
}

// Channels whose set value carries its payload
const INLINE: ReadonlySet<Channel> = new Set(['trust', 'statistics', 'service'])

const mergeTriggers = (a: StoredTrigger[], b: StoredTrigger[]): StoredTrigger[] => {
  const by = new Map<number, StoredTrigger>()
  for (const t of [...a, ...b]) {
    const known = by.get(t.idx)
    by.set(t.idx, known ? { ...known, bits: [...new Set([...known.bits, ...t.bits])] } : t)
  }
  return [...by.values()].sort((x, y) => x.idx - y.idx)
}

// The pairs of a block with the corporation-wide bits expanded to every pair of the corporation
export async function expandRecord(
  record: BlockRecord,
  pairsOf: (corporationId: string) => Promise<PairRef[]>
): Promise<PairEnvelope[]> {
  const by = new Map<string, PairEnvelope>(record.pairs.map((p) => [pairKey(p), { ...p, bits: { ...p.bits } }]))
  for (const c of record.corporations) {
    for (const p of await pairsOf(c.corporationId)) {
      const key = pairKey(p)
      const e = by.get(key) ?? { did: p.did, vsId: p.vsId, bits: {}, triggers: [] }
      e.bits[c.bit] = true
      e.triggers = mergeTriggers(e.triggers, c.triggers)
      by.set(key, e)
    }
  }
  return [...by.values()].sort((a, b) => compareIds(a.vsId, b.vsId) || (a.did < b.did ? -1 : a.did > b.did ? 1 : 0))
}

// The channels of a subscription that a stored pair sets, each with the bits that set it
export function setChannels(env: PairEnvelope, channels: Subscribed): Map<Channel, Bit[]> {
  const out = new Map<Channel, Bit[]>()
  for (const c of CHANNELS) {
    const opt = channels[c]
    if (opt === undefined) continue
    const bits: Bit[] = []
    if (env.bits[c] !== undefined) bits.push(c)
    const dep = DEPOSIT_BIT[c]
    if (dep && typeof opt === 'object' && opt.includeDepositChanges === true && env.bits[dep] !== undefined)
      bits.push(dep)
    if (bits.length > 0) out.set(c, bits)
  }
  return out
}

// Every stored bit a subscription can see
export function bitsOf(channels: Subscribed): Bit[] {
  const out = new Set<Bit>()
  for (const c of CHANNELS) {
    const opt = channels[c]
    if (opt === undefined) continue
    out.add(c)
    const dep = DEPOSIT_BIT[c]
    if (dep && typeof opt === 'object' && opt.includeDepositChanges === true) out.add(dep)
  }
  return [...out]
}

// A statistics or service value on a former identifier is `false`: only the current identifier's envelope carries it
export function renderEnvelope(env: PairEnvelope, channels: Subscribed): WireEnvelope | null {
  const set = setChannels(env, channels)
  if (set.size === 0) return null
  const active = new Set<Bit>([...set.values()].flat())
  const out: WireEnvelope = {
    did: env.did,
    vsId: env.vsId,
    triggers: env.triggers
      .filter((t) => t.bits.some((b) => active.has(b)))
      .map((t) => ({ kind: t.kind, event: t.event, txHash: t.txHash, did: t.did })),
  }
  for (const c of CHANNELS) {
    if (channels[c] === undefined) continue
    out[c] = INLINE.has(c) ? (set.has(c) ? env.bits[c] : false) : set.has(c)
  }
  return out
}
