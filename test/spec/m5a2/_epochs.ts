// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected gas price, epoch rows and peg values at a height or an instant, from the model
import { around, type Fx, secondsOf, spread, tdParamsAt } from './_fixture'
import type { EpochRow, World } from './_model'
import { D18, dec, decOut, NS, renderNs } from './_recording'

export const secs = (s: bigint): string => renderNs(s * NS)

// the heights where an epoch closes, the rates change or a segment starts, and their neighbours
export const keyHeights = (w: World, n = 40): number[] =>
  spread(
    around(w, [...w.epochs.map((e) => e.height), ...w.rate.heights, ...w.state.heights, ...w.segStarts]).filter(
      (h) => h >= w.firstHeight
    ),
    n
  )

export const closesByHeight = (w: World): Map<number, EpochRow[]> => {
  const m = new Map<number, EpochRow[]>()
  for (const e of w.epochs) m.set(e.height, [...(m.get(e.height) ?? []), e])
  return m
}

// the length of an epoch in seconds, a param
export async function lengthAt(fx: Fx, h: number): Promise<bigint> {
  return secondsOf((await tdParamsAt(fx, h)).params.epoch_length)
}

// Get Network Gas Price at a height
export async function gasJson(fx: Fx, h: number): Promise<Record<string, any>> {
  const st = fx.w.epochState(h)
  const epoch = st.lastClosed === null ? 0n : BigInt(st.lastClosed) + 1n
  const { params } = await tdParamsAt(fx, h)
  return {
    block_height: String(h),
    network_gas_price: params.network_gas_price,
    network_gas_price_native: decOut(st.gas),
    epoch: String(epoch),
    epoch_ends: secs(st.origin + (epoch + 1n) * (await lengthAt(fx, h))),
    max_gas_per_msg_type: params.max_gas_per_msg_type,
  }
}

// One row of List Epochs
export async function epochJson(fx: Fx, e: EpochRow): Promise<Record<string, any>> {
  const a = e.attrs
  const len = await lengthAt(fx, e.height)
  const start = fx.w.epochState(e.height).origin + BigInt(e.epoch) * len
  return {
    epoch: e.epoch,
    starts: secs(start),
    ends: secs(start + len),
    closed_height: String(e.height),
    closed_at: e.time,
    tu_peg_value: decOut(dec(a.tu_peg_value)),
    tu_decay_rate: decOut(dec(a.tu_decay_rate)),
    applied_tu_decay_rate: a.applied_tu_decay_rate === undefined ? null : decOut(dec(a.applied_tu_decay_rate)),
    network_gas_price_native: decOut(dec(a.network_gas_price_native)),
    network_gas_price_native_target:
      a.network_gas_price_native_target === undefined ? null : decOut(dec(a.network_gas_price_native_target)),
    network_gas_price_error: a.network_gas_price_error ?? null,
    payout_error: a.payout_error ?? null,
    // only present: the payout model of the distribution tests checks it
    payout_status: undefined,
  }
}

export interface PegSource {
  last: string | null
  height: number
  time: string
}

// At a restart genesis the exported peg may equal the previous one: the value is the same either way, and the
// epoch and block that set it are those of the last close or those of the genesis
export function pegSources(w: World, h: number): PegSource[] {
  const st = w.epochState(h)
  const out = [{ last: st.pegEpoch, height: st.updatedHeight, time: st.updatedAt }]
  const seg = [...w.segStarts].reverse().find((s) => s <= h) as number
  if (st.pegEpoch === null && seg > w.firstHeight && st.updatedHeight === seg) {
    const prev = w.epochState(seg - 1)
    if (prev.peg === st.peg) out.push({ last: prev.pegEpoch, height: prev.updatedHeight, time: prev.updatedAt })
  }
  return out
}

// Get TU Peg Value at an instant: the peg after the last block at or before it, the genesis state of the first block
// when none
export async function pegAt(fx: Fx, ns: bigint) {
  const w = fx.w
  const hb = w.lastBlockAtOrBefore(ns)
  const h = hb ?? w.firstHeight
  const st = w.epochState(h)
  const rate = (w.rate.at(h) as { rate: bigint }).rate
  const n = st.lastClosed === null ? 0n : BigInt(st.lastClosed) + 1n
  return {
    hb,
    peg: decOut(st.peg),
    next: decOut((st.peg * (D18 - rate)) / D18),
    nextEnds: secs(st.origin + (n + 1n) * (await lengthAt(fx, h))),
    sources: hb === null ? [{ last: null, height: st.updatedHeight, time: st.updatedAt }] : pegSources(w, h),
  }
}
