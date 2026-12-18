import type { MetricRef, Trx } from '../types'

export interface MetricTouch {
  kind: string
  id: string
}

// What a block-end step sees once the block's metric rows are in the log
export interface BlockEnd {
  trx: Trx
  height: number
  timeNs: bigint
  // the keys the block wrote through the writer
  written: MetricRef[]
  // entities with an event that left no net change, by the writer and by the set path
  touches: MetricTouch[]
  // a log row was written at `height` by the writer or the set path
  wrote: boolean
  flags: ReadonlySet<string>
}

export type BlockEndStep = (end: BlockEnd) => Promise<void>

const steps = new Map<string, BlockEndStep>()

// Steps run in registration order, after the log rows of the block; a name registers once
export function registerBlockEnd(name: string, step: BlockEndStep): void {
  steps.set(name, step)
}

export const blockEndSteps = (): BlockEndStep[] => [...steps.values()]

interface SetWrites {
  height: number
  wrote: boolean
  touches: Map<string, MetricTouch>
}

const setWrites = new WeakMap<object, SetWrites>()

// The set path reports what it wrote at `height` on the transaction, for the block-end steps of that block
export function recordSetWrite(trx: Trx, height: number, wrote: boolean, zero: MetricTouch[]): void {
  let held = setWrites.get(trx)
  if (!held || held.height !== height) {
    held = { height, wrote: false, touches: new Map() }
    setWrites.set(trx, held)
  }
  if (wrote) held.wrote = true
  for (const t of zero) held.touches.set(`${t.kind}/${t.id}`, t)
}

export function takeSetWrites(trx: Trx, height: number): { wrote: boolean; touches: MetricTouch[] } {
  const held = setWrites.get(trx)
  setWrites.delete(trx)
  if (!held || held.height !== height) return { wrote: false, touches: [] }
  return { wrote: held.wrote, touches: [...held.touches.values()] }
}
