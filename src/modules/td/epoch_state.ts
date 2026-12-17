import type { Db, Trx } from '../../core/types'
import { toNs, toRowNumber } from '../../core/types'
import { decimalOf, scaledOf } from './decimal'

export const EPOCH_STATE_TABLE = 'td_epoch_state'

export type EpochStateKind = 'GENESIS' | 'CLOSE'

// The td singletons that change without an item of their own: the peg, the gas price of the epoch in progress,
// `epoch_origin` and `last_closed_epoch`. One row per block that sets them: the initial height of each segment (from its
// genesis) and each block that closes epochs; the value at a block is the row with the highest height at or below it.
export interface EpochState {
  height: number
  // the block time, the genesis time for a genesis row: the instant from which the value stands
  timeNs: bigint
  kind: EpochStateKind
  peg: string
  gas: string
  // whole seconds
  epochOrigin: bigint
  // the chain's last closed epoch, null while none is closed
  lastClosedEpoch: number | null
  // the epoch whose close set the peg, null for a genesis value
  pegEpoch: number | null
  // the block that set the peg and its time
  pegHeight: number
  pegTimeNs: bigint
}

type Row = Record<string, unknown>

const numberOrNull = (v: unknown): number | null => (v === null || v === undefined ? null : toRowNumber(v as string))

const fromRow = (r: Row): EpochState => ({
  height: toRowNumber(r.height as string),
  timeNs: toNs(r.time_ns as string),
  kind: r.kind as EpochStateKind,
  peg: decimalOf(scaledOf(String(r.peg))),
  gas: decimalOf(scaledOf(String(r.gas))),
  epochOrigin: BigInt(r.epoch_origin as string),
  lastClosedEpoch: numberOrNull(r.last_closed_epoch),
  pegEpoch: numberOrNull(r.peg_epoch),
  pegHeight: toRowNumber(r.peg_height as string),
  pegTimeNs: toNs(r.peg_time_ns as string),
})

// The row of a block, replaced when the block already has one: several closes in a block leave the last one
export async function setEpochState(trx: Trx, state: EpochState): Promise<void> {
  const row = {
    height: String(state.height),
    time_ns: state.timeNs.toString(),
    kind: state.kind,
    peg: state.peg,
    gas: state.gas,
    epoch_origin: state.epochOrigin.toString(),
    last_closed_epoch: state.lastClosedEpoch === null ? null : String(state.lastClosedEpoch),
    peg_epoch: state.pegEpoch === null ? null : String(state.pegEpoch),
    peg_height: String(state.pegHeight),
    peg_time_ns: state.pegTimeNs.toString(),
  }
  await trx(EPOCH_STATE_TABLE).insert(row).onConflict('height').merge()
}

// The state in force after the block `height`
export async function epochStateAt(db: Db, height: number): Promise<EpochState | null> {
  const row = (await db(EPOCH_STATE_TABLE).where('height', '<=', String(height)).orderBy('height', 'desc').first()) as
    | Row
    | undefined
  return row ? fromRow(row) : null
}

// The first genesis row: the earliest time the state is known, for the lower bound of an instant
export async function firstEpochState(db: Db): Promise<EpochState | null> {
  const row = (await db(EPOCH_STATE_TABLE).orderBy('height', 'asc').first()) as Row | undefined
  return row ? fromRow(row) : null
}

// The peg in force after the block `height`: the state's, else the genesis parameter, which the peg equals until an epoch
// closes; null when the chain has no td parameters yet
export async function pegInForce(db: Db, height: number): Promise<string | null> {
  const state = await epochStateAt(db, height)
  if (state) return state.peg
  const row = (await db('module_params_td_v')
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .first('tu_peg_value_genesis')) as Row | undefined
  return row ? String(row.tu_peg_value_genesis) : null
}

// The same values (the peg's epoch is not one): a restart whose export agrees with the state in force sets no new row
export const sameEpochState = (a: EpochState, b: EpochState): boolean =>
  scaledOf(a.peg) === scaledOf(b.peg) &&
  scaledOf(a.gas) === scaledOf(b.gas) &&
  a.epochOrigin === b.epochOrigin &&
  a.lastClosedEpoch === b.lastClosedEpoch

// The epoch the next close is for: the one after the last closed, 0 while none is
export const nextEpochOf = (state: Pick<EpochState, 'lastClosedEpoch'>): number =>
  state.lastClosedEpoch === null ? 0 : state.lastClosedEpoch + 1
