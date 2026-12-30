import { readApiState } from '../../api/framework/state'
import { historyCompleteAt } from '../../core/genesis/kind'
import { blockTimeNs } from '../../core/store/block_time'
import type { Db } from '../../core/types'
import type { EvalContext } from '../eval/types'
import { ecsInForce } from '../whitelist'
import type { StatePoint } from './loader'
import { SqlStateReader } from './reader'

export { didKeysOf } from './did_keys'
export type { StatePoint } from './loader'
export { type DepositSummaryRow, type ParticipationSummaryRow, SqlStateReader } from './reader'

export interface StatePointOptions {
  // the block is being applied, above the processed height (the resolver's own phase): reads never use current versions
  beyondProcessed?: boolean
}

// The point of a block: it must be processed, and inside an indexed segment. `head` only when it is the last processed
// block and none is being applied.
export async function statePointAt(db: Db, height?: number, options: StatePointOptions = {}): Promise<StatePoint> {
  const state = await readApiState(db)
  const at = height ?? state.processedHeight
  if (state.segments.length === 0 || at < state.segments[0].initialHeight)
    throw new RangeError(`block ${at} is below the initial height of the earliest indexed segment`)
  if (at > state.processedHeight && !options.beyondProcessed)
    throw new RangeError(`block ${at} is above the last processed block ${state.processedHeight}`)
  const timeNs = await blockTimeNs(db, at)
  if (timeNs === null) throw new RangeError(`block ${at} is not indexed`)
  return {
    height: at,
    timeNs,
    head:
      !options.beyondProcessed && at === state.processedHeight && state.chainAppliedHeight === state.processedHeight,
  }
}

// What the evaluation is asked for at a point: the indexed VPR, the history flag, the whitelist version in force
export async function evalContextAt(db: Db, point: StatePoint): Promise<EvalContext> {
  const state = await readApiState(db)
  const ecs = await ecsInForce(db, point.height)
  // `vpr_id` is null while the first commit records its stream: the first segment holds both values already
  const first = state.vprId === null ? state.segments[0] : undefined
  return {
    vprId: state.vprId ?? first?.vprId ?? '',
    height: point.height,
    time: point.timeNs,
    ecsWhitelist: ecs.ids,
    historyComplete: first ? historyCompleteAt(first.kind) : state.historyComplete,
  }
}

// The reader and the context of one request at a block
export async function openState(
  db: Db,
  height?: number,
  options: StatePointOptions = {}
): Promise<{ reader: SqlStateReader; context: EvalContext; point: StatePoint }> {
  const point = await statePointAt(db, height, options)
  return { reader: new SqlStateReader(db, point), context: await evalContextAt(db, point), point }
}
