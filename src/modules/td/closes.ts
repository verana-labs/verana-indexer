import type { ChainEvent, Fields } from '../../core/types'
import { type EpochState, nextEpochOf } from './epoch_state'

const present = (v: string | undefined): string | null => (v === undefined || v === '' ? null : v)

// The epoch a td close names
export function closedEpoch(event: ChainEvent): number {
  const n = Number(event.attrs.epoch)
  if (!Number.isSafeInteger(n) || n < 0) throw new RangeError(`close_epoch: bad epoch ${event.attrs.epoch}`)
  return n
}

// The node closes epochs in sequence: a close names the epoch after the last closed one (0 when none)
export function checkCloseSequence(state: Pick<EpochState, 'lastClosedEpoch'>, event: ChainEvent): void {
  const expected = nextEpochOf(state)
  const got = closedEpoch(event)
  if (got !== expected) throw new RangeError(`close_epoch names epoch ${got}, the next one is ${expected}`)
}

// The stored fields of the Epoch row of a close, taken from the event and never recomputed. The optional attributes the
// node leaves out are null; `closed_height` and `closed_at` are the block's, shared by every close of the block.
export function epochFields(event: ChainEvent, height: number, timeNs: bigint): Fields {
  const a = event.attrs
  return {
    epoch: closedEpoch(event),
    closed_height: height,
    closed_at: timeNs,
    tu_peg_value: a.tu_peg_value,
    tu_decay_rate: a.tu_decay_rate,
    applied_tu_decay_rate: present(a.applied_tu_decay_rate),
    network_gas_price_native: a.network_gas_price_native,
    network_gas_price_native_target: present(a.network_gas_price_native_target),
    network_gas_price_error: present(a.network_gas_price_error),
    payout_error: present(a.payout_error),
  }
}

// The state after one close: the peg and the gas price of the event (an error leaves the ending price, which the event
// repeats), the epoch as the last closed one. `epoch_origin` does not change.
export function stateAfterClose(state: EpochState, event: ChainEvent, height: number, timeNs: bigint): EpochState {
  checkCloseSequence(state, event)
  return {
    ...state,
    height,
    timeNs,
    kind: 'CLOSE',
    peg: event.attrs.tu_peg_value,
    gas: event.attrs.network_gas_price_native,
    lastClosedEpoch: closedEpoch(event),
    pegEpoch: closedEpoch(event),
    pegHeight: height,
    pegTimeNs: timeNs,
  }
}
