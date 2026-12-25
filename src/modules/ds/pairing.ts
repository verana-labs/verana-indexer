import { moduleOfEvent } from '../../core/apply/event_key'
import type { ChainEvent, Logger } from '../../core/types'
import type { PayoutStatus } from './epoch_payout'

// The events of one epoch in a block: the ds payout part, its validator payments, and the td close that follows
export interface EpochClose {
  epoch: string
  // ds `close_epoch`, null when the payout failed as a whole (the node discards its ds events)
  ds: ChainEvent | null
  // ds `pay_validator`, in emission order
  pays: ChainEvent[]
  // td `close_epoch`, null when the block holds only ds events of the epoch
  td: ChainEvent | null
}

const isEvent = (module: string, type: string) => (e: ChainEvent) => e.type === type && moduleOfEvent(e) === module

export const isDsClose = isEvent('ds', 'close_epoch')
export const isDsPay = isEvent('ds', 'pay_validator')
export const isTdClose = isEvent('td', 'close_epoch')

// Pairs the ds events of every epoch with its td `close_epoch` by the `epoch` attribute, never by position: several
// epochs close in one block when the chain catches up, as ds(n) td(n) ds(n+1) td(n+1). The result follows the order
// the epochs first appear in. A second ds or td close of one epoch is an error, since the node closes an epoch once.
export function pairEpochCloses(events: ChainEvent[]): EpochClose[] {
  const byEpoch = new Map<string, EpochClose>()
  const at = (epoch: string): EpochClose => {
    let close = byEpoch.get(epoch)
    if (!close) {
      close = { epoch, ds: null, pays: [], td: null }
      byEpoch.set(epoch, close)
    }
    return close
  }
  for (const e of events) {
    const kind = isDsClose(e) ? 'ds' : isDsPay(e) ? 'pay' : isTdClose(e) ? 'td' : null
    if (kind === null) continue
    const epoch = e.attrs.epoch
    if (epoch === undefined || !/^\d+$/.test(epoch)) throw new Error(`${e.type}: no epoch attribute`)
    const close = at(String(BigInt(epoch)))
    if (kind === 'pay') close.pays.push(e)
    else if (close[kind] !== null) throw new Error(`epoch ${epoch}: ${kind} close given twice`)
    else close[kind] = e
  }
  return [...byEpoch.values()]
}

export interface StatusOfClose {
  status: PayoutStatus
  // a td close with neither a ds close nor a payout_error: the node cannot produce it
  unreachable: boolean
}

// `PAID`: a ds close with `skipped` false; `SKIPPED`: with `skipped` true; `FAILED`: a td `payout_error` and no ds
// close. The three cases are the spec's: a td close with no ds close and no error is served as FAILED and flagged.
export function payoutStatus(ds: { skipped: boolean } | null, tdPayoutError: string | null): StatusOfClose {
  if (ds !== null) return { status: ds.skipped ? 'SKIPPED' : 'PAID', unreachable: false }
  const unreachable = tdPayoutError === null || tdPayoutError === ''
  return { status: 'FAILED', unreachable }
}

// True when every ds event of the epoch comes before its td close, as the node emits them
export const dsBeforeTd = (close: EpochClose): boolean => {
  if (close.td === null) return true
  const seqs = [close.ds, ...close.pays].filter((e): e is ChainEvent => e !== null).map((e) => e.seq)
  return seqs.every((s) => s < (close.td as ChainEvent).seq)
}

const pairedBatches = new WeakMap<ChainEvent[], Map<string, EpochClose>>()

// The closes of a batch by epoch, paired once per batch; the first call logs what the node cannot produce
export function closesOfBatch(events: ChainEvent[], log: Logger): Map<string, EpochClose> {
  const known = pairedBatches.get(events)
  if (known) return known
  const closes = new Map<string, EpochClose>()
  for (const close of pairEpochCloses(events)) {
    closes.set(close.epoch, close)
    if (close.td === null) continue
    if (!dsBeforeTd(close)) log.warn('ds event after the td close of its epoch', { epoch: close.epoch })
    const ds = close.ds === null ? null : { skipped: close.ds.attrs.skipped === 'true' }
    if (payoutStatus(ds, close.td.attrs.payout_error ?? null).unreachable)
      log.warn('td close_epoch with neither a ds close nor a payout_error', { epoch: close.epoch })
  }
  pairedBatches.set(events, closes)
  return closes
}
