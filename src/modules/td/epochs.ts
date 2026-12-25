import { writeEntity } from '../../core/activity/write_entity'
import type { Handler, SeedCtx } from '../../core/types'
import type { ModuleUnit } from '../_unit'
import { type Json, NS_PER_SECOND, text, wholeSecondsNs } from '../_values'
import { listIn } from '../co/seed'
import { closesOfBatch } from '../ds/pairing'
import { repriceFiat } from '../stats/m7_metrics'
import { assetTypeOf, timeOfSeconds } from '../xr/values'
import { closedEpoch, epochFields, stateAfterClose } from './closes'
import { decimalOf, scaledOf } from './decimal'
import { EPOCH } from './epoch'
import { type EpochState, epochStateAt, sameEpochState, setEpochState } from './epoch_state'
import { tdCloseEpochParams } from './params'
import { gasPriceNative } from './rounding'

// One td `close_epoch` is one Epoch row and item, then the state after it. The state at the block already holds the
// closes before it in the same block, so a catch-up block folds in event order.
const closeEpoch: Handler = async (ctx) => {
  const { height, timeNs } = ctx.block
  closesOfBatch(ctx.batch.events, ctx.log)
  const before = await epochStateAt(ctx.trx, height)
  if (before === null) throw new Error('td close_epoch: the epoch state of the segment is not seeded')
  const after = stateAfterClose(before, ctx.event, height, timeNs)
  const key = String(closedEpoch(ctx.event))
  const entry = await ctx.store.newEntry(ctx.trx, EPOCH, key)
  await writeEntity(ctx, EPOCH, entry, key, epochFields(ctx.event, height, timeNs))
  await setEpochState(ctx.trx, after)
  repriceFiat(ctx)
  await tdCloseEpochParams(ctx)
}

const present = (v: unknown): boolean => v !== null && v !== undefined && v !== ''

// The first usable exchange rate of the main fiat currency to `uvna`, the entry the node prices the first epoch with
function firstGenesisRate(appState: unknown, mainFiat: string, genesisTimeNs: bigint): { rate: string; scale: number } {
  const rates = listIn(appState, 'xr', 'exchange_rates')
    .filter(
      (r: Json) =>
        assetTypeOf(r.base_asset_type) === 'FIAT' &&
        text(r.base_asset) === mainFiat &&
        assetTypeOf(r.quote_asset_type) === 'COIN' &&
        text(r.quote_asset) === 'uvna'
    )
    .sort((a, b) => Number(BigInt(text(a.id)) - BigInt(text(b.id))))
  const [first] = rates
  const usable =
    first !== undefined && first.state === true && timeOfSeconds(first.expires) > wholeSecondsNs(genesisTimeNs)
  if (first === undefined || !usable)
    throw new Error('the first genesis has no usable exchange rate of the main fiat currency to uvna')
  return { rate: text(first.rate), scale: Number(first.rate_scale ?? 0) }
}

// The singleton state a genesis states: the exported values, or for a first genesis the peg of the params, the genesis
// time as the origin and the price at the first usable rate
export function genesisEpochState(appState: unknown, ctx: SeedCtx): EpochState {
  const td = ((appState as { td?: Json } | null | undefined)?.td ?? {}) as Json
  const params = (td.params ?? {}) as Json
  const { initialHeight, genesisTimeNs } = ctx.genesis
  let gas: string
  if (present(td.network_gas_price_native)) gas = decimalOf(scaledOf(td.network_gas_price_native))
  else {
    const { rate, scale } = firstGenesisRate(appState, text(params.main_fiat_currency), genesisTimeNs)
    gas = gasPriceNative(params.network_gas_price, rate, scale)
    if (scaledOf(gas) <= BigInt(0)) throw new Error('network_gas_price rounds to 0 at the genesis exchange rate')
  }
  const originNs = present(td.epoch_origin) ? timeOfSeconds(td.epoch_origin) : wholeSecondsNs(genesisTimeNs)
  return {
    height: initialHeight,
    timeNs: genesisTimeNs,
    kind: 'GENESIS',
    peg: decimalOf(scaledOf(present(td.tu_peg_value) ? td.tu_peg_value : params.tu_peg_value_genesis)),
    gas,
    epochOrigin: originNs / NS_PER_SECOND,
    lastClosedEpoch: present(td.last_closed_epoch) ? Number(td.last_closed_epoch) : null,
    pegEpoch: null,
    pegHeight: initialHeight,
    pegTimeNs: genesisTimeNs,
  }
}

// A first genesis sets the row at its initial height; an exported one only when its values differ from the state the
// index holds after the last block of the earlier chain. Exported epochs closed before it get no row.
export async function seedEpochState(appState: unknown, ctx: SeedCtx): Promise<void> {
  const state = genesisEpochState(appState, ctx)
  const held = await epochStateAt(ctx.trx, ctx.genesis.initialHeight - 1)
  if (held !== null && sameEpochState(held, state)) return
  await setEpochState(ctx.trx, state)
}

export const epochUnit: ModuleUnit = {
  handlers: { 'td/close_epoch': closeEpoch },
  seedEffects: seedEpochState,
}
