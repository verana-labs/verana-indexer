import { type Coin, type Db, toNs } from '../../core/types'
import { wholeSecondsNs } from '../_values'
import { isZeroDecimal } from './deposit'
import { pegInForce } from './epoch_state'
import { repayPrice, repayUnits } from './rounding'

type Row = Record<string, unknown>

// The rate entry that prices the main fiat currency in the native denom, as the node finds it: the first entry (lowest
// id) of base FIAT `main_fiat_currency` and quote COIN `uvna`, as of the block. It counts only while enabled and not
// expired; an entry expires when `expires` is at or before the block time in whole seconds.
export async function genesisRateAt(
  db: Db,
  height: number,
  timeNs: bigint
): Promise<{ rate: string; scale: number } | null> {
  const params = (await db('module_params_td_v')
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .first('main_fiat_currency')) as Row | undefined
  if (!params) return null
  const row = (await db('exchange_rate_v')
    .where('valid_from', '<=', String(height))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))
    .where({
      base_asset_type: 'FIAT',
      base_asset: params.main_fiat_currency as string,
      quote_asset_type: 'COIN',
      quote_asset: 'uvna',
    })
    .orderBy('entry_id', 'asc')
    .first('state', 'expires', 'rate', 'rate_scale')) as Row | undefined
  if (row?.state !== true) return null
  if (toNs(row.expires as string) <= wholeSecondsNs(timeNs)) return null
  return { rate: String(row.rate), scale: Number(row.rate_scale) }
}

export interface RepayInput {
  // the response block and its time
  height: number
  timeNs: bigint
  unrepaidSlash: unknown
  unrepaidFiat: unknown
  // a deleted deposit row has none
  deleted?: boolean
}

// `repay_amount` of a trust deposit or a participation deposit: unrepaid_fiat / P rounded up, as a Coin of `uvna`. Null
// without an unrepaid slash, on a deleted row, without a usable rate entry, or when P or the peg in force is zero (the
// genesis parameter before the first epoch state). A usable rate and an unrepaid slash of no fiat give `{uvna, "0"}`.
export async function repayAmountAt(db: Db, input: RepayInput): Promise<Coin | null> {
  if (input.deleted === true || isZeroDecimal(input.unrepaidSlash)) return null
  const rate = await genesisRateAt(db, input.height, input.timeNs)
  if (!rate) return null
  return repayCoin(repayPrice(rate.rate, rate.scale), await pegInForce(db, input.height), input)
}

// The amount once the price and the peg of the block are known; the rules of `repayAmountAt` apply
export function repayCoin(
  price: string | null,
  peg: string | null,
  input: Pick<RepayInput, 'unrepaidSlash' | 'unrepaidFiat' | 'deleted'>
): Coin | null {
  if (input.deleted === true || isZeroDecimal(input.unrepaidSlash)) return null
  if (price === null || peg === null || isZeroDecimal(peg)) return null
  const units = repayUnits(input.unrepaidFiat, price)
  return units === null ? null : { denom: 'uvna', amount: units.toString() }
}
