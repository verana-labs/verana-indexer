import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { isValidAsset } from '../../modules/xr/assets'
import { ApiError, type Body, badRequest, notFound, type RouteCtx, responseTimeNs } from '../framework'
import { ratesAt } from './read'

const MAX_BITS = 256

const none = (price: string): Body => ({ price, xr_id: null, rate: null, rate_scale: null, expires: null })

// Steps of L4663-4670: a zero amount, then the asset strings, identical assets, and the rate of the pair
export async function getPrice(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  const amount = p.amount as bigint
  if (amount === BigInt(0)) return none('0')

  const isType = (v: unknown): v is 'COIN' | 'FIAT' => v === 'COIN' || v === 'FIAT'
  if (!isType(p.base_asset_type)) throw badRequest('base_asset_type is not a known value')
  if (!isType(p.quote_asset_type)) throw badRequest('quote_asset_type is not a known value')
  const types = [p.base_asset_type, p.quote_asset_type]
  const assets = [p.base_asset, p.quote_asset] as string[]
  if (!isValidAsset(types[0], assets[0])) throw badRequest(`base_asset is not a valid ${types[0]} asset`)
  if (!isValidAsset(types[1], assets[1])) throw badRequest(`quote_asset is not a valid ${types[1]} asset`)
  if (types[0] === types[1] && assets[0] === assets[1]) return none(amount.toString())

  const row = await ratesAt(ctx)
    .where({
      'v.base_asset_type': types[0],
      'v.base_asset': assets[0],
      'v.quote_asset_type': types[1],
      'v.quote_asset': assets[1],
    })
    .select('v.*')
    .first()
  if (!row) throw notFound('no exchange rate for the pair')
  const expires = BigInt(row.expires as string)
  if (row.state !== true) throw new ApiError(410, 'the exchange rate is disabled')
  if (expires <= (await responseTimeNs(ctx))) throw new ApiError(410, 'the exchange rate has expired')

  const product = amount * BigInt(row.rate as string)
  if (product.toString(2).length > MAX_BITS) throw badRequest('the price overflows 256 bits')
  return {
    price: (product / BigInt(10) ** BigInt(row.rate_scale as number)).toString(),
    xr_id: encodeInt64(row.entry_id as string),
    rate: String(row.rate),
    rate_scale: Number(row.rate_scale),
    expires: encodeTimeNs(expires, 'seconds'),
  }
}
