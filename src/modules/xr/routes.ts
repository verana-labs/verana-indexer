import { listAuthorizations } from '../../api/exchange-rate/authorizations'
import { getExchangeRate } from '../../api/exchange-rate/get'
import { exchangeRateHistory } from '../../api/exchange-rate/history'
import { listExchangeRates } from '../../api/exchange-rate/list'
import { getPrice } from '../../api/exchange-rate/price'
import {
  accountParser,
  defineRoute,
  enumParser,
  ParseError,
  type Parser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  stringParser,
} from '../../api/framework'
import { paramsRoute } from '../_params/params_route'
import { XR_PARAMS, XR_PARAMS_ENTITY } from './params'

const assetType = enumParser(['COIN', 'FIAT'] as const)
const asset = stringParser(256)

// A non-negative integer that fits the 256 bits of the node's integer
const amount: Parser<bigint> = (raw) => {
  if (!/^[0-9]+$/.test(raw)) throw new ParseError('must be a non-negative integer')
  const value = BigInt(raw)
  if (value.toString(2).length > 256) throw new ParseError('must fit 256 bits')
  return value
}

const pair = (required: boolean, type: Parser<string> = assetType) => [
  param('base_asset_type', type, { required }),
  param('base_asset', asset, { required }),
  param('quote_asset_type', type, { required }),
  param('quote_asset', asset, { required }),
]

// Get Price checks the types after its zero-amount step
const looseType: Parser<string> = (raw) => raw

export default [
  paramsRoute({
    path: '/v5/exchange-rate/params',
    response: 'XrParams',
    entity: XR_PARAMS_ENTITY,
    params: XR_PARAMS,
  }),
  defineRoute({
    path: '/v5/exchange-rate/get',
    response: 'GetExchangeRateResponse',
    params: [param('id', parseUint64), ...pair(false), param('state', parseBoolean), param('expires', parseTimestamp)],
    handler: getExchangeRate,
  }),
  defineRoute({
    path: '/v5/exchange-rate/list',
    response: 'ExchangeRate',
    pagination: 'id',
    params: [
      param('base_asset_type', assetType),
      param('base_asset', asset),
      param('quote_asset_type', assetType),
      param('quote_asset', asset),
      param('state', parseBoolean),
      param('expires', parseTimestamp),
      param('usable', parseBoolean),
    ],
    handler: listExchangeRates,
  }),
  defineRoute({
    path: '/v5/exchange-rate/price',
    response: 'GetPriceResponse',
    params: [...pair(true, looseType), param('amount', amount, { required: true })],
    handler: getPrice,
  }),
  defineRoute({
    path: '/v5/exchange-rate/authorizations',
    response: 'ExchangeRateAuthorization',
    pagination: 'id',
    params: [
      param('xr_id', parseUint64),
      param('feeder', accountParser('verana')),
      param('only_active', parseBoolean),
      param('include_deleted', parseBoolean),
    ],
    handler: listAuthorizations,
  }),
  defineRoute({
    path: '/v5/exchange-rate/history/{id}',
    response: 'HistoryEnvelope',
    pagination: 'id',
    params: [param('include_authorizations', parseBoolean)],
    handler: exchangeRateHistory,
  }),
]
