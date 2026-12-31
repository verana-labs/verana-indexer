import { listEpochPayouts, listValidatorPayouts } from '../../api/distribution/payouts'
import { defineRoute, enumParser, param, parseUint64, parseUint64OrZero } from '../../api/framework'
import { KEY_PARSERS } from '../../api/indexer/entity_keys'
import { paramsRoute } from '../_params/params_route'
import { PAYOUT_STATUSES } from './epoch_payout'
import { DS_PARAMS, DS_PARAMS_ENTITY } from './params'

export default [
  paramsRoute({
    path: '/v5/distribution/params',
    response: 'DsParams',
    entity: DS_PARAMS_ENTITY,
    params: DS_PARAMS,
  }),
  defineRoute({
    path: '/v5/distribution/epochs',
    response: 'EpochPayout',
    pagination: 'id',
    params: [param('payout_status', enumParser(PAYOUT_STATUSES))],
    handler: listEpochPayouts,
  }),
  defineRoute({
    path: '/v5/distribution/validator-payouts',
    response: 'ValidatorPayout',
    pagination: 'id',
    params: [
      param('validator', KEY_PARSERS.VALIDATOR),
      param('corporation_id', parseUint64),
      param('min_epoch', parseUint64OrZero),
      param('max_epoch', parseUint64OrZero),
    ],
    handler: listValidatorPayouts,
  }),
]
