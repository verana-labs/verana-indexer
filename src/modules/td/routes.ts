import { defineRoute, enumParser, param, parseBoolean, parseUint64, stringParser } from '../../api/framework'
import { getParticipationDeposit } from '../../api/trust-deposit/get'
import { participationHistory } from '../../api/trust-deposit/history'
import { KEY_PARAMS } from '../../api/trust-deposit/key'
import { listParticipationDeposits } from '../../api/trust-deposit/list'
import { paramsRoute } from '../_params/params_route'
import { ACCREDITATION_ROLES } from '../ac/roles'
import { TD_PARAMS, TD_PARAMS_ENTITY } from './params'

// Trust, ledger and action parameters belong to later versions; TD-QRY-4 lists only `for_corporation_id` and
// TD-QRY-6 none, so the framework answers the others as unknown
const TRUST = ['trust_data', 'trust_sections', 'trust_service_types', 'for_corporation_id']

export default [
  paramsRoute({
    path: '/v5/trust-deposit/params',
    response: 'TdParams',
    entity: TD_PARAMS_ENTITY,
    params: TD_PARAMS,
    beside: ['pending_tu_decay_rate'],
  }),
  defineRoute({
    path: '/v5/trust-deposit/participation',
    response: 'GetParticipationTrustDepositResponse',
    params: KEY_PARAMS,
    later: ['for_corporation_id'],
    handler: getParticipationDeposit,
  }),
  defineRoute({
    path: '/v5/trust-deposit/participations',
    response: 'ListParticipationTrustDepositsResponse',
    pagination: 'id',
    params: [
      param('corporation_id', parseUint64),
      param('vs_id', parseUint64),
      param('vid', stringParser(2048)),
      param('schema_id', parseUint64),
      param('ecosystem_id', parseUint64),
      param('role', enumParser(ACCREDITATION_ROLES)),
      param('has_accreditations', parseBoolean),
      param('include_deleted', parseBoolean),
    ],
    later: ['barred', 'excluded', 'min_tu', 'max_tu', ...TRUST],
    handler: listParticipationDeposits,
  }),
  defineRoute({
    path: '/v5/trust-deposit/participation-history',
    response: 'HistoryEnvelope',
    pagination: 'id',
    params: KEY_PARAMS,
    handler: participationHistory,
  }),
]
