import { FOR_CORPORATION } from '../../api/accreditation/actions'
import { parseExchangeId } from '../../api/exchange/records'
import {
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseDecimal,
  parseTimestamp,
  parseTxHash,
  parseUint64,
  stringParser,
} from '../../api/framework'
import { EXPAND, getBar, listBars } from '../../api/trust-deposit/bars'
import { getGasPrice, getTuPegValue, listEpochs } from '../../api/trust-deposit/epochs'
import { getParticipationDeposit } from '../../api/trust-deposit/get'
import { participationHistory } from '../../api/trust-deposit/history'
import { KEY_PARAMS } from '../../api/trust-deposit/key'
import { listParticipationDeposits } from '../../api/trust-deposit/list'
import { listMints } from '../../api/trust-deposit/mints'
import { listSanctions } from '../../api/trust-deposit/sanctions'
import { getTrustDeposit, trustDepositHistory } from '../../api/trust-deposit/td_get'
import { paramsRoute } from '../_params/params_route'
import { ACCREDITATION_ROLES } from '../ac/roles'
import { PAYOUT_STATUSES } from '../ds/epoch_payout'
import { TD_PARAMS, TD_PARAMS_ENTITY } from './params'
import { SANCTION_KINDS } from './sanction_rows'

// Trust parameters belong to later versions; TD-QRY-4 lists only `for_corporation_id`, which is served, and TD-QRY-6 none,
// so the framework answers the others as unknown
const TRUST = ['trust_data', 'trust_sections', 'trust_service_types']

const time = (name: string) => param(name, parseTimestamp)

export default [
  paramsRoute({
    path: '/v5/trust-deposit/params',
    response: 'TdParams',
    entity: TD_PARAMS_ENTITY,
    params: TD_PARAMS,
    beside: ['pending_tu_decay_rate'],
  }),
  defineRoute({
    path: '/v5/trust-deposit/get/{corporation_id}',
    response: 'TrustDeposit',
    handler: getTrustDeposit,
  }),
  defineRoute({
    path: '/v5/trust-deposit/history/{corporation_id}',
    response: 'HistoryEnvelope',
    pagination: 'id',
    handler: trustDepositHistory,
  }),
  defineRoute({
    path: '/v5/trust-deposit/participation',
    response: 'GetParticipationTrustDepositResponse',
    params: [...KEY_PARAMS, FOR_CORPORATION],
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
      param('barred', parseBoolean),
      param('excluded', parseBoolean),
      param('min_tu', parseDecimal),
      param('max_tu', parseDecimal),
      FOR_CORPORATION,
    ],
    later: TRUST,
    handler: listParticipationDeposits,
  }),
  defineRoute({
    path: '/v5/trust-deposit/participation-history',
    response: 'HistoryEnvelope',
    pagination: 'id',
    params: KEY_PARAMS,
    handler: participationHistory,
  }),
  defineRoute({
    path: '/v5/trust-deposit/bar',
    response: 'EcosystemBar',
    params: [
      param('ecosystem_id', parseUint64, { required: true }),
      param('corporation_id', parseUint64, { required: true }),
      param('expand', enumParser(EXPAND)),
    ],
    handler: getBar,
  }),
  defineRoute({
    path: '/v5/trust-deposit/bars',
    response: 'EcosystemBar',
    pagination: 'id',
    params: [
      param('ecosystem_id', parseUint64),
      param('corporation_id', parseUint64),
      param('include_deleted', parseBoolean),
      param('expand', enumParser(EXPAND)),
    ],
    handler: listBars,
  }),
  defineRoute({
    path: '/v5/trust-deposit/gas-price',
    response: 'GasPrice',
    handler: getGasPrice,
  }),
  defineRoute({
    path: '/v5/trust-deposit/epochs',
    response: 'ListEpochsResponse',
    pagination: 'id',
    params: [param('payout_status', enumParser(PAYOUT_STATUSES))],
    handler: listEpochs,
  }),
  defineRoute({
    path: '/v5/trust-deposit/tu-peg-value',
    response: 'TuPegValue',
    params: [time('at')],
    handler: getTuPegValue,
  }),
  defineRoute({
    path: '/v5/trust-deposit/mints',
    response: 'Mint',
    pagination: 'id',
    params: [
      param('corporation_id', parseUint64),
      param('vs_id', parseUint64),
      param('schema_id', parseUint64),
      param('ecosystem_id', parseUint64),
      param('role', enumParser(ACCREDITATION_ROLES)),
      param('tx_hash', parseTxHash),
      param('exchange_id', parseExchangeId),
      time('min_time'),
      time('max_time'),
    ],
    handler: listMints,
  }),
  defineRoute({
    path: '/v5/trust-deposit/sanctions',
    response: 'Sanction',
    pagination: 'id',
    params: [
      param('kind', enumParser(SANCTION_KINDS)),
      param('corporation_id', parseUint64),
      param('ecosystem_id', parseUint64),
      time('min_time'),
      time('max_time'),
    ],
    handler: listSanctions,
  }),
]
