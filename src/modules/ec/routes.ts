import { counterBoundParams } from '../../api/derived/counter_bounds'
import { getEcosystem } from '../../api/ecosystem/get'
import { ecosystemHistory, HISTORY_TYPES } from '../../api/ecosystem/history'
import { listEcosystems } from '../../api/ecosystem/list'
import { listParticipants } from '../../api/ecosystem/participants'
import {
  defineRoute,
  enumParser,
  listParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  parseUint64OrZero,
  stringParser,
} from '../../api/framework'
import { GF_DATA } from '../../api/governance-framework/view'
import { filterParams, trustParams, trustRequires } from '../../api/trust'
import { ACCREDITATION_ROLES } from '../ac/roles'

const language = param('preferred_language', stringParser(64))

export default [
  defineRoute({
    path: '/v5/ecosystem/get/{id}',
    response: 'Ecosystem',
    params: [param('gf_data', enumParser(GF_DATA), { default: 'ACTIVE_ONLY' }), language, ...trustParams],
    requires: trustRequires,
    handler: getEcosystem,
  }),
  defineRoute({
    path: '/v5/ecosystem/list',
    response: 'ListEcosystemsResponse',
    pagination: 'sort',
    page: { sortColumns: [{ name: 'tu', type: 'numeric', column: 'x.sort_value' }] },
    params: [
      param('gf_data', enumParser(GF_DATA), { default: 'NONE' }),
      language,
      param('archived', parseBoolean),
      param('corporation_id', parseUint64),
      param('participant_corporation_id', parseUint64),
      param('vs_id', parseUint64),
      param('vid', stringParser(2048)),
      param('include_former', parseBoolean),
      param('modified_after', parseTimestamp),
      param('min_active_schemas', parseUint64OrZero),
      param('max_active_schemas', parseUint64OrZero),
      ...counterBoundParams({ participations: true }),
      ...['issued', 'verified'].flatMap((n) => [
        param(`min_${n}`, parseUint64OrZero),
        param(`max_${n}`, parseUint64OrZero),
      ]),
      ...filterParams,
      ...trustParams,
    ],
    requires: { include_former: ['vid'], ...trustRequires },
    handler: listEcosystems,
  }),
  defineRoute({
    path: '/v5/ecosystem/history/{id}',
    response: 'HistoryEnvelope',
    pagination: 'id',
    params: [param('entity_types', listParser(enumParser(HISTORY_TYPES)))],
    handler: ecosystemHistory,
  }),
  defineRoute({
    path: '/v5/ecosystem/participants',
    response: 'EcosystemParticipant',
    pagination: 'id',
    echoBlockHeight: false,
    params: [
      ...trustParams,
      param('ecosystem_id', parseUint64, { required: true }),
      param('schema_id', parseUint64),
      param('role', enumParser(ACCREDITATION_ROLES)),
      param('barred', parseBoolean),
      param('excluded', parseBoolean),
      param('acceptance_pending', parseBoolean),
    ],
    requires: trustRequires,
    handler: listParticipants,
  }),
]
