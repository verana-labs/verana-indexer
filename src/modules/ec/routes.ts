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
import { ACCREDITATION_ROLES } from '../ac/roles'

const language = param('preferred_language', stringParser(64))

const TRUST = ['trust_data', 'trust_sections', 'trust_service_types']

// The bounded range filters on the counters of later modules
const COUNTERS = [
  'accreditations',
  'accreditations_ecosystem',
  'accreditations_issuer_grantor',
  'accreditations_issuer',
  'accreditations_verifier_grantor',
  'accreditations_verifier',
  'accreditations_holder',
  'participations',
  'tu',
  'ecosystem_slash_events',
].flatMap((name) => [`min_${name}`, `max_${name}`])

export default [
  defineRoute({
    path: '/v5/ecosystem/get/{id}',
    response: 'Ecosystem',
    later: TRUST,
    params: [param('gf_data', enumParser(GF_DATA), { default: 'ACTIVE_ONLY' }), language],
    handler: getEcosystem,
  }),
  defineRoute({
    path: '/v5/ecosystem/list',
    response: 'ListEcosystemsResponse',
    pagination: 'id',
    page: { laterSorts: ['tu'] },
    later: ['q', 'trusted', ...TRUST, ...COUNTERS, 'cursor'],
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
      ...['issued', 'verified'].flatMap((n) => [
        param(`min_${n}`, parseUint64OrZero),
        param(`max_${n}`, parseUint64OrZero),
      ]),
    ],
    requires: { include_former: ['vid'] },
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
    later: TRUST,
    params: [
      param('ecosystem_id', parseUint64, { required: true }),
      param('schema_id', parseUint64),
      param('role', enumParser(ACCREDITATION_ROLES)),
      param('barred', parseBoolean),
      param('excluded', parseBoolean),
      param('acceptance_pending', parseBoolean),
    ],
    handler: listParticipants,
  }),
]
