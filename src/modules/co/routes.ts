import { getCorporation } from '../../api/corporation/get'
import { corporationHistory, HISTORY_TYPES } from '../../api/corporation/history'
import { listCorporations } from '../../api/corporation/list'
import {
  accountParser,
  defineRoute,
  enumParser,
  listParser,
  ParseError,
  type Parser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  stringParser,
} from '../../api/framework'

const TRUST = ['trust_data', 'trust_sections', 'trust_service_types']

// 1 to 64 valid accounts, each once
const policyAddresses: Parser<string[]> = (raw) => {
  const accounts = listParser(accountParser('verana'), { max: 64 })(raw)
  if (accounts.length === 0) throw new ParseError('must have 1 to 64 entries')
  return [...new Set(accounts.map((a) => a.text))]
}

export default [
  defineRoute({
    path: '/v5/corporation/get/{id}',
    response: 'Corporation',
    later: ['gf_data', 'preferred_language', ...TRUST],
    handler: getCorporation,
  }),
  defineRoute({
    path: '/v5/corporation/list',
    response: 'ListCorporationsResponse',
    pagination: 'id',
    later: [
      'gf_data',
      'preferred_language',
      'sponsor_corporation_id',
      'barred',
      'excluded',
      'ngf_pending',
      'q',
      'trusted',
      ...TRUST,
      'cursor',
    ],
    params: [
      param('vs_id', parseUint64),
      param('vid', stringParser(2048)),
      param('include_former', parseBoolean),
      param('policy_address', policyAddresses),
      param('council_member', parseBoolean),
      param('modified_after', parseTimestamp),
    ],
    requires: { include_former: ['vid'] },
    handler: listCorporations,
  }),
  defineRoute({
    path: '/v5/corporation/history/{id}',
    response: 'HistoryEnvelope',
    pagination: 'id',
    params: [param('entity_types', listParser(enumParser(HISTORY_TYPES)))],
    handler: corporationHistory,
  }),
]
