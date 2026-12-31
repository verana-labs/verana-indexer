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
import { GF_DATA } from '../../api/governance-framework/view'
import { filterParams, trustParams, trustRequires } from '../../api/trust'

const language = param('preferred_language', stringParser(64))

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
    params: [param('gf_data', enumParser(GF_DATA), { default: 'ACTIVE_ONLY' }), language, ...trustParams],
    requires: trustRequires,
    handler: getCorporation,
  }),
  defineRoute({
    path: '/v5/corporation/list',
    response: 'ListCorporationsResponse',
    pagination: 'sort',
    page: { sortColumns: [{ name: 'tu', type: 'numeric', column: 'x.sort_value' }] },
    params: [
      param('gf_data', enumParser(GF_DATA), { default: 'NONE' }),
      language,
      param('ngf_pending', parseBoolean),
      param('vs_id', parseUint64),
      param('vid', stringParser(2048)),
      param('include_former', parseBoolean),
      param('policy_address', policyAddresses),
      param('council_member', parseBoolean),
      param('sponsor_corporation_id', parseUint64),
      param('modified_after', parseTimestamp),
      param('barred', parseBoolean),
      param('excluded', parseBoolean),
      ...filterParams,
      ...trustParams,
    ],
    requires: { include_former: ['vid'], ...trustRequires },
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
