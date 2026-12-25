import { getRecords, listRecords, parseBase64, parseExchangeId, parseTxHash } from '../../api/exchange/records'
import { getReferences } from '../../api/exchange/references'
import {
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  stringParser,
} from '../../api/framework'
import { trustParams, trustRequires } from '../../api/trust'
import { EXCHANGE_KINDS } from './entities'

const DISTINCT = ['issuer_vs_id', 'verifier_vs_id']
const ids = (...names: string[]) => names.map((name) => param(name, parseUint64))

export default [
  defineRoute({
    path: '/v5/exchange-record/get/{exchange_id}',
    pathParams: { exchange_id: parseExchangeId },
    response: 'ExchangeRecord',
    params: [param('settlement', parseBoolean)],
    handler: getRecords,
  }),
  defineRoute({
    path: '/v5/exchange-record/list',
    response: 'ExchangeRecord',
    pagination: 'id',
    params: [
      param('kind', enumParser(EXCHANGE_KINDS)),
      param('tx_hash', parseTxHash),
      ...ids(
        'schema_id',
        'ecosystem_id',
        'issuer_accreditation_id',
        'issuer_vs_id',
        'verifier_accreditation_id',
        'verifier_vs_id',
        'vua_issuer_accreditation_id',
        'payer_vs_id',
        'corporation_id',
        'vs_id',
        'party_corporation_id'
      ),
      param('credential_digest', parseBase64),
      param('presentation_digest', parseBase64),
      param('min_time', parseTimestamp),
      param('max_time', parseTimestamp),
      param('distinct', enumParser(DISTINCT)),
      param('settlement', parseBoolean),
      ...trustParams,
    ],
    requires: { distinct: ['schema_id'], ...trustRequires },
    handler: listRecords,
  }),
  defineRoute({
    path: '/v5/exchange-record/references',
    response: 'ExchangeReferences',
    params: [
      param('schema_id', parseUint64, { required: true }),
      ...ids('issuer_vs_id', 'verifier_vs_id'),
      param('issuer_vid', stringParser(2048)),
      param('verifier_vid', stringParser(2048)),
      param('credential_digest', parseBase64),
    ],
    exclusive: [['verifier_vs_id', 'verifier_vid']],
    handler: getReferences,
  }),
]
