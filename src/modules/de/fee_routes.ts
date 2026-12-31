import { listFeeGrants } from '../../api/delegation/fee_grants'
import { listFeePayments } from '../../api/delegation/fee_payments'
import {
  accountParser,
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
} from '../../api/framework'
import { FEE_GRANT_KINDS } from './entities'
import { MSG_TYPE_NAMES } from './values'

const account = accountParser()

const lower = (raw: string): string => account(raw).text

export const feeRoutes = [
  defineRoute({
    path: '/v5/delegation/fee-grants',
    response: 'FeeGrant',
    pagination: 'id',
    params: [
      param('kind', enumParser(FEE_GRANT_KINDS)),
      param('grantor_corporation_id', parseUint64),
      param('grantee', lower),
      param('vs_id', parseUint64),
      param('msg_type', enumParser(MSG_TYPE_NAMES)),
      param('allowance_present', parseBoolean),
      param('only_active', parseBoolean),
      param('include_deleted', parseBoolean),
      param('modified_after', parseTimestamp),
    ],
    handler: listFeeGrants,
  }),
  defineRoute({
    path: '/v5/delegation/fee-payments',
    response: 'FeePayment',
    pagination: 'id',
    params: [
      param('fee_payer', lower),
      param('payer_corporation_id', parseUint64),
      param('granter_corporation_id', parseUint64),
      param('sponsor_corporation_id', parseUint64),
      param('grantee', lower),
      param('min_time', parseTimestamp),
      param('max_time', parseTimestamp),
    ],
    handler: listFeePayments,
  }),
]
