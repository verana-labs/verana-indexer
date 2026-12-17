import {
  accountParser,
  defineRoute,
  enumParser,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  stringParser,
} from '../../api/framework'
import { getAcceptance } from '../../api/governance-framework/acceptance'
import { KINDS, listAcceptances } from '../../api/governance-framework/acceptances'
import { checkAcceptanceRoute } from '../../api/governance-framework/check'
import { getVersion } from '../../api/governance-framework/get'
import { listVersions } from '../../api/governance-framework/list'
import { governanceFrameworkParams } from '../../api/governance-framework/params'

const language = param('preferred_language', stringParser(64))

export default [
  defineRoute({
    path: '/v5/governance-framework/get/{id}',
    response: 'GovernanceFrameworkVersion',
    params: [language],
    handler: getVersion,
  }),
  defineRoute({
    path: '/v5/governance-framework/list',
    response: 'GovernanceFrameworkVersion',
    pagination: 'id',
    params: [
      param('ecosystem_id', parseUint64),
      param('corporation_id', parseUint64),
      param('network', parseBoolean),
      param('active_only', parseBoolean),
      language,
    ],
    handler: listVersions,
  }),
  defineRoute({
    path: '/v5/governance-framework/acceptance',
    response: 'EcosystemAcceptance',
    params: [
      param('ecosystem_id', parseUint64, { required: true }),
      param('corporation_id', parseUint64, { required: true }),
    ],
    handler: getAcceptance,
  }),
  defineRoute({
    path: '/v5/governance-framework/acceptances',
    response: 'Acceptance',
    pagination: 'id',
    params: [
      param('kind', enumParser(KINDS), { required: true }),
      param('ecosystem_id', parseUint64),
      param('corporation_id', parseUint64),
      param('delegate', accountParser('verana')),
      param('version', parseUint64),
      param('history', parseBoolean),
      param('pending', parseBoolean),
    ],
    handler: listAcceptances,
  }),
  defineRoute({
    path: '/v5/governance-framework/params',
    response: 'GovernanceFrameworkParams',
    handler: governanceFrameworkParams,
  }),
  defineRoute({
    path: '/v5/governance-framework/check-acceptance',
    response: 'CheckAcceptance',
    params: [
      param('ecosystem_id', parseUint64, { required: true }),
      param('corporation_id', parseUint64, { required: true }),
      param('at', parseTimestamp),
    ],
    handler: checkAcceptanceRoute,
  }),
]
