import {
  defineRoute,
  enumParser,
  limitParser,
  listParser,
  param,
  parseTimestamp,
  parseUint64,
} from '../../api/framework'
import { COUNT_ROLES, countAccreditations } from '../../api/stats/count'
import { getStats } from '../../api/stats/get'
import { listMostActive, RANKED_TYPES } from '../../api/stats/most_active'
import { getStatsRange } from '../../api/stats/range'
import { entityTypeParser, granularityParser } from '../../api/stats/shared'
import { statsSnapshot } from '../../api/stats/snapshot'

const roleParser = enumParser(COUNT_ROLES)
const resultTypeParser = enumParser(['BUCKETS', 'TOTAL', 'BUCKETS_AND_TOTAL'] as const)

export default [
  defineRoute({
    path: '/v5/stats/get',
    response: 'StatsEntry',
    params: [
      param('id', parseUint64),
      param('granularity', granularityParser),
      param('timestamp', parseTimestamp),
      param('entity_type', entityTypeParser),
      param('entity_id', parseUint64),
    ],
    handler: getStats,
  }),
  defineRoute({
    path: '/v5/stats/stats',
    response: 'StatsResponse',
    params: [
      param('timestamp_from', parseTimestamp, { required: true }),
      param('timestamp_until', parseTimestamp, { required: true }),
      param('entity_type', entityTypeParser, { required: true }),
      param('entity_ids', listParser(parseUint64)),
      param('granularity', granularityParser),
      param('result_type', resultTypeParser, { default: 'BUCKETS_AND_TOTAL' }),
    ],
    handler: getStatsRange,
  }),
  defineRoute({
    path: '/v5/stats/count-accreditations',
    response: 'CountAccreditations',
    params: [
      param('entity_type', entityTypeParser, { required: true }),
      param('entity_id', parseUint64),
      param('role', roleParser, { default: 'ANY' }),
    ],
    handler: countAccreditations,
  }),
  defineRoute({
    path: '/v5/stats/snapshot',
    response: 'StatsSnapshot',
    params: [param('entity_type', entityTypeParser, { default: 'GLOBAL' }), param('entity_id', parseUint64)],
    handler: statsSnapshot,
  }),
  defineRoute({
    path: '/v5/stats/most-active',
    response: 'MostActiveEntities',
    params: [
      param('entity_type', enumParser(RANKED_TYPES), { required: true }),
      param('timestamp_from', parseTimestamp),
      param('timestamp_until', parseTimestamp),
      param('limit', limitParser({ min: 1, max: 100, default: 6 }), { default: 6 }),
    ],
    handler: listMostActive,
  }),
]
