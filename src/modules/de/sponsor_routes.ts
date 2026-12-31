import { listSponsorFailures } from '../../api/delegation/sponsor_failures'
import { getSponsorship, listSponsorships } from '../../api/delegation/sponsorship'
import { defineRoute, enumParser, param, parseBoolean, parseTimestamp, parseUint64 } from '../../api/framework'
import { MSG_TYPE_NAMES } from './values'

export const sponsorRoutes = [
  defineRoute({
    path: '/v5/delegation/sponsorship',
    response: 'Sponsorship',
    params: [
      param('sponsor_corporation_id', parseUint64, { required: true }),
      param('sponsored_corporation_id', parseUint64, { required: true }),
    ],
    handler: getSponsorship,
  }),
  defineRoute({
    path: '/v5/delegation/sponsorships',
    response: 'Sponsorship',
    pagination: 'id',
    params: [
      param('sponsor_corporation_id', parseUint64),
      param('sponsored_corporation_id', parseUint64),
      param('active', parseBoolean),
      param('elected', parseBoolean),
      param('covers_fees', parseBoolean),
      param('include_deleted', parseBoolean),
      param('modified_after', parseTimestamp),
    ],
    handler: listSponsorships,
  }),
  defineRoute({
    path: '/v5/delegation/sponsor-failures',
    response: 'SponsorFailure',
    pagination: 'id',
    params: [
      param('sponsor_corporation_id', parseUint64),
      param('sponsored_corporation_id', parseUint64),
      param('msg_type', enumParser(MSG_TYPE_NAMES)),
      param('min_time', parseTimestamp),
      param('max_time', parseTimestamp),
    ],
    handler: listSponsorFailures,
  }),
]
