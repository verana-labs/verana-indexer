import {
  applyIdPage,
  atHeight,
  type Body,
  badRequest,
  defineRoute,
  param,
  parseAccount,
  parseUint64,
  type Route,
} from '../framework'
import { GROUP_VOTES, POLICY_MAP, PROPOSAL_TABLE, voteBodies } from './view'

type Row = Record<string, unknown>

// GR-QRY-5
const listVotes = defineRoute({
  path: '/v5/group/votes',
  response: 'Vote',
  pagination: 'id',
  params: [param('proposal_id', parseUint64), param('voter', parseAccount)],
  handler: async (ctx): Promise<Body> => {
    if (ctx.page.kind !== 'id') throw new Error('page')
    const { proposal_id: proposalId, voter } = ctx.params
    if (proposalId === undefined && voter === undefined) throw badRequest('proposal_id or voter is required')
    const q = ctx
      .db(`${GROUP_VOTES} as v`)
      .join(`${PROPOSAL_TABLE} as p`, 'p.id', 'v.proposal_id')
      .join(`${POLICY_MAP} as pm`, 'pm.policy_address', 'p.group_policy_address')
      .where('pm.anchored_height', '<=', String(ctx.height))
      .where('v.height', '<=', String(ctx.height))
    atHeight(q, ctx.view, { alias: 'p', current: true })
    if (proposalId !== undefined) q.where('v.proposal_id', String(proposalId))
    if (voter !== undefined) q.where('v.voter', voter.text)
    q.select(
      'v.id',
      'v.proposal_id',
      'v.voter',
      'v.option',
      'v.metadata',
      'v.submit_time',
      'v.via_proposal_id',
      'v.weight',
      'v.weight_height',
      'pm.group_id'
    )
    const rows = (await applyIdPage(q, ctx.page, 'v.id')) as Row[]
    return { votes: await voteBodies(ctx, rows) }
  },
})

export const voteRoutes: Route[] = [listVotes]
