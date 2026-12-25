import { policyOfCorporation } from '../../core/store/policy_map'
import {
  applyIdPage,
  type Body,
  defineRoute,
  enumParser,
  notFound,
  param,
  parseAccount,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  type Route,
  responseTimeNs,
  whereModifiedAfter,
} from '../framework'
import { GROUP_MEMBERS, GROUP_VOTES, proposalBodies, proposalQuery } from './view'

type Row = Record<string, unknown>

const STATUSES = [
  'PROPOSAL_STATUS_SUBMITTED',
  'PROPOSAL_STATUS_ACCEPTED',
  'PROPOSAL_STATUS_REJECTED',
  'PROPOSAL_STATUS_ABORTED',
  'PROPOSAL_STATUS_WITHDRAWN',
] as const

// GR-QRY-3
const listProposals = defineRoute({
  path: '/v5/group/proposals',
  response: 'Proposal',
  pagination: 'id',
  params: [
    param('corporation_id', parseUint64),
    param('group_policy_address', parseAccount),
    param('council', parseBoolean),
    param('council_proposal_id', parseUint64),
    param('status', enumParser(STATUSES)),
    param('proposer', parseAccount),
    param('pending_voter', parseAccount),
    param('pending_voter_corporation_id', parseUint64),
    param('vote_of', parseAccount),
    param('modified_after', parseTimestamp),
  ],
  handler: async (ctx): Promise<Body> => {
    if (ctx.page.kind !== 'id') throw new Error('page')
    const p = ctx.params
    const q = proposalQuery(ctx)
    if (p.corporation_id !== undefined) q.where('pm.corporation_id', String(p.corporation_id))
    if (p.group_policy_address) q.where('p.group_policy_address', p.group_policy_address.text)
    if (p.council !== undefined) q.where('pm.council', p.council)
    if (p.council_proposal_id !== undefined) q.where('p.council_proposal_id', String(p.council_proposal_id))
    if (p.status) q.where('p.status', p.status)
    if (p.proposer) q.whereRaw('p.proposers @> ARRAY[?]::text[]', [p.proposer.text])
    if (p.modified_after !== undefined) whereModifiedAfter(q, 'p.modified_at', p.modified_after)

    const pending: string[] = p.pending_voter ? [p.pending_voter.text] : []
    if (p.pending_voter_corporation_id !== undefined) {
      const policy = await policyOfCorporation(ctx.db, p.pending_voter_corporation_id, ctx.height)
      if (policy === null) q.whereRaw('false')
      else pending.push(policy.policyAddress)
    }
    if (pending.length > 0) {
      const now = await responseTimeNs(ctx)
      const height = String(ctx.height)
      q.where('p.status', 'PROPOSAL_STATUS_SUBMITTED').where('p.voting_period_end', '>=', now.toString())
      for (const address of pending)
        q.whereExists(
          ctx
            .db(`${GROUP_MEMBERS} as gm`)
            .whereRaw('gm.group_id = pm.group_id')
            .where('gm.address', address)
            .where('gm.valid_from', '<=', height)
            .where((b) => b.whereNull('gm.valid_to').orWhere('gm.valid_to', '>', height))
        ).whereNotExists(
          ctx
            .db(`${GROUP_VOTES} as gv`)
            .whereRaw('gv.proposal_id = p.id')
            .where('gv.voter', address)
            .where('gv.height', '<=', height)
        )
    }
    const rows = (await applyIdPage(q, ctx.page, 'p.id')) as Row[]
    return { proposals: await proposalBodies(ctx, rows, p.vote_of?.text ?? null) }
  },
})

// GR-QRY-4
const getProposal = defineRoute({
  path: '/v5/group/proposal/{id}',
  response: 'Proposal',
  handler: async (ctx): Promise<Body> => {
    const row = (await proposalQuery(ctx).where('p.id', String(ctx.params.id)).first()) as Row | undefined
    if (!row) throw notFound('no proposal with that id at this block')
    const [proposal] = await proposalBodies(ctx, [row], null)
    return { proposal }
  },
})

export const proposalRoutes: Route[] = [listProposals, getProposal]
