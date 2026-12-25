import { policyOfCorporation } from '../../core/store/policy_map'
import { applyIdPage, atHeight, type Body, defineRoute, notFound, param, parseAccount, type Route } from '../framework'
import { enrich, trustParams, trustRequestOf, trustRequires, vsIdsOfCorporations } from '../trust'
import { GROUP_MEMBERS, GROUP_TABLE, memberBody, membersByGroup, POLICY_MAP, sortedMembers, time } from './view'

type Row = Record<string, unknown>

// GR-QRY-1
const getGroup = defineRoute({
  path: '/v5/group/get/{corporation_id}',
  response: 'CorporationGroup',
  handler: async (ctx): Promise<Body> => {
    const corporationId = ctx.params.corporation_id as bigint
    const policy = await policyOfCorporation(ctx.db, corporationId, ctx.height)
    if (policy === null) throw notFound('no corporation with that id at this block')
    const group = (await atHeight(ctx.db(`${GROUP_TABLE} as g`), ctx.view, { alias: 'g', current: true })
      .where('g.entry_id', String(policy.groupId))
      .first()) as Row | undefined
    if (!group) throw notFound('no group for the corporation at this block')
    const members = (await membersByGroup(ctx, [policy.groupId])).get(policy.groupId) ?? []
    return {
      group: {
        corporation_id: String(corporationId),
        group_id: String(group.group_id),
        version: String(group.version),
        total_weight: group.total_weight,
        metadata: group.metadata,
        created_at: time(group.created_at),
        policy: {
          address: group.policy_address,
          version: String(group.policy_version),
          decision_policy: group.decision_policy,
          metadata: group.policy_metadata,
          created_at: time(group.policy_created_at),
        },
        members: sortedMembers(members).map(memberBody),
      },
    }
  },
})

// GR-QRY-2
const byMember = defineRoute({
  path: '/v5/group/corporations-by-member',
  response: 'CorporationMembership',
  params: [param('account', parseAccount, { required: true }), ...trustParams],
  requires: trustRequires,
  pagination: 'id',
  handler: async (ctx): Promise<Body> => {
    if (ctx.page.kind !== 'id') throw new Error('page')
    const trust = trustRequestOf(ctx.params)
    const q = atHeight(ctx.db(`${GROUP_MEMBERS} as m`), ctx.view, { alias: 'm', current: true })
      .join(`${POLICY_MAP} as pm`, 'pm.group_id', 'm.group_id')
      .whereNotNull('pm.corporation_id')
      .where('pm.anchored_height', '<=', String(ctx.height))
      .where('m.address', ctx.params.account.text)
      .select('pm.corporation_id', 'm.weight', 'm.metadata', 'm.added_at')
    const rows = (await applyIdPage(q, ctx.page, 'pm.corporation_id')) as Row[]
    const memberships = rows.map((r) => ({
      corporation_id: String(r.corporation_id),
      weight: r.weight,
      metadata: r.metadata,
      added_at: time(r.added_at),
    }))
    const entries = await vsIdsOfCorporations(
      ctx,
      memberships.map((m) => m.corporation_id)
    )
    await enrich(
      ctx,
      memberships.map((body) => ({ body, vsId: entries.get(body.corporation_id) ?? null })),
      { names: false, trust }
    )
    return { memberships }
  },
})

export const groupRoutes: Route[] = [getGroup, byMember]
