import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { asChainProxy } from '../../core/proxy'
import type { Db } from '../../core/types'
import { SEATED } from '../../modules/poa/seats'
import { atHeight, defineRoute, notFound, type View } from '../framework'
import { enrich, trustParams, trustRequestOf, trustRequires, vsIdsOfCorporations } from '../trust'
import { corporationsOf, councilAt } from './lookup'
import { type ValidatorRef, validatorRef } from './refs'

interface NodeCouncil {
  members_without_validator?: unknown
  validators_without_seat?: unknown
}

const addresses = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((a): a is string => typeof a === 'string') : []

// The seated validators of the given accounts at the response block, by account
async function seatedAt(db: Db, accounts: string[], view: View): Promise<Map<string, { valoper: string }>> {
  const out = new Map<string, { valoper: string }>()
  if (accounts.length === 0) return out
  const query = db('validator_seat_v as v')
    .join('validator_seat_keys as k', 'k.entry_id', 'v.entry_id')
    .whereIn('k.key', accounts)
    .where('v.status', SEATED)
    .select('k.key as account', 'v.valoper')
  atHeight(query, view, { alias: 'v', current: true })
  for (const row of (await query) as { account: string; valoper: string }[]) out.set(row.account, row)
  return out
}

export const getCouncil = defineRoute({
  path: '/v5/council/get',
  params: trustParams,
  requires: trustRequires,
  response: 'Council',
  handler: async (ctx) => {
    const trust = trustRequestOf(ctx.params)
    const council = await councilAt(ctx.db, ctx.height)
    if (council === null) throw notFound('the council is not indexed at this block')
    const addrs = council.members.map((m) => m.address)
    const corporations = await corporationsOf(ctx.db, addrs, ctx.height)
    const seats = await seatedAt(ctx.db, addrs, ctx.view)

    const refOf = (address: string): ValidatorRef | null => {
      const seat = seats.get(address)
      return seat ? validatorRef(address, seat.valoper, corporations.get(address) ?? null) : null
    }

    const proxy = asChainProxy(ctx.proxy)
    const node = proxy
      ? await proxy.client.get<NodeCouncil>('/poa/v1/council', ctx.height, { deadline: ctx.deadline })
      : null
    const { group } = council
    const memberCorporations = council.members.map((m) => ({
      corporation_id: corporations.get(m.address) ?? null,
      policy_address: m.address,
      weight: m.weight,
      metadata: m.metadata,
      added_at: encodeTimeNs(m.addedAt, 'sub'),
      validator: refOf(m.address),
    }))
    const entries = await vsIdsOfCorporations(
      ctx,
      memberCorporations.map((m) => m.corporation_id)
    )
    await enrich(
      ctx,
      memberCorporations.map((body) => ({
        body,
        vsId: body.corporation_id === null ? null : (entries.get(body.corporation_id) ?? null),
      })),
      { names: false, trust }
    )
    return {
      council: {
        authority: council.policyAddress,
        group_id: encodeInt64(council.groupId),
        members: addrs,
        member_corporations: memberCorporations,
        members_without_validator: node ? addresses(node.members_without_validator) : null,
        validators_without_seat: node ? addresses(node.validators_without_seat) : null,
        version: encodeInt64(group.version as bigint),
        total_weight: group.total_weight as string,
        policy: {
          address: council.policyAddress,
          version: encodeInt64(group.policy_version as bigint),
          decision_policy: group.decision_policy,
          metadata: group.policy_metadata as string,
          created_at: encodeTimeNs(group.policy_created_at as bigint, 'sub'),
        },
      },
    }
  },
})
