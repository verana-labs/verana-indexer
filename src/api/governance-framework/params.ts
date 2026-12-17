import { encodeTimeNs } from '../../core/encode'
import { readParams } from '../../modules/_params/params_route'
import { GF_PARAMS, GF_PARAMS_ENTITY } from '../../modules/gf/params'
import { councilRowAt } from '../council/lookup'
import { type Body, notFound, type RouteCtx } from '../framework'
import { networkAt } from './network'

const NAMES = GF_PARAMS.map((p) => p.name)

// The network governance values at the response block, shared with the network parameters method
export async function networkGovernance(ctx: RouteCtx): Promise<{
  council_account: string | null
  network_governance_framework_versions: string[]
  ngf_acceptance_deadline: string | null
  ngf_version: number
}> {
  const network = await networkAt(ctx)
  const council = await councilRowAt(ctx.db, ctx.height)
  return {
    council_account: council ? String(council.policy_address) : null,
    network_governance_framework_versions: network.ids,
    ngf_acceptance_deadline: network.deadline === null ? null : encodeTimeNs(network.deadline, 'seconds'),
    ngf_version: network.inForce?.version ?? 0,
  }
}

export async function governanceFrameworkParams(ctx: RouteCtx): Promise<Body> {
  const row = await readParams(ctx, GF_PARAMS_ENTITY, NAMES)
  if (!row) throw notFound('no parameters at this block')
  return { params: row, ...(await networkGovernance(ctx)) }
}
