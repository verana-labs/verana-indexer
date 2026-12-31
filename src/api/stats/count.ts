import { COUNTER_ROLES, readMetrics, roleMetric } from '../../modules/ac/derived/u2_counters'
import type { Body, RouteCtx } from '../framework'
import { requireEntities, safeId, scopeId } from './shared'

export const COUNT_ROLES = ['ANY', ...COUNTER_ROLES] as const

// The counter log's metric of a role: the role-less `accreditations` for ANY
const accreditationField = (role: string): string =>
  role === 'ANY' ? 'accreditations' : roleMetric('accreditations', role)

// Active accreditations of one role for one entity at the response block
export async function countAccreditations(ctx: RouteCtx): Promise<Body> {
  const { entity_type: kind, role } = ctx.params
  const id = scopeId(kind, ctx.params.entity_id)
  await requireEntities(ctx, kind, kind === 'GLOBAL' ? [] : [id])
  const metric = accreditationField(role)
  const numeric = kind === 'GLOBAL' ? 0 : safeId(id)
  const values = await readMetrics(ctx.db, { kind, ids: [numeric], metrics: [metric] }, ctx.height, ctx.view.current)
  return {
    entity_type: kind,
    entity_id: kind === 'GLOBAL' ? null : id.toString(),
    role,
    accreditations: Number(values.get(numeric)?.get(metric) ?? BigInt(0)),
  }
}
