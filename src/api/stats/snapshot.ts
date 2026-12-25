import { encodeTimeNs } from '../../core/encode'
import {
  COUNTER_ROLES,
  readEntryParticipationMetrics,
  readMetrics,
  roleMetric,
} from '../../modules/ac/derived/u2_counters'
import { KEY_METRICS, STAT_METRIC_NAMES } from '../../modules/stats/metrics'
import { type Body, type RouteCtx, responseTimeNs } from '../framework'
import { metricValue, requireEntities, safeId, scopeId } from './shared'

const ROLE_FAMILIES = ['accreditations', 'participations'] as const

// Metrics of the snapshot in the order of the spec: each counter with its six role fields, then the others
const LOG_METRICS = [
  ...ROLE_FAMILIES.flatMap((f) => [f, ...COUNTER_ROLES.map((r) => roleMetric(f, r))]),
  ...STAT_METRIC_NAMES.filter((m) => !(ROLE_FAMILIES as readonly string[]).includes(m)),
]

async function accreditationPlacement(ctx: RouteCtx, id: number) {
  const row = (await ctx
    .db('accreditation_v')
    .where('entry_id', String(id))
    .where('valid_from', '<=', ctx.height)
    .orderBy('valid_from', 'desc')
    .first('vs_id', 'schema_id', 'role')) as { vs_id: string; schema_id: string; role: string }
  return { id, vsId: Number(row.vs_id), schemaId: Number(row.schema_id), role: row.role }
}

// Every metric of one entity at the response block, from the metric log
export async function statsSnapshot(ctx: RouteCtx): Promise<Body> {
  const kind: string = ctx.params.entity_type
  const id = scopeId(kind, ctx.params.entity_id)
  await requireEntities(ctx, kind, kind === 'GLOBAL' ? [] : [id])
  const numeric = kind === 'GLOBAL' ? 0 : safeId(id)
  const head = ctx.view.current
  const asKey = kind === 'ACCREDITATION'
  const own = LOG_METRICS.filter((m) => !(asKey && KEY_METRICS.includes(m)))
  const values = (await readMetrics(ctx.db, { kind, ids: [numeric], metrics: own }, ctx.height, head)).get(numeric)
  const byKey = asKey
    ? (
        await readEntryParticipationMetrics(
          ctx.db,
          [await accreditationPlacement(ctx, numeric)],
          [...KEY_METRICS],
          ctx.height,
          head
        )
      ).get(numeric)
    : undefined
  const at = (m: string): bigint => values?.get(m) ?? byKey?.get(m) ?? BigInt(0)
  const out: Record<string, unknown> = {
    entity_type: kind,
    entity_id: kind === 'GLOBAL' ? null : id.toString(),
    timestamp: encodeTimeNs(await responseTimeNs(ctx), 'sub'),
  }
  for (const m of LOG_METRICS) out[m] = metricValue(m, at(m))
  return out
}
