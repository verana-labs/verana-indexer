import { type DeltaSource, writeMetricDeltas } from '../../core/metrics/metric_set'
import type { BlockCtx, MetricRef, Trx } from '../../core/types'
import { CLOSURE_TABLE } from '../ac/closure'
import { SHADOW_TABLE } from '../ac/shadow'
import { type ParticipationRef, participationKey } from '../td/participation'
import { ecosystemOfSchema, ownerOfEntry } from '../td/sanction_ops'
import { SCOPE_KINDS, type ScopeKind } from './metrics'
import { PARTICIPATION_KEY_KIND, participationKeyIds } from './participation_key'

export { SCOPE_KINDS, type ScopeKind }

// The metrics of a participation event, written under the six scopes
export const PARTICIPATION_METRICS = {
  tu: 'tu',
  slashEvents: 'ecosystem_slash_events',
  slashedTu: 'ecosystem_slashed_tu',
  repaidTu: 'ecosystem_repaid_tu',
} as const
export type ParticipationMetric = (typeof PARTICIPATION_METRICS)[keyof typeof PARTICIPATION_METRICS]

export interface ParticipationScope {
  ref: ParticipationRef
  ecosystemId: number
  corporationId: number
}

type StoreCtx = Pick<BlockCtx, 'trx' | 'store' | 'block'>

// The scopes a participation belongs to, from the schema and the service entry as of the block
export async function participationScopeOf(ctx: StoreCtx, ref: ParticipationRef): Promise<ParticipationScope> {
  return {
    ref,
    ecosystemId: await ecosystemOfSchema(ctx, ref.schemaId),
    corporationId: await ownerOfEntry(ctx, ref.vsId),
  }
}

// The log keys of one metric of a participation: the key itself (read by every entry of the key, live or deleted, across
// deposit generations), then the schema, the ecosystem, the owner, the service entry and global
export function participationMetricRefs(
  scope: ParticipationScope,
  keyId: number,
  metric: ParticipationMetric
): MetricRef[] {
  const { ref } = scope
  return [
    { kind: PARTICIPATION_KEY_KIND, id: keyId, metric },
    { kind: 'CREDENTIAL_SCHEMA', id: ref.schemaId, metric },
    { kind: 'ECOSYSTEM', id: scope.ecosystemId, metric },
    { kind: 'CORPORATION', id: scope.corporationId, metric },
    { kind: 'VERIFIABLE_SERVICE', id: ref.vsId, metric },
    { kind: 'GLOBAL', id: 0, metric },
  ]
}

// Adds one delta of a participation metric to its six keys; the block's flush writes the rows
export async function addParticipationMetric(
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef,
  metric: ParticipationMetric,
  delta: bigint | number
): Promise<void> {
  if (BigInt(delta) === BigInt(0)) return
  const scope = await participationScopeOf(ctx, ref)
  const keyId = (await participationKeyIds(ctx.trx, [ref])).get(participationKey(ref)) as number
  for (const metricRef of participationMetricRefs(scope, keyId, metric)) {
    ctx.metrics.add(metricRef, delta)
    ctx.metrics.touch(metricRef)
  }
}

// `tu` slashed on a participation, on its six scopes
export const addEcosystemSlashedTu = (
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef,
  scaled: bigint
): Promise<void> => addParticipationMetric(ctx, ref, PARTICIPATION_METRICS.slashedTu, scaled)

// `tu` repaid on a participation, on its six scopes
export const addEcosystemRepaidTu = (
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef,
  scaled: bigint
): Promise<void> => addParticipationMetric(ctx, ref, PARTICIPATION_METRICS.repaidTu, scaled)

// `tu` moved by `scaled` (an integer of 10^-18 units)
export const addParticipationTu = (
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef,
  scaled: bigint
): Promise<void> => addParticipationMetric(ctx, ref, PARTICIPATION_METRICS.tu, scaled)

// One ecosystem slash event on the participation
export const addSlashEvent = (
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef
): Promise<void> => addParticipationMetric(ctx, ref, PARTICIPATION_METRICS.slashEvents, 1)

// The deltas of flipped accreditations, as rows (kind, id, metric, delta); `toggled` is (entry_id, sign): +1 counted,
// -1 left. Each reaches its ancestors, schema, ecosystem, owner, service entry and global, at its role and in total.
export function accreditationFlipSource(toggled: DeltaSource): DeltaSource {
  const keys: [string, string][] = [
    ['CREDENTIAL_SCHEMA', 's.schema_id'],
    ['ECOSYSTEM', 's.ecosystem_id'],
    ['CORPORATION', 's.corporation_id'],
    ['VERIFIABLE_SERVICE', 's.vs_id'],
    ['GLOBAL', '0'],
  ]
  const role = `'accreditations_' || lower(s.role)`
  const rows = (kindAndId: string, from: string): string[] => [
    `SELECT ${kindAndId}, ${role}, t.sign::numeric ${from}`,
    `SELECT ${kindAndId}, 'accreditations', t.sign::numeric ${from}`,
  ]
  const own = 'FROM toggled t JOIN ' + `${SHADOW_TABLE} s ON s.entry_id = t.entry_id`
  const ancestors = `FROM toggled t JOIN ${SHADOW_TABLE} s ON s.entry_id = t.entry_id JOIN ${CLOSURE_TABLE} c ON c.entry_id = t.entry_id`
  const parts = [
    ...rows(`'ACCREDITATION'::text, c.ancestor_id`, ancestors),
    ...keys.flatMap(([kind, id]) => rows(`'${kind}'::text, ${id}::int8`, own)),
  ]
  return {
    sql: `WITH toggled(entry_id, sign) AS (${toggled.sql}) ${parts.join(' UNION ALL ')}`,
    bindings: toggled.bindings,
  }
}

// Writes the counter deltas of a set of flipped accreditations in one statement
export async function addAccreditationFlips(trx: Trx, height: number, toggled: DeltaSource): Promise<number> {
  return writeMetricDeltas(trx, height, accreditationFlipSource(toggled))
}
