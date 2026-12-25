import type { Db, SeedCtx, SeedRecord } from '../../core/types'
import { participationCountTargets, roleMetric } from '../ac/derived/u2_counters'
import { CREDENTIAL_SCHEMA_TYPE } from '../cs/entities'
import { scaledOf } from '../td/decimal'
import { PARTICIPATION_TRUST_DEPOSIT_TYPE, type ParticipationRef, participationKey } from '../td/participation'
import { VERIFIABLE_SERVICE_TYPE } from '../vs/entities'
import { participationKeyIds } from './participation_key'
import { PARTICIPATION_METRICS, type ParticipationScope, participationMetricRefs } from './walk'

const ZERO = BigInt(0)

interface Held {
  ref: ParticipationRef
  scaled: bigint
}

// `tu` of the live deposits the index held after the block before the segment starts, by key
async function heldDeposits(db: Db, before: number): Promise<Map<string, Held>> {
  const out = new Map<string, Held>()
  if (before < 1) return out
  const rows = (await db('participation_trust_deposit_v')
    .where('valid_from', '<=', String(before))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(before)))
    .where('deleted', false)
    .select('vs_id', 'schema_id', 'role', db.raw('tu::text AS tu'))) as {
    vs_id: string
    schema_id: string
    role: string
    tu: string
  }[]
  for (const r of rows) {
    const ref = { vsId: Number(r.vs_id), schemaId: Number(r.schema_id), role: r.role }
    out.set(participationKey(ref), { ref, scaled: scaledOf(r.tu) })
  }
  return out
}

const fieldOf = (records: SeedRecord[], field: string): Map<number, number> =>
  new Map(records.map((r) => [Number(r.key), Number(r.fields[field])]))

// Ecosystem of each schema and owner of each service entry: the seeded records first, else the rows held before
async function placement(
  ctx: SeedCtx,
  refs: ParticipationRef[],
  before: number
): Promise<{ ecosystem: Map<number, number>; owner: Map<number, number> }> {
  const ecosystem = fieldOf(ctx.seeded(CREDENTIAL_SCHEMA_TYPE), 'ecosystem_id')
  const owner = fieldOf(ctx.seeded(VERIFIABLE_SERVICE_TYPE), 'corporation_id')
  const lookup = async (table: string, column: string, ids: number[], into: Map<number, number>) => {
    const missing = [...new Set(ids)].filter((id) => !into.has(id))
    if (missing.length === 0 || before < 1) return
    const rows = (await ctx
      .trx(table)
      .whereIn('entry_id', missing.map(String))
      .where('valid_from', '<=', String(before))
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(before)))
      .select('entry_id', column)) as Record<string, string>[]
    for (const r of rows) into.set(Number(r.entry_id), Number(r[column]))
  }
  await lookup(
    'credential_schema_v',
    'ecosystem_id',
    refs.map((r) => r.schemaId),
    ecosystem
  )
  await lookup(
    'verifiable_service_v',
    'corporation_id',
    refs.map((r) => r.vsId),
    owner
  )
  return { ecosystem, owner }
}

// The `tu` metric of the seeded deposits: what the export holds minus what the index held, per key, at the initial
// height. `ecosystem_slash_events` starts at zero, as the seeded `slash_count` is not an event.
export async function seedParticipationMetrics(_appState: unknown, ctx: SeedCtx): Promise<void> {
  const before = ctx.genesis.initialHeight - 1
  const held = await heldDeposits(ctx.trx, before)
  const next = new Map<string, Held>()
  for (const r of ctx.seeded(PARTICIPATION_TRUST_DEPOSIT_TYPE)) {
    const ref = { vsId: Number(r.fields.vs_id), schemaId: Number(r.fields.schema_id), role: String(r.fields.role) }
    next.set(participationKey(ref), { ref, scaled: scaledOf(r.fields.tu) })
  }
  const deltas: Held[] = []
  for (const [key, n] of next) deltas.push({ ref: n.ref, scaled: n.scaled - (held.get(key)?.scaled ?? ZERO) })
  for (const [key, h] of held) if (!next.has(key)) deltas.push({ ref: h.ref, scaled: -h.scaled })
  // a deposit the export adds or drops is a participation that appears or ends
  const counts: { ref: ParticipationRef; delta: 1 | -1 }[] = [
    ...[...next].filter(([key]) => !held.has(key)).map(([, n]) => ({ ref: n.ref, delta: 1 as const })),
    ...[...held].filter(([key]) => !next.has(key)).map(([, h]) => ({ ref: h.ref, delta: -1 as const })),
  ]
  const changed = deltas.filter((d) => d.scaled !== ZERO)
  if (changed.length === 0 && counts.length === 0) return
  const refs = [...changed.map((d) => d.ref), ...counts.map((c) => c.ref)]
  const { ecosystem, owner } = await placement(ctx, refs, before)
  const ids = await participationKeyIds(ctx.trx, refs)
  for (const d of changed) {
    const ecosystemId = ecosystem.get(d.ref.schemaId)
    const corporationId = owner.get(d.ref.vsId)
    if (ecosystemId === undefined || corporationId === undefined)
      throw new Error(`participation ${participationKey(d.ref)}: its schema or service entry is not known`)
    const scope: ParticipationScope = { ref: d.ref, ecosystemId, corporationId }
    const keyId = ids.get(participationKey(d.ref)) as number
    for (const metricRef of participationMetricRefs(scope, keyId, PARTICIPATION_METRICS.tu))
      ctx.metrics.add(metricRef, d.scaled)
  }
  for (const c of counts) {
    const ecosystemId = ecosystem.get(c.ref.schemaId)
    const corporationId = owner.get(c.ref.vsId)
    if (ecosystemId === undefined || corporationId === undefined)
      throw new Error(`participation ${participationKey(c.ref)}: its schema or service entry is not known`)
    for (const target of participationCountTargets(ecosystemId, corporationId, c.ref)) {
      ctx.metrics.add({ ...target, metric: 'participations' }, c.delta)
      ctx.metrics.add({ ...target, metric: roleMetric('participations', c.ref.role) }, c.delta)
    }
  }
}
