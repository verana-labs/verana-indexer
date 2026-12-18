import { type BlockCtx, type Db, type SeedCtx, type TickSource, type Trx, toNs } from '../../../core/types'
import { knownParticipationKeyIds, PARTICIPATION_KEY_KIND } from '../../stats/participation_key'
import { addAccreditationFlips, participationScopeOf } from '../../stats/walk'
import { decimalOf } from '../../td/decimal'
import { type ParticipationRef, participationKey } from '../../td/participation'
import { ACCREDITATION_TYPE } from '../entities'
import { SHADOW_TABLE } from '../shadow'
import type { DerivedPart } from './part'
import { tasksFrom } from './u4_pending'

export const COUNTER_ROLES = [
  'ECOSYSTEM',
  'ISSUER_GRANTOR',
  'ISSUER',
  'VERIFIER_GRANTOR',
  'VERIFIER',
  'HOLDER',
] as const

export type CounterFamily = 'accreditations' | 'participations' | 'children'

// `accreditations` then its six per-role fields, in the order the spec lists them; a family without a role is `children`
// for ECOSYSTEM (an ecosystem entry has no validator and is never a child)
export function counterFields(family: CounterFamily): string[] {
  const roles = family === 'children' ? COUNTER_ROLES.filter((r) => r !== 'ECOSYSTEM') : COUNTER_ROLES
  return [family, ...roles.map((r) => `${family}_${r.toLowerCase()}`)]
}

export interface MetricQuery {
  kind: string
  ids: number[]
  metrics: string[]
}

// Values by id then metric as of `height`; a metric with no row is 0. At the head the current table answers; at a past
// height one `DISTINCT ON` over the log does (the contract of the spec's one-row lookup, batched).
export async function readMetrics(
  db: Db,
  query: MetricQuery,
  height: number,
  head: boolean
): Promise<Map<number, Map<string, bigint>>> {
  const out = new Map<number, Map<string, bigint>>()
  for (const id of query.ids) out.set(id, new Map(query.metrics.map((m) => [m, BigInt(0)])))
  if (query.ids.length === 0 || query.metrics.length === 0) return out
  const ids = [...new Set(query.ids)].map(String)
  const rows = head
    ? ((await db('entity_metric_current')
        .where('kind', query.kind)
        .whereIn('id', ids)
        .whereIn('metric', query.metrics)
        .select('id', 'metric', db.raw('value::text AS value'))) as { id: string; metric: string; value: string }[])
    : ((await db('entity_metric_changes')
        .where('kind', query.kind)
        .whereIn('id', ids)
        .whereIn('metric', query.metrics)
        .where('height', '<=', String(height))
        .distinctOn(['id', 'metric'])
        .orderBy([{ column: 'id' }, { column: 'metric' }, { column: 'height', order: 'desc' }])
        .select('id', 'metric', db.raw('value::text AS value'))) as { id: string; metric: string; value: string }[])
  for (const r of rows) out.get(Number(r.id))?.set(r.metric, BigInt(r.value))
  return out
}

export interface EntryParticipation {
  id: number
  vsId: number
  schemaId: number
  role: string
}

// `tu` and `ecosystem_slash_events` of entries through the participation key, across deposit generations: every entry of
// a key reads the same value, a deleted one included. A key with no metric yet reads 0.
export async function readEntryParticipationMetrics(
  db: Db,
  entries: EntryParticipation[],
  metrics: string[],
  height: number,
  head: boolean
): Promise<Map<number, Map<string, bigint>>> {
  const keyIds = await knownParticipationKeyIds(db, entries)
  const ids = [...new Set(keyIds.values())]
  const byKey = await readMetrics(db, { kind: PARTICIPATION_KEY_KIND, ids, metrics }, height, head)
  const out = new Map<number, Map<string, bigint>>()
  for (const e of entries) {
    const keyId = keyIds.get(participationKey(e))
    out.set(
      e.id,
      new Map(metrics.map((m) => [m, keyId === undefined ? BigInt(0) : (byKey.get(keyId)?.get(m) ?? BigInt(0))]))
    )
  }
  return out
}

// The metric name of a role field: `<family>_<role in lower case>`
export const roleMetric = (family: CounterFamily, role: string): string => `${family}_${role.toLowerCase()}`

type MetricsCtx = Pick<BlockCtx, 'metrics'>

// A child entry appeared (+1) or left (-1) under its validator: `children` and `children_<role>` of the validator. A root
// has no validator and an ECOSYSTEM entry is never a child.
export function addChild(ctx: MetricsCtx, validatorId: number | null, role: string, delta: 1 | -1): void {
  if (validatorId === null || role === 'ECOSYSTEM') return
  ctx.metrics.add({ kind: ACCREDITATION_TYPE, id: validatorId, metric: 'children' }, delta)
  ctx.metrics.add({ kind: ACCREDITATION_TYPE, id: validatorId, metric: roleMetric('children', role) }, delta)
}

const idOrNull = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v))

// The child count of the entry written or ended, from its fields
export const addChildOf = (
  ctx: MetricsCtx,
  fields: { validator_accreditation_id?: unknown; role?: unknown },
  delta: 1 | -1
): void => addChild(ctx, idOrNull(fields.validator_accreditation_id), String(fields.role), delta)

// One participation appeared (+1) or ended (-1) under the five scopes it counts in (a participation has no tree):
// `participations` and `participations_<role>` of the schema, the ecosystem, the owner, the service entry and global
export async function addParticipationCount(
  ctx: Pick<BlockCtx, 'trx' | 'store' | 'block' | 'metrics'>,
  ref: ParticipationRef,
  delta: 1 | -1
): Promise<void> {
  const scope = await participationScopeOf(ctx, ref)
  for (const target of participationCountTargets(scope.ecosystemId, scope.corporationId, ref)) {
    ctx.metrics.touch(target)
    ctx.metrics.add({ ...target, metric: 'participations' }, delta)
    ctx.metrics.add({ ...target, metric: roleMetric('participations', ref.role) }, delta)
  }
}

export const participationCountTargets = (
  ecosystemId: number,
  corporationId: number,
  ref: ParticipationRef
): { kind: string; id: number }[] => [
  { kind: 'CREDENTIAL_SCHEMA', id: ref.schemaId },
  { kind: 'ECOSYSTEM', id: ecosystemId },
  { kind: 'CORPORATION', id: corporationId },
  { kind: 'VERIFIABLE_SERVICE', id: ref.vsId },
  { kind: 'GLOBAL', id: 0 },
]

// The accreditation counters follow the shadow: an entry counts while `active` holds, and each flip walks the hierarchy.
// Flips of a block collapse per key, so a slash and a repay of one block write nothing.
export async function syncAccreditationCounters(trx: Trx, height: number): Promise<number> {
  const differ = `${SHADOW_TABLE} s WHERE s.counted IS DISTINCT FROM s.shadow_active`
  const probe = await trx.raw(`SELECT 1 FROM ${differ} LIMIT 1`)
  if (probe.rows.length === 0) return 0
  await addAccreditationFlips(trx, height, {
    sql: `SELECT s.entry_id, CASE WHEN s.shadow_active THEN 1 ELSE -1 END FROM ${differ}`,
  })
  const moved = await trx.raw(
    `UPDATE ${SHADOW_TABLE} SET counted = shadow_active WHERE counted IS DISTINCT FROM shadow_active`
  )
  return moved.rowCount ?? 0
}

// Due at every block, after the tick of the state, so that the flips of the block's events and of the tick are written
// once. It has no state of its own.
export const countersTick: TickSource = {
  name: 'ac_counters',
  nextDue: async () => toNs(0),
  run: async (ctx, height) => {
    await syncAccreditationCounters(ctx.trx, height)
  },
}

interface LiveChild {
  id: number
  validator: number
  role: string
}

async function heldChildren(db: Db, before: number): Promise<Map<number, LiveChild>> {
  const out = new Map<number, LiveChild>()
  if (before < 1) return out
  const rows = (await db('accreditation_v')
    .where('valid_from', '<=', String(before))
    .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(before)))
    .where('deleted', false)
    .whereNotNull('validator_accreditation_id')
    .select('entry_id', 'validator_accreditation_id', 'role')) as {
    entry_id: string
    validator_accreditation_id: string
    role: string
  }[]
  for (const r of rows)
    out.set(Number(r.entry_id), {
      id: Number(r.entry_id),
      validator: Number(r.validator_accreditation_id),
      role: r.role,
    })
  return out
}

// `children` of a genesis: the live child entries the export holds minus the ones the index held, at the initial height.
// A first genesis holds none; a restart writes the entries the export adds and takes back the ones it drops or ends.
export async function seedChildren(_appState: unknown, ctx: SeedCtx): Promise<void> {
  const held = await heldChildren(ctx.trx, ctx.genesis.initialHeight - 1)
  const next = new Map<number, LiveChild>()
  for (const r of ctx.seeded(ACCREDITATION_TYPE)) {
    const validator = idOrNull(r.fields.validator_accreditation_id)
    if (r.fields.deleted === true || validator === null) continue
    next.set(Number(r.fields.id), { id: Number(r.fields.id), validator, role: String(r.fields.role) })
  }
  for (const [id, c] of next) if (!held.has(id)) addChild(ctx, c.validator, c.role, 1)
  for (const [id, c] of held) if (!next.has(id)) addChild(ctx, c.validator, c.role, -1)
}

export const u2Part: DerivedPart = { seedEffects: seedChildren, ticks: [countersTick] }

// Counter fields of an object
export type Counter = bigint

export function toNumber(value: bigint): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) throw new RangeError(`counter ${value} is beyond the safe integers`)
  return Number(value)
}

export interface CounterSelection {
  // the seven `accreditations` fields
  accreditations?: boolean
  // the seven `participations` fields
  participations?: boolean
  // `children` and its five role fields
  children?: boolean
  // `tu` and `ecosystem_slash_events`
  tu?: boolean
}

export const ACCREDITATION_FIELDS = counterFields('accreditations')
export const PARTICIPATION_FIELDS = counterFields('participations')
export const CHILDREN_FIELDS = counterFields('children')
export const TU_FIELDS = ['tu', 'ecosystem_slash_events'] as const

const metricsOf = (sel: CounterSelection): string[] => [
  ...(sel.accreditations ? ACCREDITATION_FIELDS : []),
  ...(sel.participations ? PARTICIPATION_FIELDS : []),
  ...(sel.children ? CHILDREN_FIELDS : []),
  ...(sel.tu ? TU_FIELDS : []),
]

// The counter fields of an object as its JSON carries them: numbers, `tu` as a decimal of 18 digits
export function counterBody(values: Map<string, bigint>, fields: string[]): Record<string, number | string> {
  const out: Record<string, number | string> = {}
  for (const f of fields) {
    const v = values.get(f) ?? BigInt(0)
    out[f] = f === 'tu' ? decimalOf(v) : toNumber(v)
  }
  return out
}

// The counters of the objects of one scope kind at a block, by id
export async function readScopeCounters(
  db: Db,
  kind: 'ECOSYSTEM' | 'CREDENTIAL_SCHEMA' | 'CORPORATION',
  ids: number[],
  selection: CounterSelection,
  height: number,
  head: boolean
): Promise<Map<number, Record<string, number | string>>> {
  const metrics = metricsOf(selection)
  const values = await readMetrics(db, { kind, ids, metrics }, height, head)
  return new Map(ids.map((id) => [id, counterBody(values.get(id) as Map<string, bigint>, metrics)]))
}

export type EntryCounterInput = EntryParticipation

// The counters of accreditation entries: the sub-tree counts and the children by entry, `tu` and slash events by the
// participation key
export async function readEntryCounters(
  db: Db,
  entries: EntryCounterInput[],
  height: number,
  head: boolean
): Promise<Map<number, Record<string, number | string>>> {
  const ids = entries.map((e) => e.id)
  const own = [...ACCREDITATION_FIELDS, ...CHILDREN_FIELDS]
  const byEntry = await readMetrics(db, { kind: ACCREDITATION_TYPE, ids, metrics: own }, height, head)
  const byKey = await readEntryParticipationMetrics(db, entries, [...TU_FIELDS], height, head)
  return new Map(
    entries.map((e) => [
      e.id,
      {
        ...counterBody(byEntry.get(e.id) as Map<string, bigint>, ACCREDITATION_FIELDS),
        tu: counterBody(byKey.get(e.id) as Map<string, bigint>, ['tu']).tu,
        ecosystem_slash_events: counterBody(byKey.get(e.id) as Map<string, bigint>, ['ecosystem_slash_events'])
          .ecosystem_slash_events,
        ...counterBody(byEntry.get(e.id) as Map<string, bigint>, CHILDREN_FIELDS),
      },
    ])
  )
}

// `pending_validations` of corporations: the live PENDING entries whose live validator a service entry of the corporation
// owns, at a block. The sum over the ecosystems of the pending flat view.
export async function pendingValidationCounts(
  db: Db,
  corporationIds: number[],
  height: number,
  head: boolean
): Promise<Map<number, number>> {
  const out = new Map<number, number>(corporationIds.map((id) => [id, 0]))
  if (corporationIds.length === 0) return out
  const from = tasksFrom({ height, current: head }, [...new Set(corporationIds)].map(String))
  const { rows } = await db.raw(
    `SELECT ws.corporation_id, count(*) AS n ${from.text} GROUP BY ws.corporation_id`,
    from.bindings
  )
  for (const r of rows as { corporation_id: string; n: string }[]) out.set(Number(r.corporation_id), Number(r.n))
  return out
}
