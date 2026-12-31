import { encodeTimeNs } from '../../core/encode'
import {
  cumulativeColumn,
  deltaColumn,
  GRANULARITIES,
  SCOPE_KINDS,
  STAT_METRIC_NAMES,
  STAT_METRICS,
} from '../../modules/stats/metrics'
import type { StatsRow } from '../../modules/stats/read'
import { decimalOfText } from '../../modules/td/decimal'
import { badRequest, enumParser, notFound, type RouteCtx } from '../framework'

export const entityTypeParser = enumParser(SCOPE_KINDS)
export const granularityParser = enumParser(GRANULARITIES)

const TABLES: Record<string, string> = {
  ECOSYSTEM: 'ecosystem_v',
  CREDENTIAL_SCHEMA: 'credential_schema_v',
  ACCREDITATION: 'accreditation_v',
  CORPORATION: 'corporation_v',
  VERIFIABLE_SERVICE: 'verifiable_service_v',
}

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER)

// The numeric id of a scope: 0 for GLOBAL, which takes no id; every other type needs one
export function scopeId(kind: string, id: bigint | undefined): bigint {
  if (kind === 'GLOBAL') {
    if (id !== undefined) throw badRequest('entity_id must be absent for GLOBAL')
    return BigInt(0)
  }
  if (id === undefined) throw badRequest(`entity_id is required for ${kind}`)
  return id
}

// The entities of a type that exist at the response block, deleted entries included
export async function existingIds(ctx: RouteCtx, kind: string, ids: bigint[]): Promise<Set<string>> {
  const found = new Set<string>()
  const table = TABLES[kind]
  if (table === undefined) return new Set(ids.map(String))
  const usable = ids.filter((i) => i <= MAX_SAFE).map(String)
  if (usable.length === 0) return found
  const rows = (await ctx
    .db(table)
    .whereIn('entry_id', usable)
    .where('valid_from', '<=', ctx.height)
    .distinct('entry_id')) as { entry_id: string }[]
  for (const r of rows) found.add(String(r.entry_id))
  return found
}

// 404 unless every id names an entity at the response block
export async function requireEntities(ctx: RouteCtx, kind: string, ids: bigint[]): Promise<void> {
  if (kind === 'GLOBAL') return
  const found = await existingIds(ctx, kind, ids)
  for (const id of ids) if (!found.has(id.toString())) throw notFound(`no ${kind} ${id} at the response block`)
}

const DECIMAL = new Map(STAT_METRICS.map((m) => [m.name, m.decimal]))

// A counter is a JSON number, a trust unit sum a decimal string with 18 digits
const valueOfText = (decimal: boolean, text: string): number | string => (decimal ? decimalOfText(text) : Number(text))

export const metricValue = (metric: string, value: bigint): number | string =>
  valueOfText(DECIMAL.get(metric) === true, value.toString())

const COLUMNS = STAT_METRICS.map((m) => ({
  decimal: m.decimal,
  cumulative: cumulativeColumn(m.name),
  delta: deltaColumn(m.name),
  cumulativeField: `cumulative_${m.name}`,
  deltaField: `delta_${m.name}`,
}))

// A statistics row as the database returned it, every number as text
export function renderStatsText(raw: Record<string, string>): Record<string, unknown> {
  const out: Record<string, unknown> = {
    id: raw.id,
    granularity: raw.granularity,
    timestamp: encodeTimeNs(BigInt(raw.bucket_ns), 'seconds'),
    entity_type: raw.entity_type,
    entity_id: raw.entity_type === 'GLOBAL' ? null : raw.entity_id,
  }
  for (const c of COLUMNS) {
    out[c.cumulativeField] = valueOfText(c.decimal, raw[c.cumulative])
    out[c.deltaField] = valueOfText(c.decimal, raw[c.delta])
  }
  return out
}

const JSON_COLUMNS = COLUMNS.map((c) => ({
  decimal: c.decimal,
  cumulative: c.cumulative,
  delta: c.delta,
  cumulativeKey: `,${JSON.stringify(c.cumulativeField)}:`,
  deltaKey: `,${JSON.stringify(c.deltaField)}:`,
  cumulativeField: c.cumulativeField,
  deltaField: c.deltaField,
}))

function counterJson(field: string, text: string): string {
  const n = Number(text)
  if (!Number.isSafeInteger(n)) throw new TypeError(`number at "${field}" is not a safe value`)
  return String(n)
}

// The JSON text of renderStatsText(raw), built without the intermediate object
export function renderStatsJson(raw: Record<string, string>): string {
  let out = `{"id":${JSON.stringify(raw.id)},"granularity":${JSON.stringify(raw.granularity)},"timestamp":${JSON.stringify(
    encodeTimeNs(BigInt(raw.bucket_ns), 'seconds')
  )},"entity_type":${JSON.stringify(raw.entity_type)},"entity_id":${
    raw.entity_type === 'GLOBAL' ? 'null' : JSON.stringify(raw.entity_id)
  }`
  for (const c of JSON_COLUMNS) {
    out += c.cumulativeKey
    out += c.decimal ? `"${decimalOfText(raw[c.cumulative])}"` : counterJson(c.cumulativeField, raw[c.cumulative])
    out += c.deltaKey
    out += c.decimal ? `"${decimalOfText(raw[c.delta])}"` : counterJson(c.deltaField, raw[c.delta])
  }
  return `${out}}`
}

export function renderStatsEntry(row: StatsRow): Record<string, unknown> {
  const raw: Record<string, string> = {
    id: String(row.id),
    granularity: row.granularity,
    bucket_ns: row.bucketNs.toString(),
    entity_type: row.entityType,
    entity_id: String(row.entityId),
  }
  for (const m of STAT_METRIC_NAMES) {
    raw[cumulativeColumn(m)] = row.cumulative[m].toString()
    raw[deltaColumn(m)] = row.delta[m].toString()
  }
  return renderStatsText(raw)
}

export function renderTotal(delta: Record<string, bigint>): Record<string, unknown> {
  const out: Record<string, unknown> = {}
  for (const m of STAT_METRICS) out[`delta_${m.name}`] = metricValue(m.name, delta[m.name])
  return out
}

// An id above the safe integers names nothing
export function safeId(id: bigint): number {
  if (id > MAX_SAFE) throw notFound('no such entity')
  return Number(id)
}
