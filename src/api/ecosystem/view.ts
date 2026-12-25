import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { columnOf, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import type { Fields, Json } from '../../core/types'
import { readScopeCounters } from '../../modules/ac/derived/u2_counters'
import { ECOSYSTEM } from '../../modules/ec/entities'
import { vsRowsOf } from '../../modules/ec/vs_history'
import { fiatValue } from '../../modules/td/rounding'
import { countersAt } from '../exchange/counters'
import { atHeight, type Body, modifiedOf, type RouteCtx } from '../framework'
import { type GfData, versionsByOwner } from '../governance-framework/view'
import { partyCounts } from '../participants/parties'
import { liveBarCountsOfEcosystems } from '../trust-deposit/bar_rows'
import { pegOf } from '../trust-deposit/ledger'

type Row = Record<string, unknown>

export const fieldsOfRow = (row: Row): Fields => {
  const fields: Fields = {}
  for (const f of persistedFields(ECOSYSTEM)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

const time = (ns: bigint | null): string | null => (ns === null ? null : encodeTimeNs(ns, 'sub'))
const height = (h: number | null): string | null => (h === null ? null : encodeInt64(h))

// Versions of a table in force at the response block
export const versions = (ctx: RouteCtx, table: string, alias: string) =>
  atHeight(ctx.db(`${table} as ${alias}`), ctx.view, { alias, current: true })

// The identifier history rows of the ecosystems as the response block sees them, oldest first
async function historyOf(ctx: RouteCtx, ids: string[]): Promise<Map<string, Body[]>> {
  const out = new Map<string, Body[]>()
  for (const row of await vsRowsOf(ctx.db, ids, ctx.height)) {
    const list = out.get(String(row.ecosystemId)) ?? []
    list.push({
      ecosystem_id: String(row.ecosystemId),
      vs_id: String(row.vsId),
      from: time(row.from),
      from_height: height(row.fromHeight),
      until: time(row.until),
      until_height: height(row.untilHeight),
      transition_until: time(row.transitionUntil),
    })
    out.set(String(row.ecosystemId), list)
  }
  return out
}

// Schemas of each ecosystem not archived and archived at the response block
async function schemaCounts(ctx: RouteCtx, ids: string[]): Promise<Map<string, [number, number]>> {
  const rows = (await versions(ctx, 'credential_schema_v', 's')
    .whereIn('s.ecosystem_id', ids)
    .groupBy('s.ecosystem_id', 's.archived')
    .select('s.ecosystem_id', 's.archived')
    .count('* as n')) as Row[]
  const out = new Map<string, [number, number]>()
  for (const r of rows) {
    const counts = out.get(String(r.ecosystem_id)) ?? [0, 0]
    counts[r.archived === true ? 1 : 0] = Number(r.n)
    out.set(String(r.ecosystem_id), counts)
  }
  return out
}

// Acceptances of each ecosystem by the version they accepted, at the response block
async function acceptanceCounts(ctx: RouteCtx, ids: string[]): Promise<Map<string, Map<number, number>>> {
  const rows = (await versions(ctx, 'ecosystem_acceptance_v', 'a')
    .whereIn('a.ecosystem_id', ids)
    .groupBy('a.ecosystem_id', 'a.version')
    .select('a.ecosystem_id', 'a.version')
    .count('* as n')) as Row[]
  const out = new Map<string, Map<number, number>>()
  for (const r of rows) {
    const byVersion = out.get(String(r.ecosystem_id)) ?? new Map<number, number>()
    byVersion.set(Number(r.version), Number(r.n))
    out.set(String(r.ecosystem_id), byVersion)
  }
  return out
}

// Ecosystem objects for stored rows of `ecosystem_v`, derived fields read in a few queries for the whole page
export async function renderEcosystems(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  if (rows.length === 0) return []
  const ids = rows.map((r) => String(r.entry_id))
  const entryIds = [...new Set(rows.map((r) => String(r.vs_id)))]
  const entries = new Map(
    (
      (await versions(ctx, 'verifiable_service_v', 's')
        .whereIn('s.entry_id', entryIds)
        .select('s.entry_id', 's.vid', 's.corporation_id')) as Row[]
    ).map((r) => [String(r.entry_id), r])
  )
  const history = await historyOf(ctx, ids)
  const counts = await schemaCounts(ctx, ids)
  const accepted = await acceptanceCounts(ctx, ids)
  const parties = await partyCounts(ctx, ids)
  const bars = await liveBarCountsOfEcosystems(ctx, ids)
  const exchanged = await countersAt(ctx.db, 'ECOSYSTEM', ids, ctx.height)
  const counted = await readScopeCounters(
    ctx.db,
    'ECOSYSTEM',
    ids.map(Number),
    { accreditations: true, participations: true, tu: true },
    ctx.height,
    ctx.view.current
  )
  const peg = await pegOf(ctx)
  const mode: GfData = ctx.params.gf_data ?? 'NONE'
  const frameworks = await versionsByOwner(
    ctx,
    'ecosystem_id',
    new Map(rows.map((r) => [String(r.entry_id), Number(r.active_version)])),
    mode,
    ctx.params.preferred_language
  )
  const encoded = (fields: Fields, name: string): Json => {
    const field = ECOSYSTEM.fields.find((f) => f.name === name)
    return (field as NonNullable<typeof field>).encode(fields[name])
  }
  return rows.map((r) => {
    const fields = fieldsOfRow(r)
    const entry = entries.get(String(r.vs_id))
    const [active, archived] = counts.get(String(r.entry_id)) ?? [0, 0]
    const byVersion = accepted.get(String(r.entry_id)) ?? new Map<number, number>()
    const counters = counted.get(Number(r.entry_id)) as Record<string, number | string>
    return {
      id: encoded(fields, 'id'),
      vs_id: encoded(fields, 'vs_id'),
      created: encoded(fields, 'created'),
      archived: fields.archived as boolean,
      language: fields.language as string,
      active_version: fields.active_version as number,
      acceptance_deadline: encoded(fields, 'acceptance_deadline'),
      acceptances: [...byVersion.values()].reduce((sum, n) => sum + n, 0),
      acceptances_current: byVersion.get(Number(fields.active_version)) ?? 0,
      barred_corporations: bars.get(String(r.entry_id)) ?? 0,
      participant_corporations: parties.get(String(r.entry_id)) ?? 0,
      vid: entry ? String(entry.vid) : null,
      corporation_id: entry ? encodeInt64(String(entry.corporation_id)) : null,
      modified: modifiedOf(fields),
      archived_at: encoded(fields, 'archived_at'),
      deposit: encoded(fields, 'deposit'),
      ecosystem_vs_history: history.get(String(r.entry_id)) ?? [],
      issued: exchanged.get(String(r.entry_id))?.issued ?? 0,
      verified: exchanged.get(String(r.entry_id))?.verified ?? 0,
      ...counters,
      fiat_value: fiatValue(counters.tu, peg),
      active_schemas: active,
      archived_schemas: archived,
      ...(mode === 'NONE' ? {} : { versions: frameworks.get(String(r.entry_id)) ?? [] }),
    }
  })
}
