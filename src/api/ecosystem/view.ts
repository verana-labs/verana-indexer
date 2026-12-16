import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { columnOf, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import type { Fields, Json } from '../../core/types'
import { ECOSYSTEM } from '../../modules/ec/entities'
import { vsRowsOf } from '../../modules/ec/vs_history'
import { atHeight, type Body, modifiedOf, type RouteCtx } from '../framework'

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
  const encoded = (fields: Fields, name: string): Json => {
    const field = ECOSYSTEM.fields.find((f) => f.name === name)
    return (field as NonNullable<typeof field>).encode(fields[name])
  }
  return rows.map((r) => {
    const fields = fieldsOfRow(r)
    const entry = entries.get(String(r.vs_id))
    const [active, archived] = counts.get(String(r.entry_id)) ?? [0, 0]
    return {
      id: encoded(fields, 'id'),
      vs_id: encoded(fields, 'vs_id'),
      created: encoded(fields, 'created'),
      archived: fields.archived as boolean,
      language: fields.language as string,
      active_version: fields.active_version as number,
      acceptance_deadline: encoded(fields, 'acceptance_deadline'),
      vid: entry ? String(entry.vid) : null,
      corporation_id: entry ? encodeInt64(String(entry.corporation_id)) : null,
      modified: modifiedOf(fields),
      archived_at: encoded(fields, 'archived_at'),
      deposit: encoded(fields, 'deposit'),
      ecosystem_vs_history: history.get(String(r.entry_id)) ?? [],
      active_schemas: active,
      archived_schemas: archived,
    }
  })
}
