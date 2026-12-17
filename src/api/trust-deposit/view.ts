import type { Knex } from 'knex'
import { encodeInt64 } from '../../core/encode'
import { columnOf, itemFields, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import type { Db, Fields, Json } from '../../core/types'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../modules/td/participation'
import { atHeight, type Body, type RouteCtx } from '../framework'

type Row = Record<string, unknown>

export const DEPOSITS = 'participation_trust_deposit_v'
export const KEYS = 'participation_trust_deposit_keys'

export const depositsAt = (ctx: RouteCtx, alias = 'v'): Knex.QueryBuilder =>
  atHeight(ctx.db(`${DEPOSITS} as ${alias}`), ctx.view, { alias, current: true })

// The rows of a participation across its deposits: every entry its key has had
export const entriesOfKey = (db: Db, key: string): Knex.QueryBuilder => db(KEYS).where('key', key).select('entry_id')

export const MARKER_FIELDS = [
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
]

export const encode = (name: string, value: unknown): Json => {
  const field = itemFields(PARTICIPATION_TRUST_DEPOSIT).get(name)
  if (!field) throw new Error(`no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

// The stored fields of a row
export function fieldsOfRow(row: Row): Fields {
  const fields: Fields = {}
  for (const f of persistedFields(PARTICIPATION_TRUST_DEPOSIT)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

interface Joined {
  corporationId: string
  vid: string
  ecosystemId: string
}

// The owner and the identifier of each service entry at the response block, and the ecosystem of each schema
async function joinsOf(ctx: RouteCtx, rows: Row[]): Promise<Map<string, Joined>> {
  const out = new Map<string, Joined>()
  if (rows.length === 0) return out
  const vsIds = [...new Set(rows.map((r) => String(r.vs_id)))]
  const schemaIds = [...new Set(rows.map((r) => String(r.schema_id)))]
  const services = (await atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
    .whereIn('s.entry_id', vsIds)
    .select('s.entry_id', 's.corporation_id', 's.vid')) as Row[]
  const schemas = (await atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
    .whereIn('c.entry_id', schemaIds)
    .select('c.entry_id', 'c.ecosystem_id')) as Row[]
  const service = new Map(services.map((s) => [String(s.entry_id), s]))
  const schema = new Map(schemas.map((s) => [String(s.entry_id), s]))
  for (const r of rows) {
    const s = service.get(String(r.vs_id))
    const c = schema.get(String(r.schema_id))
    if (!s || !c) throw new Error(`deposit ${String(r.entry_id)}: its service entry or schema is not indexed`)
    out.set(`${String(r.vs_id)}/${String(r.schema_id)}`, {
      corporationId: String(s.corporation_id),
      vid: String(s.vid),
      ecosystemId: String(c.ecosystem_id),
    })
  }
  return out
}

// ParticipationTrustDeposit objects in the order of the rows. The ledger columns are stored and served with the
// ledger events.
export async function renderDeposits(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  const joins = await joinsOf(ctx, rows)
  return rows.map((row) => {
    const j = joins.get(`${String(row.vs_id)}/${String(row.schema_id)}`) as Joined
    const fields = fieldsOfRow(row)
    const out: Body = {
      id: encodeInt64(row.entry_id as string),
      vs_id: encode('vs_id', fields.vs_id),
      schema_id: encode('schema_id', fields.schema_id),
      role: fields.role as string,
      corporation_id: j.corporationId,
      ecosystem_id: j.ecosystemId,
      accreditation_ids: encode('accreditation_ids', fields.accreditation_ids),
    }
    for (const name of MARKER_FIELDS) out[name] = encode(name, fields[name])
    out.vid = j.vid
    return out
  })
}
