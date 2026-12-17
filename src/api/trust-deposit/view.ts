import type { Knex } from 'knex'
import { encodeInt64 } from '../../core/encode'
import { columnOf, itemFields, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import { type Db, DELETED_MARKER_FIELDS, type EntityDef, type Fields, type Json } from '../../core/types'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../modules/td/participation'
import { SANCTION_TABLE } from '../../modules/td/sanction_rows'
import { atHeight, type Body, type RouteCtx } from '../framework'
import { liveBarsOf } from './bar_rows'
import { dec, ledgerBody, pegOf, type RepayAmount, type Row, repayAmounts, timeOrNull } from './ledger'
import { barredCorporations } from './td_rows'

export const DEPOSITS = 'participation_trust_deposit_v'
export const KEYS = 'participation_trust_deposit_keys'

export const depositsAt = (ctx: RouteCtx, alias = 'v'): Knex.QueryBuilder =>
  atHeight(ctx.db(`${DEPOSITS} as ${alias}`), ctx.view, { alias, current: true })

// The rows of a participation across its deposits: every entry its key has had
export const entriesOfKey = (db: Db, key: string): Knex.QueryBuilder => db(KEYS).where('key', key).select('entry_id')

// A field of an entity as the API shows it
export const encodeOf = (entity: EntityDef, name: string, value: unknown): Json => {
  const field = itemFields(entity).get(name)
  if (!field) throw new Error(`no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

// The stored fields of a row of an entity
export function fieldsOf(entity: EntityDef, row: Row): Fields {
  const fields: Fields = {}
  for (const f of persistedFields(entity)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return fields
}

export const encode = (name: string, value: unknown): Json => encodeOf(PARTICIPATION_TRUST_DEPOSIT, name, value)

export const fieldsOfRow = (row: Row): Fields => fieldsOf(PARTICIPATION_TRUST_DEPOSIT, row)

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

const keyOf = (r: Row): string => `${String(r.vs_id)}/${String(r.schema_id)}/${String(r.role)}`

interface Last {
  slashed: Row | undefined
  repaid: Row | undefined
}

// The latest ecosystem slash and participation-form repayment of each participation, across its deposit rows
async function lastOfKeys(ctx: RouteCtx, rows: Row[]): Promise<Map<string, Last>> {
  const out = new Map<string, Last>()
  const keys = [...new Map(rows.map((r) => [keyOf(r), r])).values()]
  if (keys.length === 0) return out
  const tuples = keys.map(() => '(?::int8, ?::int8, ?)').join(', ')
  const { rows: found } = (await ctx.db.raw(
    `SELECT DISTINCT ON (vs_id, schema_id, role, kind) vs_id, schema_id, role, kind, height, time_ns
     FROM ${SANCTION_TABLE}
     WHERE kind IN ('ECOSYSTEM_SLASH', 'REPAYMENT') AND height <= ? AND (vs_id, schema_id, role) IN (${tuples})
     ORDER BY vs_id, schema_id, role, kind, id DESC`,
    [String(ctx.height), ...keys.flatMap((r) => [String(r.vs_id), String(r.schema_id), String(r.role)])]
  )) as { rows: Row[] }
  for (const f of found) {
    const key = keyOf(f)
    const entry = out.get(key) ?? { slashed: undefined, repaid: undefined }
    if (f.kind === 'ECOSYSTEM_SLASH') entry.slashed = f
    else entry.repaid = f
    out.set(key, entry)
  }
  return out
}

interface Sums {
  slashedTu: string
  slashedFiat: string
  repaidTu: string
  repaidFiat: string
}

// The sums of each deposit row; a deposit created again restarts them
async function sumsOfRows(ctx: RouteCtx, rows: Row[]): Promise<Map<string, Sums>> {
  const out = new Map<string, Sums>()
  const ids = rows.map((r) => String(r.entry_id))
  if (ids.length === 0) return out
  const found = (await ctx
    .db(SANCTION_TABLE)
    .whereIn('ptd_entry_id', ids)
    .whereIn('kind', ['ECOSYSTEM_SLASH', 'REPAYMENT'])
    .where('height', '<=', String(ctx.height))
    .groupBy('ptd_entry_id', 'kind')
    .select('ptd_entry_id', 'kind')
    .sum({ tu: 'tu_amount', fiat: 'slashed_fiat', dtu: 'debt_tu', dfiat: 'debt_fiat' })) as Row[]
  const zero = dec('0')
  for (const f of found) {
    const key = String(f.ptd_entry_id)
    const sums = out.get(key) ?? { slashedTu: zero, slashedFiat: zero, repaidTu: zero, repaidFiat: zero }
    if (f.kind === 'ECOSYSTEM_SLASH') {
      sums.slashedTu = dec(f.tu ?? '0')
      sums.slashedFiat = dec(f.fiat ?? '0')
    } else {
      sums.repaidTu = dec(f.dtu ?? '0')
      sums.repaidFiat = dec(f.dfiat ?? '0')
    }
    out.set(key, sums)
  }
  return out
}

interface Extras {
  last: Map<string, Last>
  sums: Map<string, Sums>
  barredOwners: Set<string>
  bars: Set<string>
  repay: RepayAmount
}

// ParticipationSummary objects in the order of the rows, or the whole ParticipationTrustDeposit with `full`. The ledger
// is stored and read at the response block; the peg is the one in force after it.
export async function renderDeposits(ctx: RouteCtx, rows: Row[], options: { full?: boolean } = {}): Promise<Body[]> {
  const full = options.full !== false
  const joins = await joinsOf(ctx, rows)
  const peg = rows.length === 0 ? '' : await pegOf(ctx)
  let extras: Extras | null = null
  if (full && rows.length > 0) {
    const owners = [...new Set([...joins.values()].map((j) => j.corporationId))]
    const [last, sums, barredOwners, bars, repay] = await Promise.all([
      lastOfKeys(ctx, rows),
      sumsOfRows(ctx, rows),
      barredCorporations(ctx, owners),
      liveBarsOf(
        ctx,
        [...joins.values()].map((j) => ({ ecosystemId: j.ecosystemId, corporationId: j.corporationId }))
      ),
      repayAmounts(ctx),
    ])
    extras = { last, sums, barredOwners, bars, repay }
  }
  return rows.map((row) => {
    const j = joins.get(`${String(row.vs_id)}/${String(row.schema_id)}`) as Joined
    const fields = fieldsOfRow(row)
    const out: Body = {}
    if (full) out.id = encodeInt64(row.entry_id as string)
    out.vs_id = encode('vs_id', fields.vs_id)
    out.schema_id = encode('schema_id', fields.schema_id)
    out.role = fields.role as string
    out.corporation_id = j.corporationId
    out.ecosystem_id = j.ecosystemId
    Object.assign(out, ledgerBody(row, peg))
    out.accreditation_ids = encode('accreditation_ids', fields.accreditation_ids)
    for (const name of DELETED_MARKER_FIELDS) out[name] = encode(name, fields[name])
    if (extras) {
      const last = extras.last.get(keyOf(row))
      const sums = extras.sums.get(String(row.entry_id))
      const zero = dec('0')
      out.vid = j.vid
      out.last_slashed = timeOrNull(last?.slashed?.time_ns)
      out.last_slashed_height = last?.slashed ? encodeInt64(last.slashed.height as string) : null
      out.last_repaid = timeOrNull(last?.repaid?.time_ns)
      out.last_repaid_height = last?.repaid ? encodeInt64(last.repaid.height as string) : null
      out.slashed_tu = sums?.slashedTu ?? zero
      out.slashed_fiat = sums?.slashedFiat ?? zero
      out.repaid_tu = sums?.repaidTu ?? zero
      out.repaid_fiat = sums?.repaidFiat ?? zero
      out.corporation_barred = extras.barredOwners.has(j.corporationId)
      out.ecosystem_barred = extras.bars.has(`${j.ecosystemId}/${j.corporationId}`)
      out.repay_amount = extras.repay(row.unrepaid_slash, row.unrepaid_fiat, row.deleted === true)
    }
    return out
  })
}

// The live deposit of each key at the response block, else the latest deleted one; keys without a deposit are absent
export async function latestDeposits(ctx: RouteCtx, keys: string[]): Promise<Map<string, Row>> {
  const out = new Map<string, Row>()
  const wanted = [...new Set(keys)]
  if (wanted.length === 0) return out
  const rows = (await depositsAt(ctx)
    .join(`${KEYS} as k`, 'k.entry_id', 'v.entry_id')
    .whereIn('k.key', wanted)
    .orderBy([
      { column: 'v.deleted', order: 'desc' },
      { column: 'v.deleted_height', order: 'asc' },
      { column: 'v.entry_id', order: 'asc' },
    ])
    .select('v.*', 'k.key as participation_key')) as Row[]
  // the last row of each key in this order is the live one, else the latest deleted
  for (const r of rows) out.set(String(r.participation_key), r)
  return out
}
