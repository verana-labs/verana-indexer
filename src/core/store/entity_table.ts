import { encodeBool } from '../encode/enum'
import { encodeInt64 } from '../encode/numbers'
import { encodeTimeNs } from '../encode/time'
import {
  type Db,
  DELETED_MARKER_FIELDS,
  type EntityDef,
  type FieldDef,
  type FieldEncoder,
  type Json,
  type SqlType,
} from '../types'

const IDENT = /^[a-z][a-z0-9_]*$/

const SQL_TYPE: Record<SqlType, string> = {
  text: 'text',
  int4: 'int4',
  int8: 'int8',
  time: 'numeric(21,0)',
  numeric: 'numeric',
  bool: 'bool',
  jsonb: 'jsonb',
  'text[]': 'text[]',
  'int8[]': 'int8[]',
}

const nullable =
  (fn: (v: never) => Json): FieldEncoder =>
  (v) =>
    v === null || v === undefined ? null : fn(v as never)

// DeletedMarker columns the store adds to a deletable entity unless the def declares them itself
const MARKER_DEFAULTS: Record<(typeof DELETED_MARKER_FIELDS)[number], FieldDef> = {
  deleted: { name: 'deleted', kind: 'stored', sql: 'bool', nullable: false, encode: (v) => encodeBool(v) },
  deleted_at: {
    name: 'deleted_at',
    kind: 'stored',
    sql: 'time',
    nullable: true,
    encode: nullable((v) => encodeTimeNs(BigInt(v), 'sub')),
  },
  deleted_height: {
    name: 'deleted_height',
    kind: 'stored',
    sql: 'int8',
    nullable: true,
    encode: nullable(encodeInt64),
  },
  swept_height: { name: 'swept_height', kind: 'stored', sql: 'int8', nullable: true, encode: nullable(encodeInt64) },
  end_reason: { name: 'end_reason', kind: 'stored', sql: 'text', nullable: true, encode: nullable(String) },
  deleted_tx_hash: { name: 'deleted_tx_hash', kind: 'stored', sql: 'text', nullable: true, encode: nullable(String) },
}

const MAX_IDENT = 63

export const columnOf = (f: FieldDef): string => f.column ?? f.name

const cache = new WeakMap<EntityDef, FieldDef[]>()
const itemFieldCache = new WeakMap<EntityDef, Map<string, FieldDef>>()

// The persisted fields of an entity: stored and item-driven fields, then the DeletedMarker fields when deletable
export function persistedFields(def: EntityDef): FieldDef[] {
  const hit = cache.get(def)
  if (hit) return hit
  const own = def.fields.filter((f) => f.kind === 'stored' || f.kind === 'item')
  const names = new Set<string>()
  const columns = new Set<string>()
  for (const f of own) {
    const column = columnOf(f)
    if (!IDENT.test(f.name)) throw new Error(`${def.type}: invalid field name "${f.name}"`)
    if (!IDENT.test(column)) throw new Error(`${def.type}: invalid column name "${column}"`)
    if (column.length > MAX_IDENT) throw new Error(`${def.type}: column ${column} is longer than ${MAX_IDENT} bytes`)
    if (['entry_id', 'valid_from', 'valid_to'].includes(column))
      throw new Error(`${def.type}: reserved field ${f.name}`)
    if (names.has(f.name) || columns.has(column)) throw new Error(`${def.type}: field ${f.name} declared twice`)
    names.add(f.name)
    columns.add(column)
  }
  const out = [...own]
  if (def.deletable) for (const name of DELETED_MARKER_FIELDS) if (!names.has(name)) out.push(MARKER_DEFAULTS[name])
  cache.set(def, out)
  return out
}

// Fields an item may carry for the entity: the persisted ones plus derived and proxied declarations
export function itemFields(def: EntityDef): Map<string, FieldDef> {
  const hit = itemFieldCache.get(def)
  if (hit) return hit
  const map = new Map<string, FieldDef>()
  for (const f of def.fields) map.set(f.name, f)
  for (const f of persistedFields(def)) if (!map.has(f.name)) map.set(f.name, f)
  itemFieldCache.set(def, map)
  return map
}

export interface EntityTableNames {
  versions: string
  keys: string
}

export function tableNames(def: EntityDef): EntityTableNames {
  if (!IDENT.test(def.table)) throw new Error(`${def.type}: invalid table name "${def.table}"`)
  return { versions: `${def.table}_v`, keys: `${def.table}_keys` }
}

export const hasKeysTable = (def: EntityDef): boolean => def.key.kind !== 'chain_id'

const q = (name: string): string => `"${name}"`

// DDL of the version table and, for keys that are not the on-chain id, the key map
export function entityTableSql(def: EntityDef): string[] {
  const names = tableNames(def)
  const columns = persistedFields(def).map((f) => {
    const notNull = f.nullable ? '' : ' NOT NULL'
    const fallback = f.name === 'deleted' && !f.nullable ? ' DEFAULT false' : ''
    return `  ${q(columnOf(f))} ${SQL_TYPE[f.sql]}${notNull}${fallback}`
  })
  const out = [
    `CREATE TABLE ${q(names.versions)} (
  entry_id int8 NOT NULL,
  valid_from int8 NOT NULL,
  valid_to int8,
${columns.join(',\n')},
  PRIMARY KEY (entry_id, valid_from)
)`,
    `CREATE INDEX ${q(`${names.versions}_cur_idx`)} ON ${q(names.versions)} (entry_id) WHERE valid_to IS NULL`,
    `CREATE INDEX ${q(`${names.versions}_from_idx`)} ON ${q(names.versions)} (valid_from)`,
  ]
  if (hasKeysTable(def)) {
    out.push(
      `CREATE TABLE ${q(names.keys)} (
  key text NOT NULL,
  entry_id int8 PRIMARY KEY,
  live bool NOT NULL DEFAULT true,
  created_height int8,
  ended_height int8
)`,
      `CREATE UNIQUE INDEX ${q(`${names.keys}_live_idx`)} ON ${q(names.keys)} (key) WHERE live`,
      `CREATE INDEX ${q(`${names.keys}_key_idx`)} ON ${q(names.keys)} (key, entry_id)`
    )
  }
  return out
}

// Modules call these from their own migrations
export async function createEntityTables(db: Db, def: EntityDef): Promise<void> {
  for (const statement of entityTableSql(def)) await db.raw(statement)
}

export async function dropEntityTables(db: Db, def: EntityDef): Promise<void> {
  const names = tableNames(def)
  await db.raw(`DROP TABLE IF EXISTS ${q(names.versions)}`)
  if (hasKeysTable(def)) await db.raw(`DROP TABLE IF EXISTS ${q(names.keys)}`)
}

export const quoteIdent = q
