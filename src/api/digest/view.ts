import { encodeInt64 } from '../../core/encode'
import { columnOf, itemFields, persistedFields } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import type { Fields, Json, Version } from '../../core/types'
import { toRowNumber } from '../../core/types'
import { DIGEST } from '../../modules/di/entities'
import { atHeight, type Body, type RouteCtx } from '../framework'

type Row = Record<string, unknown>

export const versionOfRow = (row: Row): Version => {
  const fields: Fields = {}
  for (const f of persistedFields(DIGEST)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return {
    entryId: toRowNumber(row.entry_id as string),
    key: String(fields.digest),
    validFrom: toRowNumber(row.valid_from as string),
    validTo: row.valid_to === null ? null : toRowNumber(row.valid_to as string),
    fields,
  }
}

const encode = (name: string, value: unknown): Json => {
  const field = itemFields(DIGEST).get(name)
  if (!field) throw new Error(`Digest has no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

// Every row of a digest at the response block, oldest first
export async function rowsOfDigest(ctx: RouteCtx, digest: string): Promise<Version[]> {
  const rows = (await atHeight(ctx.db('digest_v as d'), ctx.view, { alias: 'd', current: true })
    .where('d.digest', digest)
    .orderBy('d.entry_id')
    .select('d.*')) as Row[]
  return rows.map(versionOfRow)
}

// The live row, else the latest ended one
export function entryOf(rows: Version[]): Version | null {
  const live = rows.find((r) => r.fields.deleted !== true)
  return live ?? rows[rows.length - 1] ?? null
}

// The owner and identifier of each entry and the ecosystem of each schema, at the response block
async function joinsOf(ctx: RouteCtx, versions: Version[]) {
  const vsIds = [...new Set(versions.map((v) => String(v.fields.vs_id)))]
  const schemaIds = [
    ...new Set(versions.flatMap((v) => (v.fields.schema_id === null ? [] : [String(v.fields.schema_id)]))),
  ]
  const services =
    vsIds.length === 0
      ? []
      : ((await atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
          .whereIn('s.entry_id', vsIds)
          .select('s.entry_id', 's.corporation_id', 's.vid')) as Row[])
  const schemas =
    schemaIds.length === 0
      ? []
      : ((await atHeight(ctx.db('credential_schema_v as c'), ctx.view, { alias: 'c', current: true })
          .whereIn('c.entry_id', schemaIds)
          .select('c.entry_id', 'c.ecosystem_id')) as Row[])
  return {
    service: new Map(services.map((s) => [String(s.entry_id), s])),
    schema: new Map(schemas.map((s) => [String(s.entry_id), s])),
  }
}

const STORED = [
  'digest',
  'vs_id',
  'schema_id',
  'created',
  'revoked',
  'expires',
  'source',
  'created_height',
  'anchoring_record_id',
  'creation_fee',
  'revoked_height',
  'revoked_tx_hash',
  'revoked_by_corporation_id',
  'revoked_accreditation_id',
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
]

// Digest objects in the order of `versions`, with the joins read at the response block
export async function renderDigests(ctx: RouteCtx, versions: Version[]): Promise<Body[]> {
  const joins = await joinsOf(ctx, versions)
  return versions.map((v) => {
    const service = joins.service.get(String(v.fields.vs_id))
    if (!service) throw new Error(`digest ${v.entryId}: its entry ${String(v.fields.vs_id)} is not indexed`)
    const schema = v.fields.schema_id === null ? null : joins.schema.get(String(v.fields.schema_id))
    if (v.fields.schema_id !== null && !schema)
      throw new Error(`digest ${v.entryId}: its schema ${String(v.fields.schema_id)} is not indexed`)
    const out: Body = {
      id: encodeInt64(v.entryId),
      vid: String(service.vid),
      corporation_id: encodeInt64(service.corporation_id as string),
      ecosystem_id: schema ? encodeInt64(schema.ecosystem_id as string) : null,
    }
    for (const name of STORED) out[name] = encode(name, v.fields[name])
    return Object.fromEntries(
      [
        'id',
        'digest',
        'vs_id',
        'vid',
        'corporation_id',
        'schema_id',
        'ecosystem_id',
        ...STORED.filter((n) => !['digest', 'vs_id', 'schema_id'].includes(n)),
      ].map((n) => [n, out[n]])
    )
  })
}
