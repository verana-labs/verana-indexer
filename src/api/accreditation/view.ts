import { pgArray } from '../../core/pg_array'
import { columnOf, persistedFields, tableNames } from '../../core/store/entity_table'
import { fromDb } from '../../core/store/values'
import { type Db, type EntityDef, type Json, toRowNumber, type Version } from '../../core/types'
import { StateReads } from '../../modules/ac/derived'
import { readEntryCounters } from '../../modules/ac/derived/u2_counters'
import { ACCREDITATION } from '../../modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../modules/cs/entities'
import { participationKey } from '../../modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import { countersAt } from '../exchange/counters'
import { type Body, modifiedOf } from '../framework'
import { participationsAt, store } from './participation'
import { stateFieldsOf } from './state'

export { store }

// The stored fields the response carries; `adjusted` and the marker are named below
const STORED = persistedFields(ACCREDITATION).filter((f) => f.name !== 'adjusted' && f.name !== 'modified')

const adjustedField = ACCREDITATION.fields.find((f) => f.name === 'adjusted')

// The version a row of `accreditation_v` holds
export function versionOfRow(row: Record<string, unknown>): Version {
  const fields: Version['fields'] = {}
  for (const f of persistedFields(ACCREDITATION)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return {
    entryId: toRowNumber(row.entry_id as string),
    key: String(row.entry_id),
    validFrom: toRowNumber(row.valid_from as string),
    validTo: row.valid_to === null ? null : toRowNumber(row.valid_to as string),
    fields,
  }
}

type Row = Record<string, unknown>

// The named columns of the rows of an entity in force at the block, by entry id
async function pick(
  db: Db,
  def: EntityDef,
  ids: number[],
  height: number,
  columns: string[]
): Promise<Map<number, Row>> {
  const out = new Map<number, Row>()
  if (ids.length === 0) return out
  const rows = (await db(`${tableNames(def).versions} as v`)
    .select(['v.entry_id', ...columns.map((c) => `v.${c}`)])
    .where('v.valid_from', '<=', height)
    .where((b) => b.whereNull('v.valid_to').orWhere('v.valid_to', '>', height))
    .whereIn('v.entry_id', ids)) as Row[]
  for (const row of rows) out.set(Number(row.entry_id), row)
  return out
}

// The services (identifier, corporation) and the schemas (ecosystem) in force at the block, in one statement
async function servicesAndSchemas(
  db: Db,
  vsIds: number[],
  schemaIds: number[],
  height: number
): Promise<{ services: Map<number, Row>; schemas: Map<number, Row> }> {
  const services = new Map<number, Row>()
  const schemas = new Map<number, Row>()
  const rows = (
    await db.raw(
      `SELECT 's' AS t, v.entry_id, v.vid, v.corporation_id, NULL::int8 AS ecosystem_id
         FROM ${tableNames(VERIFIABLE_SERVICE).versions} v
         WHERE v.entry_id = ANY(?::int8[]) AND v.valid_from <= ?::int8 AND (v.valid_to IS NULL OR v.valid_to > ?::int8)
       UNION ALL
       SELECT 'c', v.entry_id, NULL, NULL, v.ecosystem_id
         FROM ${tableNames(CREDENTIAL_SCHEMA).versions} v
         WHERE v.entry_id = ANY(?::int8[]) AND v.valid_from <= ?::int8 AND (v.valid_to IS NULL OR v.valid_to > ?::int8)`,
      [pgArray(vsIds), String(height), String(height), pgArray(schemaIds), String(height), String(height)]
    )
  ).rows as Row[]
  for (const row of rows) (row.t === 's' ? services : schemas).set(Number(row.entry_id), row)
  return { services, schemas }
}

interface Join {
  vid: string | null
  corporationId: string | null
  ecosystemId: string | null
}

// The Accreditations of the response block: stored fields, the joins read at that block, the participation, the
// counters and the state, for a page at once. `head` is the response block being the last processed one.
export async function renderAccreditations(
  db: Db,
  versions: Version[],
  height: number,
  head: boolean,
  timeNs: bigint,
  state: StateReads = new StateReads(db, { height, timeNs, head })
): Promise<Body[]> {
  if (versions.length === 0) return []
  const validatorIds = [
    ...new Set(
      versions.flatMap((v) =>
        v.fields.validator_accreditation_id === null ? [] : [Number(v.fields.validator_accreditation_id)]
      )
    ),
  ]
  const validators = await pick(db, ACCREDITATION, validatorIds, height, ['vs_id'])
  const vsIds = [
    ...new Set([
      ...versions.map((v) => Number(v.fields.vs_id)),
      ...[...validators.values()].map((v) => Number(v.vs_id)),
    ]),
  ]
  const schemaIds = [...new Set(versions.map((v) => Number(v.fields.schema_id)))]
  const { services, schemas } = await servicesAndSchemas(db, vsIds, schemaIds, height)
  const joinOf = (vsId: number, schemaId: number): Join => {
    const vs = services.get(vsId)
    const schema = schemas.get(schemaId)
    return {
      vid: vs ? String(vs.vid) : null,
      corporationId: vs ? String(vs.corporation_id) : null,
      ecosystemId: schema ? String(schema.ecosystem_id) : null,
    }
  }
  const refs = versions.map((v) => ({
    vsId: Number(v.fields.vs_id),
    schemaId: Number(v.fields.schema_id),
    role: String(v.fields.role),
  }))
  const joins = new Map(refs.map((r) => [`${r.vsId}/${r.schemaId}`, joinOf(r.vsId, r.schemaId)]))
  const participations = await participationsAt(db, refs, height, joins)
  const counted = await countersAt(
    db,
    'ACCREDITATION',
    versions.map((v) => v.entryId),
    height
  )
  const counters = await readEntryCounters(
    db,
    versions.map((v, i) => ({ id: v.entryId, ...refs[i] })),
    height,
    head
  )
  const stateFields = await stateFieldsOf(
    state,
    versions.map((v) => v.entryId)
  )
  return versions.map((version, i) => {
    const f = version.fields
    const out: Body = {}
    for (const field of STORED) out[field.name] = field.encode(f[field.name])
    const own = joins.get(`${refs[i].vsId}/${refs[i].schemaId}`) as Join
    const validator =
      f.validator_accreditation_id === null ? undefined : validators.get(Number(f.validator_accreditation_id))
    const validatorOwner = validator ? joinOf(Number(validator.vs_id), refs[i].schemaId) : null
    out.vid = own.vid
    out.corporation_id = own.corporationId
    out.ecosystem_id = own.ecosystemId
    out.validator_vs_id = validator ? String(validator.vs_id) : null
    out.validator_corporation_id = validatorOwner ? validatorOwner.corporationId : null
    out.modified = modifiedOf(f)
    out.issued = counted.get(String(version.entryId))?.issued ?? 0
    out.verified = counted.get(String(version.entryId))?.verified ?? 0
    Object.assign(out, stateFields.get(version.entryId), counters.get(version.entryId))
    out.adjusted = (adjustedField?.encode(f.adjusted) ?? null) as Json
    out.participation = participations.get(participationKey(refs[i])) ?? null
    return out
  })
}

// One Accreditation of the response block
export async function renderAccreditation(
  db: Db,
  version: Version,
  height: number,
  head: boolean,
  timeNs: bigint,
  state?: StateReads
): Promise<Body> {
  return (await renderAccreditations(db, [version], height, head, timeNs, state))[0]
}
