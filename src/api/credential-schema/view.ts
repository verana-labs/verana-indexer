import { encodeInt64 } from '../../core/encode'
import { blockTimeNs } from '../../core/store/block_time'
import { columnOf, persistedFields } from '../../core/store/entity_table'
import { VersionStore } from '../../core/store/store'
import { fromDb } from '../../core/store/values'
import { type Db, type Fields, toRowNumber, type Version } from '../../core/types'
import { activeRootsAt } from '../../modules/ac/derived'
import { readScopeCounters } from '../../modules/ac/derived/u2_counters'
import { CREDENTIAL_SCHEMA } from '../../modules/cs/entities'
import { jsonSchemasOf } from '../../modules/cs/json_store'
import { countersAt } from '../exchange/counters'
import { type Body, modifiedOf } from '../framework'

export const store = new VersionStore()

export function versionOfRow(row: Record<string, unknown>): Version {
  const fields: Fields = {}
  for (const f of persistedFields(CREDENTIAL_SCHEMA)) fields[f.name] = fromDb(f.sql, row[columnOf(f)])
  return {
    entryId: toRowNumber(row.entry_id as string),
    key: String(row.entry_id),
    validFrom: toRowNumber(row.valid_from as string),
    validTo: row.valid_to === null ? null : toRowNumber(row.valid_to as string),
    fields,
  }
}

const SERVED = CREDENTIAL_SCHEMA.fields.filter((f) => f.kind !== 'item' && f.name !== 'json_schema')

// CredentialSchema objects, in the order of `versions`, as of the response block
export async function renderSchemas(db: Db, versions: Version[], height: number, head: boolean): Promise<Body[]> {
  const json = await jsonSchemasOf(
    db,
    versions.map((v) => v.entryId),
    height
  )
  const counted = await countersAt(
    db,
    'CREDENTIAL_SCHEMA',
    versions.map((v) => v.entryId),
    height
  )
  const timeNs = await blockTimeNs(db, height)
  const active =
    timeNs === null
      ? new Map<number, number | null>()
      : await activeRootsAt(
          db,
          new Map(
            versions.map((v) => [
              v.entryId,
              ((v.fields.root_accreditation_ids as unknown[] | undefined) ?? []).map(Number),
            ])
          ),
          { height, timeNs }
        )
  const derived = await readScopeCounters(
    db,
    'CREDENTIAL_SCHEMA',
    versions.map((v) => v.entryId),
    { accreditations: true, participations: true, tu: true },
    height,
    head
  )
  return versions.map((v) => {
    const out: Body = {}
    for (const f of SERVED) out[f.name] = f.encode(v.fields[f.name])
    out.json_schema = json.get(v.entryId) ?? null
    out.modified = modifiedOf(v.fields)
    out.issued = counted.get(String(v.entryId))?.issued ?? 0
    out.verified = counted.get(String(v.entryId))?.verified ?? 0
    const root = active.get(v.entryId) ?? null
    out.active_root_accreditation_id = root === null ? null : encodeInt64(root)
    Object.assign(out, derived.get(v.entryId))
    return out
  })
}
