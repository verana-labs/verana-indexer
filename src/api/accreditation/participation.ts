import { VersionStore } from '../../core/store/store'
import { type Db, DELETED_MARKER_FIELDS, toRowNumber, type Version } from '../../core/types'
import { CREDENTIAL_SCHEMA } from '../../modules/cs/entities'
import { type ParticipationRef, participationKey } from '../../modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../modules/vs/entities'
import type { Body } from '../framework'
import { ledgerBody, pegAtHeight } from '../trust-deposit/ledger'
import { encode, fieldsOfRow } from '../trust-deposit/view'

export const store = new VersionStore()

type Row = Record<string, unknown>

// The deposit of a participation at the block: the live row, else the latest deleted one; null when the key never had one
export async function depositAt(db: Db, ref: ParticipationRef, height: number): Promise<Version | null> {
  const row = (await db('participation_trust_deposit_keys as k')
    .join('participation_trust_deposit_v as v', 'v.entry_id', 'k.entry_id')
    .where('k.key', participationKey(ref))
    .where('v.valid_from', '<=', height)
    .where((b) => b.whereNull('v.valid_to').orWhere('v.valid_to', '>', height))
    .orderBy([
      { column: 'v.deleted', order: 'asc' },
      { column: 'v.entry_id', order: 'desc' },
    ])
    .select('v.*', 'k.key')
    .first()) as Row | undefined
  if (!row) return null
  return {
    entryId: toRowNumber(row.entry_id as string),
    key: String(row.key),
    validFrom: toRowNumber(row.valid_from as string),
    validTo: row.valid_to === null ? null : toRowNumber(row.valid_to as string),
    fields: fieldsOfRow(row),
  }
}

const idText = (value: unknown): string => String(value)

// The owner of an entry and the ecosystem of a schema at the block
export async function joinsOf(
  db: Db,
  vsId: number,
  schemaId: number,
  height: number
): Promise<{ vid: string | null; corporationId: string | null; ecosystemId: string | null }> {
  const vs = await store.get(db, VERIFIABLE_SERVICE, vsId, height)
  const schema = await store.get(db, CREDENTIAL_SCHEMA, schemaId, height)
  return {
    vid: vs ? String(vs.fields.vid) : null,
    corporationId: vs ? idText(vs.fields.corporation_id) : null,
    ecosystemId: schema ? idText(schema.fields.ecosystem_id) : null,
  }
}

// ParticipationSummary of a deposit row, with the marker of the row
export async function summaryOf(db: Db, row: Version, height: number): Promise<Body> {
  const f = row.fields
  const joins = await joinsOf(db, Number(f.vs_id), Number(f.schema_id), height)
  const out: Body = {
    vs_id: idText(f.vs_id),
    schema_id: idText(f.schema_id),
    role: String(f.role),
    corporation_id: joins.corporationId,
    ecosystem_id: joins.ecosystemId,
    ...ledgerBody(f, await pegAtHeight(db, height)),
    accreditation_ids: ((f.accreditation_ids as bigint[]) ?? []).map(String),
  }
  for (const name of DELETED_MARKER_FIELDS) out[name] = encode(name, f[name])
  return out
}

// The participation of an accreditation at the block, null when the key never had a deposit
export async function participationAt(db: Db, ref: ParticipationRef, height: number): Promise<Body | null> {
  const row = await depositAt(db, ref, height)
  return row ? summaryOf(db, row, height) : null
}
