import { pgArray } from '../../core/pg_array'
import { VersionStore } from '../../core/store/store'
import { type Db, DELETED_MARKER_FIELDS } from '../../core/types'
import { type ParticipationRef, participationKey } from '../../modules/td/participation'
import type { Body } from '../framework'
import { ledgerBody, pegAtHeight } from '../trust-deposit/ledger'
import { encode, fieldsOfRow } from '../trust-deposit/view'

export const store = new VersionStore()

type Row = Record<string, unknown>

const idText = (value: unknown): string => String(value)

// The participation of many accreditations at the block, by key, in one pass: the live deposit of each key, else the latest
// deleted one; a key that never had a deposit is absent
export async function participationsAt(
  db: Db,
  refs: ParticipationRef[],
  height: number,
  joins: Map<string, { vid: string | null; corporationId: string | null; ecosystemId: string | null }>
): Promise<Map<string, Body>> {
  const out = new Map<string, Body>()
  const keys = [...new Set(refs.map(participationKey))]
  if (keys.length === 0) return out
  const rows = (
    await db.raw(
      `SELECT DISTINCT ON (k.key) v.*, k.key
       FROM participation_trust_deposit_keys k
       JOIN participation_trust_deposit_v v ON v.entry_id = k.entry_id
       WHERE k.key = ANY (?::text[]) AND v.valid_from <= ?::int8 AND (v.valid_to IS NULL OR v.valid_to > ?::int8)
       ORDER BY k.key, v.deleted ASC, v.entry_id DESC`,
      [pgArray(keys), String(height), String(height)]
    )
  ).rows as Row[]
  if (rows.length === 0) return out
  const peg = await pegAtHeight(db, height)
  for (const row of rows) {
    const f = fieldsOfRow(row)
    const join = joins.get(`${f.vs_id}/${f.schema_id}`) ?? { vid: null, corporationId: null, ecosystemId: null }
    const body: Body = {
      vs_id: idText(f.vs_id),
      schema_id: idText(f.schema_id),
      role: String(f.role),
      corporation_id: join.corporationId,
      ecosystem_id: join.ecosystemId,
      ...ledgerBody(f, peg),
      accreditation_ids: ((f.accreditation_ids as bigint[]) ?? []).map(String),
    }
    for (const name of DELETED_MARKER_FIELDS) body[name] = encode(name, f[name])
    out.set(String(row.key), body)
  }
  return out
}
