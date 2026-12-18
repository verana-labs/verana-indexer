import { chunked, pgArray } from '../../core/pg_array'
import type { Db, Trx } from '../../core/types'
import { type ParticipationRef, participationKey } from '../td/participation'

export const PARTICIPATION_KEY_TABLE = 'participation_metric_keys'

// The metric kind of the participation key: the `tu` and `ecosystem_slash_events` of the ACCREDITATION scope are written
// under it once per event, and every entry of the key reads them through it
export const PARTICIPATION_KEY_KIND = 'PARTICIPATION_KEY'

// The ids of the keys, allocated in the order given for the ones the table does not hold (one above the highest): the
// same event order gives the same ids on a replay
export async function participationKeyIds(trx: Trx, refs: ParticipationRef[]): Promise<Map<string, number>> {
  const unique = [...new Map(refs.map((r) => [participationKey(r), r])).values()]
  for (const part of chunked(unique)) {
    await trx.raw(
      `WITH want AS (
         SELECT * FROM unnest(?::int8[], ?::int8[], ?::text[]) WITH ORDINALITY AS w(vs_id, schema_id, role, ord)
       ), fresh AS (
         SELECT w.* FROM want w WHERE NOT EXISTS (
           SELECT 1 FROM ${PARTICIPATION_KEY_TABLE} k WHERE k.vs_id = w.vs_id AND k.schema_id = w.schema_id AND k.role = w.role)
       )
       INSERT INTO ${PARTICIPATION_KEY_TABLE} (id, vs_id, schema_id, role)
       SELECT (SELECT COALESCE(max(id), 0) FROM ${PARTICIPATION_KEY_TABLE}) + row_number() OVER (ORDER BY ord),
              vs_id, schema_id, role FROM fresh
       ON CONFLICT (vs_id, schema_id, role) DO NOTHING`,
      [pgArray(part.map((r) => r.vsId)), pgArray(part.map((r) => r.schemaId)), pgArray(part.map((r) => r.role))]
    )
  }
  const found = await knownParticipationKeyIds(trx, unique)
  for (const r of unique)
    if (!found.has(participationKey(r))) throw new Error(`participation key ${participationKey(r)} was not allocated`)
  return found
}

// The ids of the keys that have one; a key with no metric yet is absent
export async function knownParticipationKeyIds(db: Db, refs: ParticipationRef[]): Promise<Map<string, number>> {
  const out = new Map<string, number>()
  const unique = [...new Map(refs.map((r) => [participationKey(r), r])).values()]
  for (const part of chunked(unique)) {
    const { rows } = await db.raw(
      `SELECT k.id, k.vs_id, k.schema_id, k.role
       FROM unnest(?::int8[], ?::int8[], ?::text[]) AS w(vs_id, schema_id, role)
       JOIN ${PARTICIPATION_KEY_TABLE} k ON k.vs_id = w.vs_id AND k.schema_id = w.schema_id AND k.role = w.role`,
      [pgArray(part.map((r) => r.vsId)), pgArray(part.map((r) => r.schemaId)), pgArray(part.map((r) => r.role))]
    )
    for (const r of rows as { id: string; vs_id: string; schema_id: string; role: string }[])
      out.set(participationKey({ vsId: Number(r.vs_id), schemaId: Number(r.schema_id), role: r.role }), Number(r.id))
  }
  return out
}
