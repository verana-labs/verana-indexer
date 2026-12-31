import type { Db } from '../../src/core/types'
import { CLOSURE_TABLE, type ClosureRow } from '../../src/modules/ac/closure'

// Every row the held entries imply, from their latest versions, deleted entries included
const FULL_WALK = `WITH RECURSIVE w(entry_id, ancestor_id, depth, path) AS (
  SELECT a.entry_id, a.validator_accreditation_id, 1, ARRAY[a.entry_id, a.validator_accreditation_id]
  FROM accreditation_v a
  WHERE a.valid_to IS NULL AND a.validator_accreditation_id IS NOT NULL AND a.validator_accreditation_id <> a.entry_id
  UNION ALL
  SELECT w.entry_id, p.validator_accreditation_id, w.depth + 1, w.path || p.validator_accreditation_id
  FROM w JOIN accreditation_v p ON p.entry_id = w.ancestor_id AND p.valid_to IS NULL
  WHERE p.validator_accreditation_id IS NOT NULL AND NOT p.validator_accreditation_id = ANY (w.path)
)`

// Rows the table lacks and rows it holds that no entry implies; both 0 when the closure is complete and exact
export async function closureDifference(db: Db): Promise<{ missing: number; extra: number }> {
  const { rows } = await db.raw(
    `${FULL_WALK},
     want AS (SELECT entry_id, ancestor_id, depth FROM w)
     SELECT
       (SELECT count(*) FROM want x WHERE NOT EXISTS (
          SELECT 1 FROM ${CLOSURE_TABLE} c WHERE c.entry_id = x.entry_id AND c.ancestor_id = x.ancestor_id AND c.depth = x.depth))::int AS missing,
       (SELECT count(*) FROM ${CLOSURE_TABLE} c WHERE NOT EXISTS (
          SELECT 1 FROM want x WHERE c.entry_id = x.entry_id AND c.ancestor_id = x.ancestor_id AND c.depth = x.depth))::int AS extra`
  )
  return { missing: Number(rows[0].missing), extra: Number(rows[0].extra) }
}

// Ancestors of an entry, nearest first
export async function ancestorsOf(db: Db, entryId: number): Promise<ClosureRow[]> {
  const rows = (await db(CLOSURE_TABLE).where('entry_id', String(entryId)).orderBy('depth').select()) as {
    entry_id: string
    ancestor_id: string
    depth: number
  }[]
  return rows.map((r) => ({ entryId: Number(r.entry_id), ancestorId: Number(r.ancestor_id), depth: Number(r.depth) }))
}

// Descendants of an entry, nearest first, then by id
export async function descendantsOf(db: Db, ancestorId: number): Promise<ClosureRow[]> {
  const rows = (await db(CLOSURE_TABLE)
    .where('ancestor_id', String(ancestorId))
    .orderBy([{ column: 'depth' }, { column: 'entry_id' }])
    .select()) as { entry_id: string; ancestor_id: string; depth: number }[]
  return rows.map((r) => ({ entryId: Number(r.entry_id), ancestorId: Number(r.ancestor_id), depth: Number(r.depth) }))
}
