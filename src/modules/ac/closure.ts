import { chunked, pgArray } from '../../core/pg_array'
import type { Db, Trx } from '../../core/types'

export const CLOSURE_TABLE = 'accreditation_ancestors'

export interface ClosureRow {
  entryId: number
  ancestorId: number
  // 1 = the validator
  depth: number
}

export interface EntryLink {
  id: number
  validatorId: number | null
}

// The entry at creation: its validator at depth 1 and the validator's ancestors one deeper. A deleted ancestor stays; the
// validator of an entry never changes, so a row is never rewritten. An entry that is its own ancestor adds nothing.
export async function insertEntryClosure(trx: Trx, entryId: number, validatorId: number | null): Promise<number> {
  if (validatorId === null || validatorId === entryId) return 0
  const result = await trx.raw(
    `INSERT INTO ${CLOSURE_TABLE} (entry_id, ancestor_id, depth)
     SELECT ?::int8, ?::int8, 1
     UNION ALL
     SELECT ?::int8, c.ancestor_id, c.depth + 1 FROM ${CLOSURE_TABLE} c WHERE c.entry_id = ?::int8 AND c.ancestor_id <> ?::int8
     ON CONFLICT (entry_id, ancestor_id) DO NOTHING`,
    [entryId, validatorId, entryId, validatorId, entryId]
  )
  return result.rowCount ?? 0
}

// Validators of entries the index already holds, by one read per level
async function heldValidators(db: Db, ids: number[]): Promise<Map<number, number | null>> {
  const out = new Map<number, number | null>()
  for (const part of chunked(ids)) {
    const rows = (await db('accreditation_v')
      .whereIn('entry_id', part.map(String))
      .whereNull('valid_to')
      .select('entry_id', 'validator_accreditation_id')) as {
      entry_id: string
      validator_accreditation_id: string | null
    }[]
    for (const r of rows)
      out.set(Number(r.entry_id), r.validator_accreditation_id === null ? null : Number(r.validator_accreditation_id))
  }
  return out
}

// The closure rows of a set of entries seeded together, in any order: the links of the set win, the others are read from
// the entries the index holds. A walk stops at an entry with no validator, one that is not known, or a visited id.
export async function closureRowsOf(db: Db, entries: EntryLink[]): Promise<ClosureRow[]> {
  const links = new Map<number, number | null>(entries.map((e) => [e.id, e.validatorId]))
  let missing = new Set<number>()
  for (const e of entries) if (e.validatorId !== null && !links.has(e.validatorId)) missing.add(e.validatorId)
  while (missing.size > 0) {
    const held = await heldValidators(db, [...missing])
    const next = new Set<number>()
    for (const id of missing) {
      const validator = held.get(id) ?? null
      links.set(id, validator)
      if (validator !== null && !links.has(validator)) next.add(validator)
    }
    missing = next
  }
  const rows: ClosureRow[] = []
  for (const e of entries) {
    const seen = new Set<number>([e.id])
    let cursor = e.validatorId
    for (let depth = 1; cursor !== null && !seen.has(cursor); depth++) {
      rows.push({ entryId: e.id, ancestorId: cursor, depth })
      seen.add(cursor)
      cursor = links.get(cursor) ?? null
    }
  }
  return rows
}

export async function insertClosureRows(trx: Trx, rows: ClosureRow[]): Promise<number> {
  let inserted = 0
  for (const part of chunked(rows)) {
    const result = await trx.raw(
      `INSERT INTO ${CLOSURE_TABLE} (entry_id, ancestor_id, depth)
       SELECT * FROM unnest(?::int8[], ?::int8[], ?::int4[])
       ON CONFLICT (entry_id, ancestor_id) DO NOTHING`,
      [pgArray(part.map((r) => r.entryId)), pgArray(part.map((r) => r.ancestorId)), pgArray(part.map((r) => r.depth))]
    )
    inserted += result.rowCount ?? 0
  }
  return inserted
}

// Seeded entries: genesis and the restart compare; rows already there are left alone
export async function insertSeedClosure(trx: Trx, entries: EntryLink[]): Promise<number> {
  return insertClosureRows(trx, await closureRowsOf(trx, entries))
}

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

// Adds every missing row; used after a restart compare and by the migration. Existing rows are never changed.
export async function completeClosure(db: Db | Trx): Promise<number> {
  const result = await db.raw(
    `${FULL_WALK}
     INSERT INTO ${CLOSURE_TABLE} (entry_id, ancestor_id, depth)
     SELECT entry_id, ancestor_id, depth FROM w
     ON CONFLICT (entry_id, ancestor_id) DO NOTHING`
  )
  return result.rowCount ?? 0
}
