import { pgArray } from '../../../core/pg_array'
import type { Db } from '../../../core/types'

// An open task is a live PENDING entry whose validator entry is live and owned by the corporation, whatever the entry's
// own state, a renewal only while its window is open; read at the response block.

// The response block; `current` reads the head versions
export interface Point {
  height: number
  current: boolean
  // the time of the response block
  timeNs: bigint
}

export interface TaskRow {
  entryId: string
  schemaId: string
  ecosystemId: string
}

export interface EcosystemRange {
  // inclusive
  minId: bigint | null
  // exclusive
  maxId: bigint | null
  limit: number
}

export interface Sql {
  text: string
  bindings: string[]
}

const inForce = (at: Point, alias: string): Sql =>
  at.current
    ? { text: `${alias}.valid_to IS NULL`, bindings: [] }
    : {
        text: `${alias}.valid_from <= ?::int8 AND (${alias}.valid_to IS NULL OR ${alias}.valid_to > ?::int8)`,
        bindings: [String(at.height), String(at.height)],
      }

// The one definition of a task, for one or many corporations: the entry `a`, its validator `w`, the validator's service
// entry `ws` and the schema `s`
export function tasksFrom(at: Point, corporationIds: string[]): Sql {
  const [a, w, ws, s] = ['a', 'w', 'ws', 's'].map((alias) => inForce(at, alias))
  return {
    text: `FROM accreditation_v a
      JOIN accreditation_v w ON w.entry_id = a.validator_accreditation_id AND NOT w.deleted AND ${w.text}
      JOIN verifiable_service_v ws ON ws.entry_id = w.vs_id AND ws.corporation_id = ANY (?::int8[]) AND ${ws.text}
      JOIN credential_schema_v s ON s.entry_id = a.schema_id AND ${s.text}
      WHERE a.onboarding_state = 'PENDING' AND NOT a.deleted AND ${a.text}
        AND (a.effective_until IS NULL OR a.effective_until > ?::numeric)`,
    bindings: [
      ...w.bindings,
      pgArray(corporationIds),
      ...ws.bindings,
      ...s.bindings,
      ...a.bindings,
      at.timeNs.toString(),
    ],
  }
}

// The ids of the ecosystems that hold tasks of the corporation, ascending, inside the range
export async function ecosystemsWithTasks(
  db: Db,
  corporationId: string,
  at: Point,
  range: EcosystemRange
): Promise<string[]> {
  const from = tasksFrom(at, [corporationId])
  const text = [from.text]
  const bindings = [...from.bindings]
  if (range.minId !== null) {
    text.push('AND s.ecosystem_id >= ?::int8')
    bindings.push(range.minId.toString())
  }
  if (range.maxId !== null) {
    text.push('AND s.ecosystem_id < ?::int8')
    bindings.push(range.maxId.toString())
  }
  bindings.push(String(range.limit))
  const { rows } = await db.raw(
    `SELECT DISTINCT s.ecosystem_id ${text.join(' ')} ORDER BY s.ecosystem_id LIMIT ?::int8`,
    bindings
  )
  return (rows as { ecosystem_id: string }[]).map((r) => String(r.ecosystem_id))
}

// The tasks of the corporation in the given ecosystems, by ecosystem, schema and entry id
export async function tasksIn(db: Db, corporationId: string, at: Point, ecosystemIds: string[]): Promise<TaskRow[]> {
  if (ecosystemIds.length === 0) return []
  const from = tasksFrom(at, [corporationId])
  const { rows } = await db.raw(
    `SELECT a.entry_id, a.schema_id, s.ecosystem_id ${from.text} AND s.ecosystem_id = ANY(?::int8[])
     ORDER BY s.ecosystem_id, a.schema_id, a.entry_id`,
    [...from.bindings, pgArray(ecosystemIds)]
  )
  return (rows as Record<string, unknown>[]).map((r) => ({
    entryId: String(r.entry_id),
    schemaId: String(r.schema_id),
    ecosystemId: String(r.ecosystem_id),
  }))
}
