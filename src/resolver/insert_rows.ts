import type { Db } from '../core/types'

// PostgreSQL takes at most 65,535 bind parameters in a statement
const MAX_PARAMETERS = 65_535

export async function insertRows(db: Db, table: string, rows: readonly Record<string, unknown>[]): Promise<void> {
  if (rows.length === 0) return
  const perStatement = Math.max(1, Math.floor(MAX_PARAMETERS / Object.keys(rows[0]).length))
  for (let at = 0; at < rows.length; at += perStatement) await db(table).insert(rows.slice(at, at + perStatement))
}
