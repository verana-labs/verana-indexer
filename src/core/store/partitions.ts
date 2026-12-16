import type { Trx } from '../types'
import { quoteIdent } from './entity_table'

export const PARTITIONED_TABLES = ['blocks', 'txs'] as const

export function partitionBounds(height: number, step: number): { from: number; to: number } {
  if (!Number.isSafeInteger(height) || height < 0) throw new RangeError(`invalid height ${height}`)
  if (!Number.isSafeInteger(step) || step <= 0) throw new RangeError(`invalid partition step ${step}`)
  const from = Math.floor(height / step) * step
  return { from, to: from + step }
}

export const partitionName = (table: string, from: number): string => `${table}_p${from}`

// Creates, inside the caller's transaction, the partition of `table` that holds `height`; a rollback removes it
export async function ensurePartition(trx: Trx, table: string, height: number, step: number): Promise<string> {
  const { from, to } = partitionBounds(height, step)
  const name = partitionName(table, from)
  await trx.raw(
    `CREATE TABLE IF NOT EXISTS ${quoteIdent(name)} PARTITION OF ${quoteIdent(table)} FOR VALUES FROM (${from}) TO (${to})`
  )
  return name
}

export async function ensureBlockPartitions(trx: Trx, height: number, step: number): Promise<void> {
  for (const table of PARTITIONED_TABLES) await ensurePartition(trx, table, height, step)
}
