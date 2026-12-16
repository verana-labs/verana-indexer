import { type Db, toNs } from '../types'

// Time of a block; null for a height no block has
export async function blockTimeNs(db: Db, height: number): Promise<bigint | null> {
  const row = (await db('blocks').where('height', String(height)).first('time_ns')) as { time_ns: string } | undefined
  return row ? toNs(row.time_ns) : null
}
