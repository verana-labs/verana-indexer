import type { Db } from '../core/types'
import { toRowNumber } from '../core/types'

export interface EcsVersion {
  dids: string[]
  fromHeight: number
}

// The configured list: whitespace or comma separated, no repeats, sorted
export function parseEcsWhitelist(text: string | undefined): string[] {
  const dids = (text ?? '').split(/[\s,]+/).filter((d) => d !== '')
  return [...new Set(dids)].sort()
}

const same = (a: readonly string[], b: readonly string[]): boolean =>
  a.length === b.length && a.every((d, i) => d === b[i])

// A configuration that differs from the latest version opens a new one at `fromHeight`, the next block to process
export async function syncEcsWhitelist(db: Db, configured: readonly string[], fromHeight: number): Promise<boolean> {
  const dids = [...new Set(configured)].sort()
  const latest = (await db('ecs_whitelist_version').orderBy('from_height', 'desc').first()) as
    | { from_height: string; dids: string[] }
    | undefined
  if (latest && same(latest.dids, dids)) return false
  if (latest && toRowNumber(latest.from_height) >= fromHeight) {
    // the previous start never processed a block with it
    await db('ecs_whitelist_version').where('from_height', String(latest.from_height)).delete()
  }
  await db('ecs_whitelist_version').insert({ from_height: String(fromHeight), dids: [...dids] })
  return true
}

// The version in force at `height`; null before the first one
export async function ecsWhitelistAt(db: Db, height: number): Promise<EcsVersion | null> {
  const row = (await db('ecs_whitelist_version')
    .where('from_height', '<=', String(height))
    .orderBy('from_height', 'desc')
    .first()) as { from_height: string; dids: string[] } | undefined
  return row ? { dids: row.dids, fromHeight: toRowNumber(row.from_height) } : null
}
