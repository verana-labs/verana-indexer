import type { Db } from '../core/types'
import { toRowNumber } from '../core/types'

export interface EcsVersion {
  ecosystemIds: string[]
  fromHeight: number
}

const byValue = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

// The configured list of Ecosystem ids: whitespace or comma separated decimal ids, no repeats, in ascending order
export function parseEcsWhitelist(text: string | undefined): string[] {
  const ids = (text ?? '').split(/[\s,]+/).filter((d) => d !== '')
  for (const id of ids) if (!/^[0-9]+$/.test(id)) throw new Error(`ECS_WHITELIST: not an Ecosystem id: ${id}`)
  return [...new Set(ids.map((id) => BigInt(id).toString()))].sort(byValue)
}

const same = (a: readonly string[], b: readonly string[]): boolean =>
  a.length === b.length && a.every((d, i) => d === b[i])

// A configuration that differs from the latest version opens a new one at `fromHeight`, the next block to process
export async function syncEcsWhitelist(db: Db, configured: readonly string[], fromHeight: number): Promise<boolean> {
  const ids = [...new Set(configured)].sort(byValue)
  const latest = (await db('ecs_whitelist_version').orderBy('from_height', 'desc').first()) as
    | { from_height: string; ecosystem_ids: string[] }
    | undefined
  if (latest && same(latest.ecosystem_ids, ids)) return false
  if (latest && toRowNumber(latest.from_height) >= fromHeight) {
    // the previous start never processed a block with it
    await db('ecs_whitelist_version').where('from_height', String(latest.from_height)).delete()
  }
  await db('ecs_whitelist_version').insert({ from_height: String(fromHeight), ecosystem_ids: [...ids] })
  return true
}

// The version in force at `height`; null before the first one
export async function ecsWhitelistAt(db: Db, height: number): Promise<EcsVersion | null> {
  const row = (await db('ecs_whitelist_version')
    .where('from_height', '<=', String(height))
    .orderBy('from_height', 'desc')
    .first()) as { from_height: string; ecosystem_ids: string[] } | undefined
  return row ? { ecosystemIds: row.ecosystem_ids, fromHeight: toRowNumber(row.from_height) } : null
}
