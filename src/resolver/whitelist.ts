import { pgArray } from '../core/pg_array'
import type { Db } from '../core/types'
import { toRowNumber } from '../core/types'
import { parseDateTimeStamp } from './material/canonical'

// One entry of the list: an Ecosystem id and the time the operator listed it, as written; null when none was given
export interface EcsEntry {
  id: string
  listed: string | null
}

export interface EcsVersion {
  entries: EcsEntry[]
  fromHeight: number
}

const byValue = (a: string, b: string): number => (BigInt(a) < BigInt(b) ? -1 : BigInt(a) > BigInt(b) ? 1 : 0)

const byId = (a: EcsEntry, b: EcsEntry): number => byValue(a.id, b.id)

// The configured list: whitespace or comma separated items `ID@TIME` (`ID` alone is an entry with no listing time, void),
// in ascending order of id. An id given twice must carry the same time.
export function parseEcsWhitelist(text: string | undefined): EcsEntry[] {
  const items = (text ?? '').split(/[\s,]+/).filter((d) => d !== '')
  const found = new Map<string, EcsEntry>()
  for (const item of items) {
    const at = item.indexOf('@')
    const id = at < 0 ? item : item.slice(0, at)
    const listed = at < 0 ? null : item.slice(at + 1)
    if (!/^[0-9]+$/.test(id)) throw new Error(`ECS_WHITELIST: not an Ecosystem id: ${id}`)
    const key = BigInt(id).toString()
    const known = found.get(key)
    if (known && known.listed !== (listed === '' ? null : listed))
      throw new Error(`ECS_WHITELIST: Ecosystem ${key} is listed with two times`)
    found.set(key, { id: key, listed: listed === '' ? null : listed })
  }
  return [...found.values()].sort(byId)
}

const same = (a: readonly EcsEntry[], b: readonly EcsEntry[]): boolean =>
  a.length === b.length && a.every((e, i) => e.id === b[i].id && e.listed === b[i].listed)

interface VersionRow {
  from_height: string
  ecosystem_ids: string[]
  entries: EcsEntry[] | null
}

const entriesOf = (row: VersionRow): EcsEntry[] => row.entries ?? row.ecosystem_ids.map((id) => ({ id, listed: null }))

// A configuration whose entries differ from the version in force opens a new one at `fromHeight`, the next block to process
export async function syncEcsWhitelist(db: Db, configured: readonly EcsEntry[], fromHeight: number): Promise<boolean> {
  const entries = [...new Map(configured.map((e) => [e.id, { id: e.id, listed: e.listed }])).values()].sort(byId)
  const [latest, before] = (await db('ecs_whitelist_version').orderBy('from_height', 'desc').limit(2)) as VersionRow[]
  // the previous start never processed a block with the latest version: it is not in force
  const unprocessed = latest !== undefined && toRowNumber(latest.from_height) >= fromHeight
  const inForce = unprocessed ? before : latest
  const dropUnprocessed = () => db('ecs_whitelist_version').where('from_height', String(latest.from_height)).delete()
  if (inForce && same(entriesOf(inForce), entries)) {
    if (unprocessed) await dropUnprocessed()
    return false
  }
  if (unprocessed) {
    if (same(entriesOf(latest), entries)) return false
    await dropUnprocessed()
  }
  await db('ecs_whitelist_version').insert({
    from_height: String(fromHeight),
    ecosystem_ids: entries.map((e) => e.id),
    entries: JSON.stringify(entries),
  })
  return true
}

// The version in force at `height`; null before the first one
export async function ecsWhitelistAt(db: Db, height: number): Promise<EcsVersion | null> {
  const row = (await db('ecs_whitelist_version')
    .where('from_height', '<=', String(height))
    .orderBy('from_height', 'desc')
    .first()) as VersionRow | undefined
  return row ? { entries: entriesOf(row), fromHeight: toRowNumber(row.from_height) } : null
}

// The first block of the version in force at each height, all from one read; null before the first one
export async function versionStartsAt(db: Db, heights: readonly number[]): Promise<(number | null)[]> {
  const rows = (await db('ecs_whitelist_version').orderBy('from_height', 'desc').select('from_height')) as {
    from_height: string
  }[]
  const starts = rows.map((r) => toRowNumber(r.from_height))
  return heights.map((h) => starts.find((s) => s <= h) ?? null)
}

// The entries of a version that are not void at the end of block `height`: an `Ecosystem` entry with the id exists and
// was not created after the listing time, a valid date compared at full precision
export async function idsInForce(db: Db, version: EcsVersion | null, height: number): Promise<string[]> {
  if (!version || version.entries.length === 0) return []
  const h = String(height)
  const rows = (await db('ecosystem_v')
    .whereRaw('entry_id = ANY(?::int8[])', [pgArray(version.entries.map((e) => e.id))])
    .where('valid_from', '<=', h)
    .andWhere((q) => q.whereNull('valid_to').orWhere('valid_to', '>', h))
    .select('entry_id', 'created')) as { entry_id: string; created: string }[]
  const created = new Map(rows.map((r) => [String(r.entry_id), BigInt(r.created)]))
  return version.entries
    .filter((e) => {
      const at = created.get(e.id)
      const listed = parseDateTimeStamp(e.listed)
      return at !== undefined && listed !== null && at <= listed.ns
    })
    .map((e) => e.id)
}

// The ids in force at `height` and the first block of the version they come from
export async function ecsInForce(db: Db, height: number): Promise<{ ids: string[]; fromHeight: number | null }> {
  const version = await ecsWhitelistAt(db, height)
  return { ids: await idsInForce(db, version, height), fromHeight: version?.fromHeight ?? null }
}
