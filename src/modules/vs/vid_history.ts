import type { Knex } from 'knex'
import { cleanText } from '../../core/encode'
import { blockTimeNs } from '../../core/store/block_time'
import { type Db, type Trx, toNs, toRowNumber } from '../../core/types'

export const VID_HISTORY = 'vid_history'

// One period in which an entry held an identifier string; times are ns, heights are blocks
export interface VidHistoryRow {
  id: number
  vsId: number
  vid: string
  acquiredAt: bigint
  acquiredHeight: number
  replacedAt: bigint | null
  replacedHeight: number | null
  transitionUntil: bigint | null
}

type Row = Record<string, unknown>

export const vidRowOf = (r: Row): VidHistoryRow => ({
  id: toRowNumber(r.id as string),
  vsId: toRowNumber(r.vs_id as string),
  vid: r.vid as string,
  acquiredAt: toNs(r.acquired_at as string),
  acquiredHeight: toRowNumber(r.acquired_height as string),
  replacedAt: r.replaced_at === null ? null : toNs(r.replaced_at as string),
  replacedHeight: r.replaced_height === null ? null : toRowNumber(r.replaced_height as string),
  transitionUntil: r.transition_until === null ? null : toNs(r.transition_until as string),
})

// Opens the row of a string an entry takes; the row id is the `vid_refs` reference of the events
export async function openVidRow(
  trx: Trx,
  row: { vsId: number; vid: string; at: bigint; height: number }
): Promise<number> {
  const [inserted] = await trx(VID_HISTORY)
    .insert({
      vs_id: String(row.vsId),
      vid: cleanText(row.vid),
      acquired_at: row.at.toString(),
      acquired_height: String(row.height),
    })
    .returning('id')
  return toRowNumber((inserted as { id: string }).id)
}

// Closes the open row of the entry; `transitionUntil` is null when there is no window
export async function closeVidRow(
  trx: Trx,
  row: { vsId: number; at: bigint; height: number; transitionUntil: bigint | null }
): Promise<number | null> {
  const updated = await trx(VID_HISTORY)
    .where('vs_id', String(row.vsId))
    .whereNull('replaced_at')
    .update({
      replaced_at: row.at.toString(),
      replaced_height: String(row.height),
      transition_until: row.transitionUntil === null ? null : row.transitionUntil.toString(),
    })
    .returning('id')
  return updated.length === 0 ? null : toRowNumber((updated[0] as { id: string }).id)
}

// The open row of an entry
export async function openRowOf(db: Db, vsId: number): Promise<VidHistoryRow | null> {
  const row = (await db(VID_HISTORY).where('vs_id', String(vsId)).whereNull('replaced_at').first()) as Row | undefined
  return row ? vidRowOf(row) : null
}

// The rows of an entry in the order of VS-QRY-5: acquired height, then id
export async function vidRowsOf(db: Db, vsId: number | string, height: number): Promise<VidHistoryRow[]> {
  const rows = (await db(VID_HISTORY)
    .where('vs_id', String(vsId))
    .where('acquired_height', '<=', String(height))
    .orderBy([{ column: 'acquired_height' }, { column: 'id' }])) as Row[]
  return rows.map(vidRowOf)
}

// A row closed in the block with no transition window (null or at the close) does not match at that block
const touchedIn = (b: Knex.QueryBuilder, height: number): Knex.QueryBuilder =>
  b
    .where((r) => r.where('acquired_height', String(height)).orWhere('replaced_height', String(height)))
    .whereRaw(
      '(replaced_height IS NULL OR replaced_height <> ? OR (transition_until IS NOT NULL AND transition_until > replaced_at))',
      [String(height)]
    )

// Rows an entry opened or closed in a block that match at it: what its item of that block links as `vid_refs`
export async function vidRefsOfBlock(db: Db, vsId: number, height: number): Promise<number[]> {
  const rows = (await touchedIn(db(VID_HISTORY).where('vs_id', String(vsId)), height)
    .orderBy('id')
    .select('id')) as Row[]
  return rows.map((r) => toRowNumber(r.id as string))
}

// The rows of the strings an event names that the block opened or closed and that match at it
export async function vidRefsOfStrings(db: Db, vsId: number, height: number, vids: string[]): Promise<number[]> {
  if (vids.length === 0) return []
  const rows = (await touchedIn(
    db(VID_HISTORY).where('vs_id', String(vsId)).whereIn('vid', vids.map(cleanText)),
    height
  )
    .orderBy('id')
    .select('id')) as Row[]
  return rows.map((r) => toRowNumber(r.id as string))
}

// Every row of a string acquired at or before the block, in the order of VS-QRY-5
export async function vidRowsOfVid(db: Db, vid: string, height: number): Promise<VidHistoryRow[]> {
  const rows = (await db(VID_HISTORY)
    .where('vid', cleanText(vid))
    .where('acquired_height', '<=', String(height))
    .orderBy([{ column: 'acquired_height' }, { column: 'vs_id' }, { column: 'id' }])) as Row[]
  return rows.map(vidRowOf)
}

// How a row stands at a response block: replaced when its rotation is at or below the block, and in its window while
// the block's time is before `transition_until`
export interface RowView {
  row: VidHistoryRow
  replaced: boolean
  current: boolean
  windowOpen: boolean
}

export function viewOfRow(row: VidHistoryRow, height: number, timeNs: bigint): RowView {
  const replaced = row.replacedHeight !== null && row.replacedHeight <= height
  const windowOpen = replaced && row.transitionUntil !== null && timeNs < row.transitionUntil
  return { row, replaced, current: !replaced, windowOpen }
}

// The end of the window of a closed row: its `transition_until`, or its `replaced_at` when it closed with no window
export const windowEndOf = (row: Pick<VidHistoryRow, 'transitionUntil' | 'replacedAt'>): bigint | null =>
  row.transitionUntil ?? row.replacedAt

// The row as the response block sees it: a rotation above the block has not happened yet
export const seenAt = (row: VidHistoryRow, height: number): VidHistoryRow =>
  row.replacedHeight !== null && row.replacedHeight > height
    ? { ...row, replacedAt: null, replacedHeight: null, transitionUntil: null }
    : row

// The rows of the entries whose former identifier is in its window at the block, newest first
export async function formerRowsOf(db: Db, vsIds: number[], height: number, timeNs: bigint): Promise<VidHistoryRow[]> {
  if (vsIds.length === 0) return []
  const rows = (await db(VID_HISTORY)
    .whereIn('vs_id', vsIds.map(String))
    .where('replaced_height', '<=', String(height))
    .where('transition_until', '>', timeNs.toString())
    .orderBy([
      { column: 'replaced_height', order: 'desc' },
      { column: 'id', order: 'desc' },
    ])) as Row[]
  return rows.map(vidRowOf)
}

// For each query, the last block, from block `from` on, whose time is before `timeNs`: `from - 1` when none is, null
// when no block is at or past that time yet (the window still runs). One statement for all of them.
// three bind parameters per lookup, under the 65,535 a statement takes
const LOOKUPS_PER_STATEMENT = 20_000

export async function lastBlocksBefore(
  db: Db,
  queries: { timeNs: bigint; from: number }[]
): Promise<(number | null)[]> {
  const out: (number | null)[] = queries.map(() => null)
  if (queries.length === 0) return out
  const tip = (await db('blocks').max('height as h').first()) as { h: string | null } | undefined
  if (!tip || tip.h === null) return out
  const latest = toRowNumber(tip.h)
  const timeOfLatest = await blockTimeNs(db, latest)
  if (timeOfLatest === null) return out
  const open = queries.flatMap((q, i) => (timeOfLatest < q.timeNs ? [] : [{ i, ...q }]))
  if (open.length === 0) return out
  // a binary search per query over the heights, every step a lookup of the first block at or after the middle
  for (let at = 0; at < open.length; at += LOOKUPS_PER_STATEMENT) {
    const part = open.slice(at, at + LOOKUPS_PER_STATEMENT)
    const result = await db.raw(
      `WITH RECURSIVE s(i, t, f, lo, hi, found, n) AS (
         SELECT v.i, v.t, v.f, v.f, ?::int8, NULL::int8, 0
         FROM (VALUES ${part.map(() => '(?::int4, ?::int8, ?::int8)').join(', ')}) AS v(i, t, f)
         UNION ALL
         SELECT s.i, s.t, s.f,
           CASE WHEN b.height <= s.hi AND b.time_ns < s.t THEN b.height + 1 ELSE s.lo END,
           CASE WHEN b.height <= s.hi AND b.time_ns < s.t THEN s.hi ELSE (s.lo + s.hi) / 2 - 1 END,
           CASE WHEN b.height <= s.hi AND b.time_ns < s.t THEN b.height ELSE s.found END,
           s.n + 1
         FROM s
         LEFT JOIN LATERAL (
           SELECT height, time_ns FROM blocks WHERE height >= (s.lo + s.hi) / 2 ORDER BY height LIMIT 1
         ) b ON true
         WHERE s.lo <= s.hi
       )
       SELECT DISTINCT ON (i) i, COALESCE(found, f - 1) AS last FROM s ORDER BY i, n DESC`,
      [String(latest), ...part.flatMap((q) => [q.i, q.timeNs.toString(), String(q.from)])]
    )
    for (const r of result.rows as { i: number; last: string }[]) out[r.i] = toRowNumber(r.last)
  }
  return out
}

export async function lastBlockBefore(db: Db, timeNs: bigint, from: number): Promise<number | null> {
  return (await lastBlocksBefore(db, [{ timeNs, from }]))[0]
}
