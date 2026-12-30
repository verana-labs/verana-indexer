import { encodeInt64, encodeTimeNs } from '../../core/encode'
import { type Db, type Json, type Trx, toNs, toRowNumber } from '../../core/types'

export const ECOSYSTEM_VS_HISTORY = 'ecosystem_vs_history'

// One period in which an entry identified an ecosystem; times are ns, heights are blocks
export interface EcosystemVsRow {
  id: number
  ecosystemId: number
  vsId: number
  from: bigint
  fromHeight: number
  until: bigint | null
  untilHeight: number | null
  transitionUntil: bigint | null
}

type Row = Record<string, unknown>

export const vsRowOf = (r: Row): EcosystemVsRow => ({
  id: toRowNumber(r.id as string),
  ecosystemId: toRowNumber(r.ecosystem_id as string),
  vsId: toRowNumber(r.vs_id as string),
  from: toNs(r.from_at as string),
  fromHeight: toRowNumber(r.from_height as string),
  until: r.until_at === null ? null : toNs(r.until_at as string),
  untilHeight: r.until_height === null ? null : toRowNumber(r.until_height as string),
  transitionUntil: r.transition_until === null ? null : toNs(r.transition_until as string),
})

export async function openVsRow(
  trx: Trx,
  row: { ecosystemId: number; vsId: number; at: bigint; height: number }
): Promise<number> {
  const [inserted] = await trx(ECOSYSTEM_VS_HISTORY)
    .insert({
      ecosystem_id: String(row.ecosystemId),
      vs_id: String(row.vsId),
      from_at: row.at.toString(),
      from_height: String(row.height),
    })
    .returning('id')
  return toRowNumber((inserted as { id: string }).id)
}

// Closes the open row of the ecosystem; `transitionUntil` is null when there is no window
export async function closeVsRow(
  trx: Trx,
  row: { ecosystemId: number; at: bigint; height: number; transitionUntil: bigint | null }
): Promise<number | null> {
  const updated = await trx(ECOSYSTEM_VS_HISTORY)
    .where('ecosystem_id', String(row.ecosystemId))
    .whereNull('until_at')
    .update({
      until_at: row.at.toString(),
      until_height: String(row.height),
      transition_until: row.transitionUntil === null ? null : row.transitionUntil.toString(),
    })
    .returning('id')
  return updated.length === 0 ? null : toRowNumber((updated[0] as { id: string }).id)
}

// The end of the window of a closed row: its `transition_until`, or its `until` when it closed with no window
export const windowEndOf = (row: EcosystemVsRow): bigint | null => row.transitionUntil ?? row.until

// The row as the response block sees it: a move above the block has not happened yet
const vsRowSeenAt = (row: EcosystemVsRow, height: number): EcosystemVsRow =>
  row.untilHeight !== null && row.untilHeight > height
    ? { ...row, until: null, untilHeight: null, transitionUntil: null }
    : row

// History rows of the ecosystems started at or before the block, oldest first, as the block sees them
export async function vsRowsOf(db: Db, ecosystemIds: (number | string)[], height: number): Promise<EcosystemVsRow[]> {
  const rows = (await db(ECOSYSTEM_VS_HISTORY)
    .whereIn('ecosystem_id', ecosystemIds.map(String))
    .where('from_height', '<=', String(height))
    .orderBy([{ column: 'ecosystem_id' }, { column: 'from_height' }, { column: 'id' }])) as Row[]
  return rows.map((r) => vsRowSeenAt(vsRowOf(r), height))
}

const time = (ns: bigint | null): string | null => (ns === null ? null : encodeTimeNs(ns, 'sub'))
const height = (h: number | null): string | null => (h === null ? null : encodeInt64(h))

// A row as `ecosystem_vs_history` serves it
export const vsRowBody = (row: EcosystemVsRow): Record<string, Json> => ({
  ecosystem_id: String(row.ecosystemId),
  vs_id: String(row.vsId),
  from: time(row.from),
  from_height: height(row.fromHeight),
  until: time(row.until),
  until_height: height(row.untilHeight),
  transition_until: time(row.transitionUntil),
})
