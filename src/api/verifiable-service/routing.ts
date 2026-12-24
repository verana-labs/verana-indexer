import { toRowNumber } from '../../core/types'
import { accountWindows } from '../../modules/vs/account_history'
import { lastBlocksBefore, VID_HISTORY, vidRowOf } from '../../modules/vs/vid_history'
import type { EntryOwner, RoutingResolver } from '../indexer/routing'

// The owner of an entry and the block that created it
const owners: RoutingResolver['owners'] = async (db, query) => {
  const entries = query.entries ?? []
  const corporations = query.corporations ?? []
  if (!query.all && entries.length === 0 && corporations.length === 0) return []
  const rows = (await db('verifiable_service_v')
    .where((b) => {
      if (query.all) return
      if (entries.length > 0) b.orWhereRaw('entry_id = any(?::int8[])', [entries])
      if (corporations.length > 0) b.orWhereRaw('corporation_id = any(?::int8[])', [corporations])
    })
    .groupBy('entry_id', 'corporation_id')
    .select('entry_id', 'corporation_id')
    .min('valid_from as created')) as { entry_id: string; corporation_id: string; created: string }[]
  return rows.map(
    (r): EntryOwner => ({
      entry: String(r.entry_id),
      corporation: String(r.corporation_id),
      from: toRowNumber(r.created),
    })
  )
}

// The blocks a row matches: from its acquisition to the last block inside its transition window, or just before the
// rotation when there is none. Null: it still matches.
const vidRows: RoutingResolver['vidRows'] = async (db, query) => {
  const vids = query.vids ?? []
  const entries = query.entries ?? []
  const refs = query.refs ?? []
  if (vids.length === 0 && entries.length === 0 && refs.length === 0) return []
  const found = (await db(VID_HISTORY)
    .where((b) => {
      if (vids.length > 0) b.orWhereRaw('vid = any(?::text[])', [vids])
      if (entries.length > 0) b.orWhereRaw('vs_id = any(?::int8[])', [entries])
      if (refs.length > 0) b.orWhereRaw('id = any(?::int8[])', [refs])
    })
    .orderBy('id')) as Record<string, unknown>[]
  const rows = found.map(vidRowOf)
  const closed = rows.flatMap((row) =>
    row.replacedHeight !== null && row.transitionUntil !== null
      ? [{ id: row.id, timeNs: row.transitionUntil, from: row.replacedHeight }]
      : []
  )
  const last = await lastBlocksBefore(db, closed)
  const ends = new Map(closed.map((c, i) => [c.id, last[i]]))
  return rows.map((row) => ({
    ref: String(row.id),
    entry: String(row.vsId),
    vid: row.vid,
    from: row.acquiredHeight,
    to:
      row.replacedHeight !== null && row.transitionUntil === null ? row.replacedHeight - 1 : (ends.get(row.id) ?? null),
  }))
}

const accountRows: RoutingResolver['accountRows'] = async (db, accounts) =>
  (await accountWindows(db, accounts)).map((w) => ({ ...w, entry: String(w.entry) }))

export const vsRoutingResolver: RoutingResolver = { owners, vidRows, accountRows }
