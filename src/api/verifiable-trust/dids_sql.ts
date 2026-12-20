// The page of List Indexed DIDs: the pairs of the selection at a block in the order of the method, cut after the cursor
import type { Db } from '../../core/types'
import { toRowNumber } from '../../core/types'
import { live, selectionSql } from './selection_sql'
import type { DidRow, DidsAfter, Selector } from './types'

type Row = Record<string, unknown>

const H = 'CAST(:h AS int8)'
const T = '(SELECT time_ns FROM blocks WHERE height = CAST(:h AS int8))'

// At most `limit` rows after the cursor: vsId ascending, CURRENT before FORMER, acquired height descending, DID
export async function didRows(
  db: Db,
  height: number,
  selector: Selector,
  match: 'CURRENT' | 'FORMER' | undefined,
  after: DidsAfter | null,
  limit: number
): Promise<DidRow[]> {
  const sel = selectionSql(selector, { vs: 'r.vs_id', did: 'r.vid', h: H, t: T }, { prev: false })
  const bindings: Record<string, unknown> = { ...sel.bindings, h: String(height) }
  const filters: string[] = []
  if (!sel.all) {
    filters.push(`(${sel.where})`)
    if (sel.reach) filters.push(`r.vs_id IN (${sel.reach})`)
  }
  const outer: string[] = []
  if (match !== undefined) outer.push(match === 'CURRENT' ? 'g.is_current' : 'NOT g.is_current')
  if (after) {
    bindings.aVs = after.vsId
    bindings.aRank = after.match === 'CURRENT' ? 0 : 1
    bindings.aAcquired = String(after.acquired)
    bindings.aDid = after.did
    outer.push(
      `(g.vs_id, g.rank, -g.acquired, g.did COLLATE "C") > (CAST(:aVs AS int8), :aRank, -CAST(:aAcquired AS int8), CAST(:aDid AS text))`
    )
  }
  const { rows } = (await db.raw(
    `SELECT g.* FROM (
       SELECT r.vs_id, r.vid AS did, s.corporation_id, bool_or(open) AS is_current,
         CASE WHEN bool_or(open) THEN 0 ELSE 1 END AS rank,
         CASE WHEN bool_or(open) THEN max(r.acquired_height) FILTER (WHERE open)
              ELSE max(r.acquired_height) END AS acquired,
         CASE WHEN bool_or(open) THEN NULL ELSE max(r.transition_until) END AS transition_until
       FROM (
         SELECT x.*, (x.replaced_height IS NULL OR x.replaced_height > ${H}) AS open FROM vid_history x
         WHERE x.acquired_height <= ${H}
       ) r
       JOIN verifiable_service_v s ON s.entry_id = r.vs_id AND ${live('s', H)}
       WHERE (r.open OR r.transition_until > ${T}) ${filters.map((f) => `AND ${f}`).join(' ')}
       GROUP BY r.vs_id, r.vid, s.corporation_id
     ) g
     ${outer.length > 0 ? `WHERE ${outer.join(' AND ')}` : ''}
     ORDER BY g.vs_id, g.rank, g.acquired DESC, g.did COLLATE "C"
     LIMIT ${limit}`,
    bindings
  )) as { rows: Row[] }
  return rows.map((r) => ({
    did: String(r.did),
    vsId: String(r.vs_id),
    corporationId: String(r.corporation_id),
    match: r.is_current === true ? 'CURRENT' : 'FORMER',
    transitionUntil: r.transition_until === null ? null : BigInt(r.transition_until as string),
    acquired: toRowNumber(r.acquired as string),
  }))
}
