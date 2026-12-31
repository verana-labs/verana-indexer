import type { Knex } from 'knex'
import type { RouteCtx } from '../framework'
import { applySortPage, finishSortPage, type SortPage } from '../framework/pagination'

type Row = Record<string, unknown>

export interface SortedPage {
  rows: Row[]
  // the top-level `next_cursor` of a page sorted by the declared column; nothing for a page sorted by id
  cursor: { next_cursor?: string | null }
}

// A page of entities (`v` is the entity table) sorted by id or by one SQL read of the row (a counter, a deposit field),
// named `x.sort_value`; the rows come back with the value in `sort_value`, cut to `limit`, with the cursor.
export async function sortedPage(
  ctx: RouteCtx,
  q: Knex.QueryBuilder,
  page: SortPage,
  sort: { text: string; bindings: unknown[] }
): Promise<SortedPage> {
  if (page.column === null) {
    const rows = (await applySortPage(q.select('v.*'), page, 'v.entry_id')) as Row[]
    return { rows, cursor: {} }
  }
  const inner = q.select('v.*', ctx.db.raw(`${sort.text} AS sort_value`, sort.bindings as never))
  const outer = ctx.db.select('*').from(inner.as('x'))
  const rows = (await applySortPage(outer, page, 'x.entry_id')) as Row[]
  const done = finishSortPage(rows, page, { id: (r) => String(r.entry_id), value: (r) => String(r.sort_value) })
  return { rows: done.rows, cursor: { next_cursor: done.next_cursor ?? null } }
}
