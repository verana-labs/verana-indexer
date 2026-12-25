import type { Db } from '../../core/types'
import { toRowNumber } from '../../core/types'

// One period in which an entry held a `vs_account`, read from the entry's versions: the account is held at the end of
// every block from `from` to `until`, the last one before the change; null while it is held
export interface AccountWindow {
  entry: number
  account: string
  from: number
  until: number | null
}

const windowOf = (r: Record<string, unknown>): AccountWindow => ({
  entry: toRowNumber(r.entry_id as string),
  account: r.vs_account as string,
  from: toRowNumber(r.valid_from as string),
  until: r.valid_to === null ? null : toRowNumber(r.valid_to as string) - 1,
})

// An event at block `height` belongs to an entry that held the account at the end of `height` or of the block before
export const matchesAt = (w: Pick<AccountWindow, 'from' | 'until'>, height: number): boolean =>
  w.from <= height && (w.until === null || w.until >= height - 1)

// Every period in which one of the accounts (lower case) was the `vs_account` of an entry, by entry then block
export async function accountWindows(db: Db, accounts: string[]): Promise<AccountWindow[]> {
  if (accounts.length === 0) return []
  const rows = (await db('verifiable_service_v')
    // the condition of the partial index, so that the planner can use it
    .whereRaw("vs_account <> '' and vs_account = any(?)", [accounts])
    .orderBy(['entry_id', 'valid_from'])
    .select('entry_id', 'vs_account', 'valid_from', 'valid_to')) as Record<string, unknown>[]
  return rows.map(windowOf)
}
