import { type BlockCtx, type Fields, type TickSource, type Trx, toNs } from '../../core/types'
import { storedNs } from '../_values'
import { endAccreditation } from './end'

// VALIDATED entries with an end that are not ended; a pending renewal is never in it
const ARMED = `valid_to IS NULL AND deleted = false AND onboarding_state = 'VALIDATED' AND effective_until IS NOT NULL`

const PAGE = 1000

// Call after a write that sets or changes `effective_until` or `onboarding_state`
export function armAccreditationExpiry(ctx: Pick<BlockCtx, 'scheduleAt'>, fields: Fields): void {
  const until = storedNs(fields.effective_until)
  if (fields.onboarding_state === 'VALIDATED' && until !== null && fields.deleted !== true) ctx.scheduleAt(until)
}

// Ends the due entries at the first block at or after their end, oldest end first then by id, in pages as the sweep
export const acExpiry: TickSource = {
  name: 'ac_expiry',
  expiry: true,
  async nextDue(trx: Trx): Promise<bigint | null> {
    const row = (await trx('accreditation_v').whereRaw(ARMED).min('effective_until as due').first()) as
      | { due: string | null }
      | undefined
    return row?.due ? toNs(row.due) : null
  },
  async run(ctx: BlockCtx, height: number, timeNs: bigint): Promise<void> {
    let after: { until: string; id: string } | null = null
    for (;;) {
      const query = ctx
        .trx('accreditation_v')
        .whereRaw(ARMED)
        .where('effective_until', '<=', timeNs.toString())
        .orderBy([{ column: 'effective_until' }, { column: 'entry_id' }])
        .limit(PAGE)
      if (after) query.whereRaw('(effective_until, entry_id) > (?, ?)', [after.until, after.id])
      const rows = (await query.select('entry_id', 'effective_until')) as {
        entry_id: string
        effective_until: string
      }[]
      for (const r of rows) await endAccreditation(ctx, Number(r.entry_id), { height, timeNs })
      if (rows.length < PAGE) return
      const last = rows[rows.length - 1]
      after = { until: String(last.effective_until), id: String(last.entry_id) }
    }
  },
}
