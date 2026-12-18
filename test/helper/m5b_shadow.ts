import type { Trx } from '../../src/core/types'
import { SHADOW_TABLE, type ShadowState } from '../../src/modules/ac/shadow'

export interface ShadowRow {
  entry_id: number
  // placement, fixed at creation
  vs_id: number
  schema_id: number
  role: string
  ecosystem_id: number
  corporation_id: number
  validator_accreditation_id: number | null
  // window in nanoseconds of whole seconds, as the entry stores it; null = unset
  effective_from: bigint | null
  effective_until: bigint | null
  // not ended at the head
  live: boolean
  renewal_pending: boolean
  // inputs of `barred`, from the participation and the corporation
  participation_barred: boolean
  corporation_barred: boolean
  // `excluded` of the entry's own participation and corporation; the source of `recognized` and `excluded_above`
  participation_excluded: boolean
  corporation_excluded: boolean
  // contributes +1 to the accreditation counters after the last processed block
  counted: boolean
  shadow_state: ShadowState
  shadow_active: boolean
  shadow_recognized: boolean
  shadow_excluded_above: boolean
  shadow_barred: boolean
}

export type NewShadowRow = Pick<
  ShadowRow,
  'entry_id' | 'vs_id' | 'schema_id' | 'role' | 'ecosystem_id' | 'corporation_id' | 'validator_accreditation_id'
> &
  Partial<ShadowRow>

const DEFAULTS = {
  effective_from: null,
  effective_until: null,
  live: true,
  renewal_pending: false,
  participation_barred: false,
  corporation_barred: false,
  participation_excluded: false,
  corporation_excluded: false,
  counted: false,
  shadow_state: 'PENDING',
  shadow_active: false,
  shadow_recognized: false,
  shadow_excluded_above: false,
  shadow_barred: false,
} as const

// Inserts rows, or replaces the row of an entry that exists
export async function upsertShadowRows(trx: Trx, rows: NewShadowRow[]): Promise<number> {
  for (let at = 0; at < rows.length; at += 1500) {
    const part = rows.slice(at, at + 1500).map((r) => {
      const row = { ...DEFAULTS, ...r }
      return {
        ...row,
        effective_from: row.effective_from === null ? null : row.effective_from.toString(),
        effective_until: row.effective_until === null ? null : row.effective_until.toString(),
      }
    })
    await trx(SHADOW_TABLE).insert(part).onConflict('entry_id').merge()
  }
  return rows.length
}
