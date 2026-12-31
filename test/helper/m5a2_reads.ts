import { DEC18_SCALE } from '../../src/core/encode'
import type { ChainEvent, Db } from '../../src/core/types'
import { stateAfterClose } from '../../src/modules/td/closes'
import { decimalOf, scaledOf } from '../../src/modules/td/decimal'
import type { EpochState } from '../../src/modules/td/epoch_state'
import { SANCTION_TABLE, type SanctionKind } from '../../src/modules/td/sanction_rows'

// Independent reads of the td tables, for tests

// The states after each close of a block, in event order; the last is the block's
export function foldCloses(
  state: EpochState,
  closes: ChainEvent[],
  height: number,
  timeNs: bigint
): { states: EpochState[]; last: EpochState } {
  const states: EpochState[] = []
  let current = state
  for (const event of closes) {
    current = stateAfterClose(current, event, height, timeNs)
    states.push(current)
  }
  return { states, last: current }
}

// a / b cut down to 18 digits
export const quoTruncate = (a: unknown, b: unknown): string => {
  const d = scaledOf(b)
  if (d === BigInt(0)) throw new RangeError('division by zero')
  return decimalOf((scaledOf(a) * DEC18_SCALE) / d)
}

type Row = Record<string, unknown>

export interface Last {
  height: number
  timeNs: bigint
}

const lastOf = (row: Row | undefined): Last | null =>
  row ? { height: Number(row.height), timeNs: BigInt(row.time_ns as string) } : null

// The latest ecosystem slash and participation-form repayment of a participation, at or before `height`
export async function lastOfParticipation(
  db: Db,
  ref: { vsId: number; schemaId: number; role: string },
  height: number
): Promise<{ slashed: Last | null; repaid: Last | null }> {
  const base = () =>
    db(SANCTION_TABLE)
      .where({ vs_id: String(ref.vsId), schema_id: String(ref.schemaId), role: ref.role })
      .where('height', '<=', String(height))
      .orderBy('id', 'desc')
      .first('height', 'time_ns')
  const [slashed, repaid] = await Promise.all([
    base().where('kind', 'ECOSYSTEM_SLASH'),
    base().where('kind', 'REPAYMENT'),
  ])
  return { slashed: lastOf(slashed as Row | undefined), repaid: lastOf(repaid as Row | undefined) }
}

// The latest network slash and network-form repayment of a corporation, at or before `height`
export async function lastOfCorporation(
  db: Db,
  corporationId: number,
  height: number
): Promise<{ slashed: Last | null; repaid: Last | null }> {
  const base = () =>
    db(SANCTION_TABLE)
      .where('corporation_id', String(corporationId))
      .where('height', '<=', String(height))
      .orderBy('id', 'desc')
      .first('height', 'time_ns')
  const [slashed, repaid] = await Promise.all([
    base().where('kind', 'NETWORK_SLASH'),
    base().where('kind', 'REPAYMENT').whereNull('vs_id'),
  ])
  return { slashed: lastOf(slashed as Row | undefined), repaid: lastOf(repaid as Row | undefined) }
}

export interface DepositSums {
  slashedTu: string
  slashedFiat: string
  repaidTu: string
  repaidFiat: string
}

// The sums of one participation deposit row, at or before `height`
export async function depositSums(db: Db, ptdEntryId: number, height: number): Promise<DepositSums> {
  const sum = async (kind: SanctionKind, column: string): Promise<string> => {
    const row = (await db(SANCTION_TABLE)
      .where({ ptd_entry_id: String(ptdEntryId), kind })
      .where('height', '<=', String(height))
      .sum({ s: column })
      .first()) as { s: string | null }
    return decimalOf(scaledOf(row.s ?? '0'))
  }
  const [slashedTu, slashedFiat, repaidTu, repaidFiat] = await Promise.all([
    sum('ECOSYSTEM_SLASH', 'tu_amount'),
    sum('ECOSYSTEM_SLASH', 'slashed_fiat'),
    sum('REPAYMENT', 'debt_tu'),
    sum('REPAYMENT', 'debt_fiat'),
  ])
  return { slashedTu, slashedFiat, repaidTu, repaidFiat }
}
