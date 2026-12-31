import type { Knex } from 'knex'
import { tableNames } from '../../core/store/entity_table'
import { VersionStore } from '../../core/store/store'
import type { Db, Fields } from '../../core/types'
import { EPOCH_PAYOUT, type PayoutStatus } from './epoch_payout'
import { payoutStatus } from './pairing'
import { VALIDATOR_PAYOUT_TABLE } from './validator_payout'

const store = new VersionStore()

// The td Epoch table, by name: the td def imports the ds extension, so the ds side cannot import the def
const TD_EPOCH_TABLE = 'epoch_v'

const rowsAt = (query: Knex.QueryBuilder, alias: string, height: number): Knex.QueryBuilder =>
  query
    .where(`${alias}.valid_from`, '<=', String(height))
    .andWhere((b) => b.whereNull(`${alias}.valid_to`).orWhere(`${alias}.valid_to`, '>', String(height)))

// The ds part of each epoch at a block; an epoch with no ds close is absent
export async function payoutParts(db: Db, epochs: number[], height: number): Promise<Map<number, Fields>> {
  const found = await store.getMany(db, EPOCH_PAYOUT, epochs, height)
  return new Map([...found].map(([epoch, version]) => [epoch, version.fields]))
}

// td `payout_error` of each epoch at a block
export async function tdPayoutErrors(db: Db, epochs: number[], height: number): Promise<Map<number, string | null>> {
  const out = new Map<number, string | null>()
  if (epochs.length === 0) return out
  const rows = (await rowsAt(db(`${TD_EPOCH_TABLE} as e`).whereIn('e.entry_id', epochs), 'e', height).select(
    'e.entry_id',
    'e.payout_error'
  )) as { entry_id: string; payout_error: string | null }[]
  for (const r of rows) out.set(Number(r.entry_id), r.payout_error ?? null)
  return out
}

// The payout status of an epoch from its ds part and the td error
export const statusOfParts = (ds: Fields | null, tdError: string | null): PayoutStatus =>
  payoutStatus(ds === null ? null : { skipped: ds.skipped === true }, tdError).status

export interface ValidatorTotal {
  count: number
  total: string
}

// Number and sum of the `pay_validator` rows of each epoch up to a block
export async function validatorTotals(db: Db, epochs: number[], height: number): Promise<Map<number, ValidatorTotal>> {
  const out = new Map<number, ValidatorTotal>()
  if (epochs.length === 0) return out
  const rows = (await db(VALIDATOR_PAYOUT_TABLE)
    .whereIn('epoch', epochs)
    .where('height', '<=', String(height))
    .groupBy('epoch')
    .select('epoch')
    .count('* as n')
    .sum('validator_payout as total')) as { epoch: string; n: string; total: string }[]
  for (const r of rows) out.set(Number(r.epoch), { count: Number(r.n), total: String(r.total) })
  return out
}

// The td epoch rows whose ds close is of the status at a block, as a subquery of entry ids
export function epochsWithStatus(db: Db, status: string, height: number): Knex.QueryBuilder {
  const ds = tableNames(EPOCH_PAYOUT).versions
  const closes = (skipped?: boolean) => {
    const q = rowsAt(db(`${ds} as d`).select('d.entry_id'), 'd', height)
    return skipped === undefined ? q : q.where('d.skipped', skipped)
  }
  const epochs = rowsAt(db(`${TD_EPOCH_TABLE} as e`).select('e.entry_id'), 'e', height)
  if (status === 'PAID') return epochs.whereIn('e.entry_id', closes(false))
  if (status === 'SKIPPED') return epochs.whereIn('e.entry_id', closes(true))
  return epochs.whereNotIn('e.entry_id', closes())
}
