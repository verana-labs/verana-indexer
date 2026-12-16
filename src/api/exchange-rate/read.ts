import type { Knex } from 'knex'
import { itemFields } from '../../core/store/entity_table'
import type { EntityDef, Json } from '../../core/types'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../modules/xr/entities'
import { atHeight, type RouteCtx } from '../framework'

const INT64_MAX = BigInt('9223372036854775807')

const encodeOf = (def: EntityDef, name: string, value: unknown): Json => {
  const field = itemFields(def).get(name)
  if (!field) throw new Error(`${def.type}: no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

const pick = (def: EntityDef, row: Row, names: string[]): Record<string, Json> =>
  Object.fromEntries(names.map((name) => [name, encodeOf(def, name, row[name])]))

const RATE_FIELDS = [
  'base_asset_type',
  'base_asset',
  'quote_asset_type',
  'quote_asset',
  'rate',
  'rate_scale',
  'validity_duration',
  'expires',
  'state',
  'updated',
  'last_feeder',
  'created_at',
  'created_height',
]

const AUTH_FIELDS = [
  'xr_id',
  'feeder',
  'expiration',
  'min_interval',
  'max_deviation_bps',
  'granted_at',
  'granted_height',
  'last_update_at',
  'last_update_height',
  'deleted',
  'deleted_at',
  'deleted_height',
  'swept_height',
  'end_reason',
  'deleted_tx_hash',
]

// `expired` and `usable` are read at the time of the response block
export function renderRate(row: Row, nowNs: bigint): Record<string, Json> {
  const expired = BigInt(row.expires as string) <= nowNs
  return {
    id: encodeOf(EXCHANGE_RATE, 'id', row.entry_id),
    ...pick(EXCHANGE_RATE, row, RATE_FIELDS),
    expired,
    usable: row.state === true && !expired,
  }
}

export function renderAuthorization(row: Row, nowNs: bigint): Record<string, Json> {
  return {
    id: String(row.entry_id),
    ...pick(EXCHANGE_RATE_AUTHORIZATION, row, AUTH_FIELDS),
    expired: BigInt(row.expiration as string) <= nowNs,
  }
}

export type Row = Record<string, unknown>

export const ratesAt = (ctx: RouteCtx): Knex.QueryBuilder =>
  atHeight(ctx.db('exchange_rate_v as v'), ctx.view, { alias: 'v', current: true })

export const authorizationsAt = (ctx: RouteCtx): Knex.QueryBuilder =>
  atHeight(ctx.db('exchange_rate_authorization_v as v'), ctx.view, { alias: 'v', current: true })

// `expires` strictly later than the time; nothing is later than the largest time the column holds, and a time below
// the smallest keeps every row
export function whereExpiresAfter(query: Knex.QueryBuilder, after: bigint): Knex.QueryBuilder {
  if (after >= INT64_MAX) return query.whereRaw('false')
  if (after < -INT64_MAX - 1n) return query
  return query.where('v.expires', '>', after.toString())
}
