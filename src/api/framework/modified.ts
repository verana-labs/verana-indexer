import type { Knex } from 'knex'
import { encodeTimeNs } from '../../core/encode'
import type { Fields } from '../../core/types'

// `modified` of an entity at the response block: the time of its last item up to then, `created` when it has none.
// The store keeps it in the version row (the item writer sets it with every item), so the version at the response
// block answers.
export function modifiedOf(fields: Fields): string {
  const at = (fields.modified ?? fields.created) as bigint | null | undefined
  if (at === null || at === undefined) throw new Error('an entity version has neither modified nor created')
  return encodeTimeNs(BigInt(at), 'sub')
}

export const INT64_MAX = 2n ** 63n - 1n

// `modified_after`: strictly after the time, for a query over a version table
export function whereModifiedAfter(query: Knex.QueryBuilder, column: string, after: bigint): Knex.QueryBuilder {
  if (after >= INT64_MAX) return query.whereRaw('false')
  if (after < -INT64_MAX - 1n) return query
  return query.where(column, '>', after.toString())
}

// `column >= t` for a time that may lie outside the stored range
export function whereTimeFrom(query: Knex.QueryBuilder, column: string, t: bigint): Knex.QueryBuilder {
  if (t > INT64_MAX) return query.whereRaw('false')
  if (t < -INT64_MAX - 1n) return query
  return query.where(column, '>=', t.toString())
}

// `column < t` for a time that may lie outside the stored range
export function whereTimeBefore(query: Knex.QueryBuilder, column: string, t: bigint): Knex.QueryBuilder {
  if (t > INT64_MAX) return query
  if (t <= -INT64_MAX - 1n) return query.whereRaw('false')
  return query.where(column, '<', t.toString())
}
