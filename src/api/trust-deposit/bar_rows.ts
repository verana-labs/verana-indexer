import type { Knex } from 'knex'
import { atHeight, type RouteCtx } from '../framework'
import type { Row } from './ledger'

export const BARS = 'ecosystem_bar_v'
export const BAR_KEYS = 'ecosystem_bar_keys'

// The bar rows in force at the response block, cleared ones included
export const barsAt = (ctx: RouteCtx, alias = 'b'): Knex.QueryBuilder =>
  atHeight(ctx.db(`${BARS} as ${alias}`), ctx.view, { alias, current: true })

// The live bars
export const liveBarsAt = (ctx: RouteCtx, alias = 'b'): Knex.QueryBuilder =>
  barsAt(ctx, alias).where(`${alias}.deleted`, false)

// `<ecosystem_id>/<corporation_id>` of the pairs that have a live bar at the response block
export async function liveBarsOf(
  ctx: RouteCtx,
  pairs: { ecosystemId: string | number; corporationId: string | number }[]
): Promise<Set<string>> {
  const wanted = [...new Map(pairs.map((p) => [`${p.ecosystemId}/${p.corporationId}`, p])).values()]
  const out = new Set<string>()
  if (wanted.length === 0) return out
  const rows = (await liveBarsAt(ctx)
    .whereRaw(
      `(b.ecosystem_id, b.corporation_id) IN (${wanted.map(() => '(?::int8, ?::int8)').join(', ')})`,
      wanted.flatMap((p) => [String(p.ecosystemId), String(p.corporationId)])
    )
    .select('b.ecosystem_id', 'b.corporation_id')) as Row[]
  for (const r of rows) out.add(`${r.ecosystem_id}/${r.corporation_id}`)
  return out
}

// Live bars of each corporation
export async function liveBarCounts(ctx: RouteCtx, corporationIds: string[]): Promise<Map<string, number>> {
  const rows = (await liveBarsAt(ctx)
    .whereIn('b.corporation_id', corporationIds)
    .groupBy('b.corporation_id')
    .select('b.corporation_id')
    .count('* as n')) as Row[]
  return new Map(rows.map((r) => [String(r.corporation_id), Number(r.n)]))
}

// Live bars of each ecosystem
export async function liveBarCountsOfEcosystems(ctx: RouteCtx, ecosystemIds: string[]): Promise<Map<string, number>> {
  const rows = (await liveBarsAt(ctx)
    .whereIn('b.ecosystem_id', ecosystemIds)
    .groupBy('b.ecosystem_id')
    .select('b.ecosystem_id')
    .count('* as n')) as Row[]
  return new Map(rows.map((r) => [String(r.ecosystem_id), Number(r.n)]))
}
