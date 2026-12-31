import { pgArray } from '../../core/pg_array'
import { PARTY_COUNT_TABLE } from '../../modules/ec/party_count'
import type { RouteCtx } from '../framework'
import { partiesOfEcosystems } from './live'

// Parties of each ecosystem at the response block, the controller left out. The head reads the kept count; a past block
// counts the rows in force then.
export async function partyCounts(ctx: RouteCtx, ecosystemIds: string[]): Promise<Map<string, number>> {
  const out = new Map<string, number>()
  if (ecosystemIds.length === 0) return out
  if (ctx.view.current) {
    const kept = (await ctx
      .db(PARTY_COUNT_TABLE)
      .whereRaw('ecosystem_id = ANY(?::int8[])', [pgArray(ecosystemIds)])
      .select('ecosystem_id', 'parties')) as { ecosystem_id: string; parties: number }[]
    for (const r of kept) out.set(String(r.ecosystem_id), Number(r.parties))
    return out
  }
  const parties = partiesOfEcosystems(ctx.view, ecosystemIds)
  const rows = (await ctx.db
    .select('x.ecosystem_id')
    .count('* as n')
    .from(ctx.db.raw(`(${parties.text}) x`, parties.bindings))
    .groupBy('x.ecosystem_id')) as { ecosystem_id: string; n: string }[]
  for (const r of rows) out.set(String(r.ecosystem_id), Number(r.n))
  return out
}
