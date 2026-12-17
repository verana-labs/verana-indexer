import type { RouteCtx } from '../framework'
import { partiesOfEcosystems } from './live'

// Parties of each ecosystem at the response block, the controller left out
export async function partyCounts(ctx: RouteCtx, ecosystemIds: string[]): Promise<Map<string, number>> {
  const out = new Map<string, number>()
  if (ecosystemIds.length === 0) return out
  const parties = partiesOfEcosystems(ctx.view, ecosystemIds)
  const rows = (await ctx.db
    .select('x.ecosystem_id')
    .count('* as n')
    .from(ctx.db.raw(`(${parties.text}) x`, parties.bindings))
    .groupBy('x.ecosystem_id')) as { ecosystem_id: string; n: string }[]
  for (const r of rows) out.set(String(r.ecosystem_id), Number(r.n))
  return out
}
