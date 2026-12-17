import { encodeInt64 } from '../../core/encode'
import { roleOrderSql } from '../../modules/ac/roles'
import type { Body, RouteCtx } from '../framework'
import { inForce } from './live'

type Row = Record<string, unknown>

// `roles` of each entry: its live participation deposits at the response block, by schema then role
export async function rolesOf(ctx: RouteCtx, entryIds: number[]): Promise<Map<number, Body[]>> {
  const out = new Map<number, Body[]>()
  if (entryIds.length === 0) return out
  const p = inForce(ctx.view, 'p')
  const c = inForce(ctx.view, 'c')
  const rows = (await ctx.db
    .select('p.vs_id', 'p.schema_id', 'p.role', 'p.accreditation_ids', 'c.ecosystem_id')
    .from('participation_trust_deposit_v as p')
    .join('credential_schema_v as c', 'c.entry_id', 'p.schema_id')
    .whereIn('p.vs_id', entryIds.map(String))
    .andWhere('p.deleted', false)
    .whereRaw(p.text, p.bindings)
    .whereRaw(c.text, c.bindings)
    .orderByRaw(`p.vs_id, p.schema_id, ${roleOrderSql('p.role')}`)) as Row[]
  for (const r of rows) {
    const list = out.get(Number(r.vs_id)) ?? []
    list.push({
      schema_id: encodeInt64(r.schema_id as string),
      ecosystem_id: encodeInt64(r.ecosystem_id as string),
      role: r.role as string,
      accreditation_ids: ((r.accreditation_ids as (string | number)[]) ?? []).map((id) => encodeInt64(id)),
    })
    out.set(Number(r.vs_id), list)
  }
  return out
}
