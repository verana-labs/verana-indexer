import { barredSql } from '../../modules/td/barred'
import { applyIdPage, atHeight, type Body, type RouteCtx } from '../framework'
import { enrich, trustRequestOf } from '../trust'
import { addParticipationActions } from './actions'
import { pegOf } from './ledger'
import { depositsAt, renderDeposits } from './view'

// Deposits across the network; live ones unless `include_deleted`
export async function listParticipationDeposits(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const trust = trustRequestOf(p)
  const q = depositsAt(ctx).select('v.*')
  if (p.include_deleted !== true) q.where('v.deleted', false)
  if (p.vs_id !== undefined) q.where('v.vs_id', p.vs_id.toString())
  if (p.schema_id !== undefined) q.where('v.schema_id', p.schema_id.toString())
  if (p.role !== undefined) q.where('v.role', p.role)
  if (p.has_accreditations !== undefined)
    q.whereRaw(`cardinality(v.accreditation_ids) ${p.has_accreditations ? '>' : '='} 0`)
  if (p.barred !== undefined) q.whereRaw(p.barred ? barredSql('v') : `NOT ${barredSql('v')}`)
  if (p.excluded !== undefined) q.where('v.excluded', p.excluded)
  if (p.min_tu !== undefined) q.where('v.tu', '>=', p.min_tu.text)
  if (p.max_tu !== undefined) q.where('v.tu', '<', p.max_tu.text)
  if (p.corporation_id !== undefined)
    q.whereIn(
      'v.vs_id',
      ctx.db('verifiable_service_v').where('corporation_id', p.corporation_id.toString()).select('entry_id')
    )
  if (p.vid !== undefined)
    q.whereIn(
      'v.vs_id',
      atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true })
        .where('s.vid', p.vid)
        .select('s.entry_id')
    )
  if (p.ecosystem_id !== undefined)
    q.whereIn(
      'v.schema_id',
      ctx.db('credential_schema_v').where('ecosystem_id', p.ecosystem_id.toString()).select('entry_id')
    )
  const rows = (await applyIdPage(q, ctx.page, 'v.entry_id')) as Record<string, unknown>[]
  const deposits = await renderDeposits(ctx, rows)
  await addParticipationActions(ctx, deposits, p.for_corporation_id)
  await enrich(
    ctx,
    deposits.map((body) => ({ body, vsId: String(body.vs_id) })),
    { names: false, trust }
  )
  return { participation_trust_deposits: deposits, tu_peg_value: await pegOf(ctx) }
}
