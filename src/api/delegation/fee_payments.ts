import { feePaymentJson } from '../../modules/de/fee_payment'
import { applyIdPage, type Body, type RouteCtx, upToHeight } from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'

export async function listFeePayments(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(ctx.db('fee_payment as f'), 'f.height', ctx.view)
  if (p.fee_payer !== undefined) q.where('f.fee_payer', p.fee_payer as string)
  if (p.grantee !== undefined) q.where('f.grantee', p.grantee as string)
  if (p.payer_corporation_id !== undefined) q.where('f.payer_corporation_id', String(p.payer_corporation_id))
  if (p.granter_corporation_id !== undefined) q.where('f.granter_corporation_id', String(p.granter_corporation_id))
  if (p.sponsor_corporation_id !== undefined) q.where('f.sponsor_corporation_id', String(p.sponsor_corporation_id))
  if (p.min_time !== undefined) whereTimeFrom(q, 'f.time_ns', p.min_time as bigint)
  if (p.max_time !== undefined) whereTimeBefore(q, 'f.time_ns', p.max_time as bigint)
  const rows = await applyIdPage(q.select('f.*'), ctx.page, 'f.id')
  return { fee_payments: rows.map(feePaymentJson) }
}
