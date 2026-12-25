import type { Knex } from 'knex'
import { msgTypeUrls } from '../../modules/de/values'
import { applyIdPage, atHeight, type Body, type RouteCtx, responseTimeNs } from '../framework'
import { whereModifiedAfter } from '../framework/modified'
import { renderFeeGrants } from './fee_grant_view'

// Grants with an item strictly after the instant, at or before the response block
function whereItemAfter(q: Knex.QueryBuilder, ctx: RouteCtx, after: bigint): void {
  q.whereExists(
    whereModifiedAfter(
      ctx
        .db('activity_items as i')
        .select(ctx.db.raw('1'))
        .where('i.entity_type', 'FEE_GRANT')
        .whereRaw("i.entity_key = v.grantor_corporation_id::text || '/' || v.grantee")
        .where('i.height', '<=', String(ctx.height)),
      'i.time_ns',
      after
    )
  )
}

// The slot of the grant holds an allowance at the response block
const PRESENT = `EXISTS (
  SELECT 1 FROM feegrant_slot s
  JOIN corporation_v c ON c.policy_address = s.granter
    AND c.valid_from <= ? AND (c.valid_to IS NULL OR c.valid_to > ?)
  WHERE c.entry_id = v.grantor_corporation_id AND s.grantee = v.grantee
    AND s.valid_from <= ? AND (s.valid_to IS NULL OR s.valid_to > ?))`

const presentBindings = (ctx: RouteCtx): string[] => Array(4).fill(String(ctx.height))

export async function listFeeGrants(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = atHeight(ctx.db('fee_grant_v as v'), ctx.view, { alias: 'v', current: true })
  if (p.include_deleted !== true) q.where('v.deleted', false)
  if (p.kind !== undefined) q.where('v.kind', p.kind as string)
  if (p.grantor_corporation_id !== undefined) q.where('v.grantor_corporation_id', String(p.grantor_corporation_id))
  if (p.grantee !== undefined) q.where('v.grantee', p.grantee as string)
  if (p.vs_id !== undefined) {
    const contributes = (s: Knex.QueryBuilder): Knex.QueryBuilder =>
      s
        .select(ctx.db.raw('1'))
        .where('s.entry_id', String(p.vs_id))
        .whereRaw('s.corporation_id = v.grantor_corporation_id')
        .whereRaw('s.vs_account = v.grantee')
        .whereRaw('jsonb_array_length(s.fee_spend_limit) > 0')
    q.where('v.kind', 'VS_ACCOUNT').where((b) => {
      b.where((live) =>
        live
          .where('v.deleted', false)
          .whereExists(
            contributes(atHeight(ctx.db('verifiable_service_v as s'), ctx.view, { alias: 's', current: true }))
          )
      )
      if (p.include_deleted === true)
        b.orWhere((ended) =>
          ended.where('v.deleted', true).whereExists(
            contributes(ctx.db('verifiable_service_v as s'))
              .whereRaw('s.valid_from <= COALESCE(v.deleted_height - 1, ?)', [String(ctx.height)])
              .whereRaw('(s.valid_to IS NULL OR s.valid_to > COALESCE(v.deleted_height - 1, ?))', [String(ctx.height)])
          )
        )
    })
  }
  if (p.msg_type !== undefined) {
    const urls = msgTypeUrls(p.msg_type as string)
    q.where((b) => {
      b.where((n) => n.where('v.kind', '<>', 'SPONSORSHIP').whereRaw('v.msg_types @> ARRAY[?]::text[]', [p.msg_type]))
      if (urls.length > 0)
        b.orWhere((s) => s.where('v.kind', 'SPONSORSHIP').whereRaw('v.allowed_msg_type_urls @> ?::text[]', [urls]))
    })
  }
  if (p.allowance_present !== undefined) {
    if (p.allowance_present === true) q.where('v.deleted', false).whereRaw(PRESENT, presentBindings(ctx))
    else q.where((b) => b.where('v.deleted', true).orWhereRaw(`NOT ${PRESENT}`, presentBindings(ctx)))
  }
  if (p.only_active === true) {
    const now = (await responseTimeNs(ctx)).toString()
    q.where('v.deleted', false)
      .whereRaw(PRESENT, presentBindings(ctx))
      .where((b) => b.whereNotNull('v.period').orWhereNull('v.expiration').orWhere('v.expiration', '>', now))
  }
  if (p.modified_after !== undefined) whereItemAfter(q, ctx, p.modified_after as bigint)
  const rows = await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')
  return { fee_grants: await renderFeeGrants(ctx, rows, true) }
}
