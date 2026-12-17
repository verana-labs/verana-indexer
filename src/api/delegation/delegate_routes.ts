import { MSG_TYPE_NAMES } from '../../modules/de/values'
import {
  accountParser,
  applyIdPage,
  type Body,
  defineRoute,
  enumParser,
  notFound,
  param,
  parseBoolean,
  parseTimestamp,
  parseUint64,
  type Route,
  type RouteCtx,
  responseTimeNs,
} from '../framework'
import { whereModifiedAfter } from '../framework/modified'
import { delegatesAt, type Row, renderDelegates } from './delegate_view'

const ENTITY = 'DELEGATE_AUTHORIZATION'

// An item of the entry's key after the instant, up to the response block
const itemAfter = (ctx: RouteCtx, after: bigint) =>
  whereModifiedAfter(
    ctx
      .db('activity_items as i')
      .select(ctx.db.raw('1'))
      .where('i.entity_type', ENTITY)
      .whereRaw("i.entity_key = v.corporation_id::text || '/' || v.delegate")
      .where('i.height', '<=', ctx.height),
    'i.time_ns',
    after
  )

async function listDelegates(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = delegatesAt(ctx).select('v.*')
  if (p.corporation_id !== undefined) q.where('v.corporation_id', p.corporation_id.toString())
  if (p.delegate !== undefined) q.where('v.delegate', p.delegate.text)
  if (p.msg_type !== undefined) q.whereRaw('v.msg_types @> ARRAY[?]::text[]', [p.msg_type])
  if (p.include_deleted !== true) q.where('v.deleted', false)
  if (p.only_active === true) {
    const nowNs = (await responseTimeNs(ctx)).toString()
    q.where('v.deleted', false).whereRaw('NOT (v.period IS NULL AND v.expiration IS NOT NULL AND v.expiration <= ?)', [
      nowNs,
    ])
  }
  if (p.cgf_accepted !== undefined) {
    const nowNs = (await responseTimeNs(ctx)).toString()
    const accepted = `(v.accepted_cgf_version = c.active_version OR (v.accepted_cgf_version <> 0 AND c.acceptance_deadline IS NOT NULL AND c.acceptance_deadline > ?))`
    q.join('corporation_v as c', (j) =>
      j
        .on('c.entry_id', 'v.corporation_id')
        .andOn(ctx.db.raw('c.valid_from <= ?', [ctx.height]))
        .andOn(ctx.db.raw('(c.valid_to IS NULL OR c.valid_to > ?)', [ctx.height]))
    ).whereRaw(p.cgf_accepted ? accepted : `NOT ${accepted}`, [nowNs])
  }
  if (p.modified_after !== undefined) q.whereExists(itemAfter(ctx, p.modified_after))
  const rows = (await applyIdPage(q, ctx.page, 'v.entry_id')) as Row[]
  return { delegate_authorizations: await renderDelegates(ctx, rows) }
}

async function getDelegate(ctx: RouteCtx): Promise<Body> {
  const p = ctx.params
  const rows = (await delegatesAt(ctx)
    .where('v.corporation_id', p.corporation_id.toString())
    .where('v.delegate', p.delegate.text)
    .orderBy([
      { column: 'v.deleted', order: 'asc' },
      { column: 'v.entry_id', order: 'desc' },
    ])
    .limit(1)
    .select('v.*')) as Row[]
  if (rows.length === 0)
    throw notFound(`no delegate authorization of corporation ${p.corporation_id} for ${p.delegate.text}`)
  return { delegate_authorization: (await renderDelegates(ctx, rows))[0] }
}

const delegate = (required: boolean) => param('delegate', accountParser('verana'), { required })

export const delegateRoutes: Route[] = [
  defineRoute({
    path: '/v5/delegation/delegate-authorizations',
    response: 'DelegateAuthorization',
    pagination: 'id',
    params: [
      param('corporation_id', parseUint64),
      delegate(false),
      param('msg_type', enumParser(MSG_TYPE_NAMES)),
      param('only_active', parseBoolean),
      param('cgf_accepted', parseBoolean),
      param('include_deleted', parseBoolean),
      param('modified_after', parseTimestamp),
    ],
    handler: listDelegates,
  }),
  defineRoute({
    path: '/v5/delegation/delegate-authorization',
    response: 'DelegateAuthorization',
    params: [param('corporation_id', parseUint64, { required: true }), delegate(true)],
    handler: getDelegate,
  }),
]
