import { encodeInt64 } from '../../core/encode'
import { itemFields } from '../../core/store/entity_table'
import type { Json } from '../../core/types'
import { SPONSOR_FAILURE } from '../../modules/de/entities'
import { applyIdPage, atHeight, type Body, type RouteCtx, upToHeight } from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'

type Row = Record<string, unknown>

const encode = (name: string, value: unknown): Json => {
  const field = itemFields(SPONSOR_FAILURE).get(name)
  if (!field) throw new Error(`SPONSOR_FAILURE: no field ${name}`)
  return value === null || value === undefined ? null : field.encode(value)
}

export const renderSponsorFailure = (r: Row): Json => ({
  id: encodeInt64(String(r.entry_id)),
  sponsor_corporation_id: encode('sponsor_corporation_id', r.sponsor_corporation_id),
  sponsored_corporation_id: encode('sponsored_corporation_id', r.sponsored_corporation_id),
  msg_type: encode('msg_type', r.msg_type),
  totals: encode('totals', r.totals),
  origin: encode('origin', r.origin),
  height: encode('height', r.height),
  time: encode('time', r.time_ns),
  tx_hash: encode('tx_hash', r.tx_hash),
  msg_index: encode('msg_index', r.msg_index),
  proposal_id: encode('proposal_id', r.proposal_id),
  msg: encode('msg', r.msg),
  msg_type_url: encode('msg_type_url', r.msg_type_url),
})

// The failures of the blocks up to the response block; `min_time` inclusive, `max_time` exclusive
export async function listSponsorFailures(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(
    atHeight(ctx.db('sponsor_failure_v as v'), ctx.view, {
      alias: 'v',
      current: true,
    }),
    'v.height',
    ctx.view
  )
  if (p.sponsor_corporation_id !== undefined) q.where('v.sponsor_corporation_id', String(p.sponsor_corporation_id))
  if (p.sponsored_corporation_id !== undefined)
    q.where('v.sponsored_corporation_id', String(p.sponsored_corporation_id))
  if (p.msg_type !== undefined) q.where('v.msg_type', p.msg_type)
  if (p.min_time !== undefined) whereTimeFrom(q, 'v.time_ns', p.min_time as bigint)
  if (p.max_time !== undefined) whereTimeBefore(q, 'v.time_ns', p.max_time as bigint)
  const rows = (await applyIdPage(q.select('v.*'), ctx.page, 'v.entry_id')) as Row[]
  return { sponsor_failures: rows.map(renderSponsorFailure) }
}
