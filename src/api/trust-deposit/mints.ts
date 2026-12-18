import { encodeTimeNs } from '../../core/encode'
import { toNs } from '../../core/types'
import { MINT_TABLE } from '../../modules/td/mints'
import { applyIdPage, type Body, type RouteCtx, upToHeight } from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'
import { dec, id, idOrNull, type Row, vidsAt } from './ledger'

// TD-QRY-12: the mints up to the response block, newest first
export async function listMints(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(ctx.db(`${MINT_TABLE} as m`), 'm.height', ctx.view)
  for (const name of ['corporation_id', 'vs_id', 'schema_id', 'ecosystem_id'])
    if (p[name] !== undefined) q.where(`m.${name}`, p[name].toString())
  if (p.role !== undefined) q.where('m.role', p.role)
  if (p.exchange_id !== undefined) q.whereRaw('lower(m.exchange_id) = ?', [String(p.exchange_id).toLowerCase()])
  if (p.tx_hash !== undefined) q.where('m.tx_hash', String(p.tx_hash).toUpperCase())
  if (p.min_time !== undefined) whereTimeFrom(q, 'm.time_ns', p.min_time as bigint)
  if (p.max_time !== undefined) whereTimeBefore(q, 'm.time_ns', p.max_time as bigint)
  if (p.min_time !== undefined && p.max_time !== undefined && p.min_time > p.max_time) q.whereRaw('false')
  const rows = (await applyIdPage(q, ctx.page, 'm.id').select('m.*')) as Row[]
  const vids = await vidsAt(
    ctx.db,
    rows.map((r) => ({ vsId: r.vs_id, height: r.height }))
  )
  return {
    mints: rows.map((r) => ({
      id: id(r.id),
      height: id(r.height),
      time: encodeTimeNs(toNs(r.time_ns as string), 'sub'),
      tx_hash: r.tx_hash ?? null,
      msg_index: r.msg_index === null ? null : Number(r.msg_index),
      msg: r.msg ?? null,
      corporation_id: id(r.corporation_id),
      vs_id: id(r.vs_id),
      schema_id: id(r.schema_id),
      role: r.role,
      vid: vids.get(`${r.vs_id}@${r.height}`) ?? null,
      ecosystem_id: id(r.ecosystem_id),
      amount: { denom: 'uvna', amount: String(r.amount) },
      minted_tu: dec(r.minted_tu),
      minted_fiat: dec(r.minted_fiat),
      tu_peg_value: dec(r.tu_peg_value),
      accreditation_id: idOrNull(r.accreditation_id),
      exchange_id: r.exchange_id ?? null,
    })),
  }
}
