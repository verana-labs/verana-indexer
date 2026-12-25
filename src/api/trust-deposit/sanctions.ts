import { encodeTimeNs } from '../../core/encode'
import { toNs } from '../../core/types'
import { SANCTION_TABLE } from '../../modules/td/sanction_rows'
import { applyIdPage, type Body, type RouteCtx, upToHeight } from '../framework'
import { whereTimeBefore, whereTimeFrom } from '../framework/modified'
import { decOrNull, id, idOrNull, type Row, vidsAt } from './ledger'

const bool = (v: unknown): boolean | null => (v === null || v === undefined ? null : v === true)

// TD-QRY-13: the slashes, exclusions and repayments up to the response block, newest first
export async function listSanctions(ctx: RouteCtx): Promise<Body> {
  if (ctx.page.kind !== 'id') throw new Error('the route paginates by id')
  const p = ctx.params
  const q = upToHeight(ctx.db(`${SANCTION_TABLE} as s`), 's.height', ctx.view)
  if (p.kind !== undefined) q.where('s.kind', p.kind)
  if (p.corporation_id !== undefined) q.where('s.corporation_id', p.corporation_id.toString())
  if (p.ecosystem_id !== undefined) q.where('s.ecosystem_id', p.ecosystem_id.toString())
  if (p.min_time !== undefined) whereTimeFrom(q, 's.time_ns', p.min_time as bigint)
  if (p.max_time !== undefined) whereTimeBefore(q, 's.time_ns', p.max_time as bigint)
  if (p.min_time !== undefined && p.max_time !== undefined && p.min_time > p.max_time) q.whereRaw('false')
  const rows = (await applyIdPage(q, ctx.page, 's.id').select('s.*')) as Row[]
  const vids = await vidsAt(
    ctx.db,
    rows.filter((r) => r.vs_id !== null).map((r) => ({ vsId: r.vs_id, height: r.height }))
  )
  return {
    sanctions: rows.map((r) => ({
      id: id(r.id),
      kind: r.kind,
      origin: r.origin,
      height: id(r.height),
      time: encodeTimeNs(toNs(r.time_ns as string), 'sub'),
      tx_hash: r.tx_hash ?? null,
      msg_index: r.msg_index === null ? null : Number(r.msg_index),
      proposal_id: r.proposal_id ?? null,
      msg: r.msg ?? null,
      msg_type_url: r.msg_type_url ?? null,
      msg_type: r.msg_type ?? null,
      signer: r.signer ?? null,
      acting_corporation_id: idOrNull(r.acting_corporation_id),
      corporation_id: id(r.corporation_id),
      vs_id: idOrNull(r.vs_id),
      schema_id: idOrNull(r.schema_id),
      role: r.role ?? null,
      vid: r.vs_id === null ? null : (vids.get(`${r.vs_id}@${r.height}`) ?? null),
      ecosystem_id: idOrNull(r.ecosystem_id),
      percent: decOrNull(r.percent),
      exclude: bool(r.exclude),
      excluded: bool(r.excluded),
      tu_amount: decOrNull(r.tu_amount),
      slashed_fiat: decOrNull(r.slashed_fiat),
      debt_tu: decOrNull(r.debt_tu),
      debt_fiat: decOrNull(r.debt_fiat),
      repay_amount:
        r.kind === 'REPAYMENT'
          ? { denom: 'uvna', amount: r.repay_amount === null ? '0' : String(r.repay_amount) }
          : null,
      funding_account: r.funding_account ?? null,
      bar_change: r.bar_change ?? null,
    })),
  }
}
