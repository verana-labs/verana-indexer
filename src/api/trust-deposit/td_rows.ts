import type { Knex } from 'knex'
import { encodeInt64 } from '../../core/encode'
import { SANCTION_TABLE } from '../../modules/td/sanction_rows'
import { atHeight, type Body, type RouteCtx } from '../framework'
import { inForce } from '../participants/live'
import { liveBarCounts } from './bar_rows'
import { ledgerBody, pegOf, type Row, repayAmounts, timeOrNull } from './ledger'

export const TRUST_DEPOSITS = 'trust_deposit_v'

// The trust deposits in force at the response block; the entry id is the corporation id
export const tdAt = (ctx: RouteCtx, alias = 't'): Knex.QueryBuilder =>
  atHeight(ctx.db(`${TRUST_DEPOSITS} as ${alias}`), ctx.view, { alias, current: true })

// The corporations of `ids` whose deposit is barred at the response block
export async function barredCorporations(ctx: RouteCtx, ids: string[]): Promise<Set<string>> {
  const wanted = [...new Set(ids)]
  if (wanted.length === 0) return new Set()
  const rows = (await tdAt(ctx)
    .whereIn('t.entry_id', wanted)
    .whereRaw('(t.unrepaid_slash > 0 OR t.excluded)')
    .select('t.entry_id')) as Row[]
  return new Set(rows.map((r) => String(r.entry_id)))
}

// TrustDepositSummary objects in the order of the rows
export async function renderSummaries(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  if (rows.length === 0) return []
  const peg = await pegOf(ctx)
  return rows.map((row) => summaryBody(row, peg))
}

function summaryBody(row: Row, peg: string): Body {
  const ledger = ledgerBody(row, peg)
  return {
    corporation_id: encodeInt64(row.entry_id as string),
    tu: ledger.tu,
    fiat_cost: ledger.fiat_cost,
    fiat_value: ledger.fiat_value,
    tu_peg_value: peg,
    unrepaid_slash: ledger.unrepaid_slash,
    unrepaid_fiat: ledger.unrepaid_fiat,
    slash_count: ledger.slash_count,
    excluded: ledger.excluded,
    barred: ledger.barred,
  }
}

async function participationCounts(
  ctx: RouteCtx,
  ids: string[]
): Promise<Map<string, { total: number; barred: number }>> {
  const out = new Map<string, { total: number; barred: number }>()
  const p = inForce(ctx.view, 'p')
  const s = inForce(ctx.view, 's')
  const { rows } = (await ctx.db.raw(
    `SELECT s.corporation_id, count(*) AS n, count(*) FILTER (WHERE p.unrepaid_slash > 0 OR p.excluded) AS b
     FROM participation_trust_deposit_v p
     JOIN verifiable_service_v s ON s.entry_id = p.vs_id AND ${s.text}
     WHERE ${p.text} AND p.deleted = false AND s.corporation_id IN (${ids.map(() => '?').join(', ')})
     GROUP BY s.corporation_id`,
    [...s.bindings, ...p.bindings, ...ids]
  )) as { rows: Row[] }
  for (const r of rows) out.set(String(r.corporation_id), { total: Number(r.n), barred: Number(r.b) })
  return out
}

// The latest network slash and network-form repayment of each corporation
async function lastOfCorporations(ctx: RouteCtx, ids: string[]): Promise<Map<string, Record<string, Row>>> {
  const out = new Map<string, Record<string, Row>>()
  const { rows } = (await ctx.db.raw(
    `SELECT DISTINCT ON (corporation_id, kind) corporation_id, kind, height, time_ns FROM ${SANCTION_TABLE}
     WHERE (kind = 'NETWORK_SLASH' OR (kind = 'REPAYMENT' AND vs_id IS NULL)) AND height <= ?
       AND corporation_id IN (${ids.map(() => '?').join(', ')})
     ORDER BY corporation_id, kind, id DESC`,
    [String(ctx.height), ...ids]
  )) as { rows: Row[] }
  for (const r of rows) {
    const entry = out.get(String(r.corporation_id)) ?? {}
    entry[String(r.kind)] = r
    out.set(String(r.corporation_id), entry)
  }
  return out
}

// TD-QRY-1 objects: the summary and the network slash and repayment, the counts and the repay amount
export async function renderTrustDeposits(ctx: RouteCtx, rows: Row[]): Promise<Body[]> {
  if (rows.length === 0) return []
  const ids = rows.map((r) => String(r.entry_id))
  const peg = await pegOf(ctx)
  const [counts, bars, last, repay] = await Promise.all([
    participationCounts(ctx, ids),
    liveBarCounts(ctx, ids),
    lastOfCorporations(ctx, ids),
    repayAmounts(ctx),
  ])
  return rows.map((row) => {
    const key = String(row.entry_id)
    const slashed = last.get(key)?.NETWORK_SLASH
    const repaid = last.get(key)?.REPAYMENT
    const held = counts.get(key)
    return {
      ...summaryBody(row, peg),
      last_slashed: timeOrNull(slashed?.time_ns),
      last_slashed_height: slashed ? encodeInt64(slashed.height as string) : null,
      last_repaid: timeOrNull(repaid?.time_ns),
      last_repaid_height: repaid ? encodeInt64(repaid.height as string) : null,
      participations: held?.total ?? 0,
      barred_participations: held?.barred ?? 0,
      ecosystem_bars: bars.get(key) ?? 0,
      repay_amount: repay(row.unrepaid_slash, row.unrepaid_fiat),
    }
  })
}
