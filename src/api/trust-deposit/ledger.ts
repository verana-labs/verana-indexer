import { encodeDec18, encodeInt64, encodeTimeNs } from '../../core/encode'
import { type Coin, type Db, toNs } from '../../core/types'
import { isZeroDecimal } from '../../modules/td/deposit'
import { pegInForce } from '../../modules/td/epoch_state'
import { genesisRateAt, repayCoin } from '../../modules/td/repay'
import { fiatValue, repayPrice } from '../../modules/td/rounding'
import { type RouteCtx, responseTimeNs } from '../framework'

export type Row = Record<string, unknown>

export const dec = (v: unknown): string => encodeDec18(String(v))

export const id = (v: unknown): string => encodeInt64(String(v))

export const idOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : id(v))

export const decOrNull = (v: unknown): string | null => (v === null || v === undefined ? null : dec(v))

export const timeOrNull = (v: unknown): string | null =>
  v === null || v === undefined ? null : encodeTimeNs(toNs(v as string), 'sub')

// A stored count column
export const count = (v: unknown): number => Number(v)

const PEG_CACHE = 256

const pegCache = new WeakMap<Db, Map<number, Promise<string>>>()

// `tu_peg_value` in force after the response block. A chain with no epoch state yet stands at the genesis parameter, which
// the peg equals until an epoch closes.
export function pegAtHeight(db: Db, height: number): Promise<string> {
  let byHeight = pegCache.get(db)
  if (!byHeight) {
    byHeight = new Map()
    pegCache.set(db, byHeight)
  }
  let hit = byHeight.get(height)
  if (!hit) {
    if (byHeight.size >= PEG_CACHE) byHeight.delete(byHeight.keys().next().value as number)
    hit = (async () => {
      const peg = await pegInForce(db, height)
      if (peg === null) throw new Error(`no td state at block ${height}`)
      return dec(peg)
    })()
    const cache = byHeight
    hit.catch(() => cache.delete(height))
    byHeight.set(height, hit)
  }
  return hit
}

export const pegOf = (ctx: RouteCtx): Promise<string> => pegAtHeight(ctx.db, ctx.height)

// The ledger columns of a deposit as the summaries carry them
export function ledgerBody(row: Row, peg: string): Record<string, unknown> {
  return {
    tu: dec(row.tu),
    fiat_cost: dec(row.fiat_cost),
    fiat_value: fiatValue(row.tu, peg),
    unrepaid_slash: dec(row.unrepaid_slash),
    unrepaid_fiat: dec(row.unrepaid_fiat),
    slash_count: count(row.slash_count),
    excluded: row.excluded === true,
    barred: !isZeroDecimal(row.unrepaid_slash) || row.excluded === true,
  }
}

export type RepayAmount = (unrepaidSlash: unknown, unrepaidFiat: unknown, deleted?: boolean) => Coin | null

// `repay_amount` of the deposits of a response: the rate entry and the peg are read once
export async function repayAmounts(ctx: RouteCtx): Promise<RepayAmount> {
  const rate = await genesisRateAt(ctx.db, ctx.height, await responseTimeNs(ctx))
  const price = rate ? repayPrice(rate.rate, rate.scale) : null
  let peg: string | null = null
  if (price !== null) peg = await pegOf(ctx)
  return (unrepaidSlash, unrepaidFiat, deleted = false) =>
    repayCoin(price, peg, { unrepaidSlash, unrepaidFiat, deleted })
}

// The vid of each (vs_id, height): the entry as it stood at that block
export async function vidsAt(db: Db, pairs: { vsId: unknown; height: unknown }[]): Promise<Map<string, string>> {
  const out = new Map<string, string>()
  const wanted = [...new Map(pairs.map((p) => [`${p.vsId}@${p.height}`, p])).values()]
  if (wanted.length === 0) return out
  const values = wanted.map(() => '(?::int8, ?::int8)').join(', ')
  const { rows } = (await db.raw(
    `SELECT x.vs, x.h, s.vid FROM (VALUES ${values}) AS x(vs, h)
     JOIN verifiable_service_v s ON s.entry_id = x.vs AND s.valid_from <= x.h AND (s.valid_to IS NULL OR s.valid_to > x.h)`,
    wanted.flatMap((p) => [String(p.vsId), String(p.height)])
  )) as { rows: Row[] }
  for (const r of rows) out.set(`${r.vs}@${r.h}`, String(r.vid))
  return out
}
