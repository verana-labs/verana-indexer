// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The expected response objects at a height, built from the model and the joins the responses read.
import { type Fx, type RateInfo, rateAt, vsAt } from './_fixture'
import { type BarRow, type Last, type Ledger, ledgerFields, type PtdRow, type TdRow, type World } from './_model'
import { D18, dec, decOut } from './_recording'

export interface Ex {
  [k: string]: any
}

export interface Joins {
  vid(vs: string): string
  eco(schema: string): string
  // the exchange rate that prices uvna in the main fiat currency at the height
  rate: RateInfo | null
}

export async function joinsAt(fx: Fx, h: number, schemas: string[]): Promise<Joins> {
  const vs = await vsAt(fx, h)
  const { ecoOfSchema } = await import('./_fixture')
  const eco = new Map<string, string>()
  for (const s of new Set(schemas)) eco.set(s, await ecoOfSchema(fx, s))
  const rate = await rateAt(fx, h)
  return { vid: (id) => vs.get(id)?.vid, eco: (s) => eco.get(s) as string, rate }
}

// tu x peg, rounded down to 18 digits
export const fiatValue = (tu: bigint, peg: bigint): bigint => (tu * peg) / D18

export const barredOf = (l: Ledger): boolean => l.slash > 0n || l.excluded

// What repaying the debt of a deposit would debit: the price of one uvna is 10^scale / rate rounded down to 18 digits,
// the amount is the fiat debt over it rounded up. null without a debt, on a deleted deposit and when the rate or the peg
// cannot price.
export function repayAmount(
  j: Pick<Joins, 'rate'>,
  peg: bigint,
  l: Pick<Ledger, 'slash' | 'unrepaidFiat'>,
  deleted = false
): { denom: string; amount: string } | null {
  if (l.slash === 0n || deleted) return null
  const r = j.rate
  if (!r?.usable || peg === 0n) return null
  const price = (10n ** BigInt(r.scale) * D18) / r.rate
  if (price === 0n) return null
  return { denom: 'uvna', amount: ((l.unrepaidFiat + price - 1n) / price).toString() }
}

const lastOf = (l: Last | null | undefined): { time: string | null; height: string | null } => ({
  time: l ? l.time : null,
  height: l ? String(l.height) : null,
})

// A deposit of a corporation at a height: the summary of the spec
export function tdSummary(w: World, corp: string, h: number): Ex | null {
  const l = w.tdLedger(corp, h)
  if (l === null) return null
  const peg = w.epochState(h).peg
  return {
    corporation_id: corp,
    tu: decOut(l.tu),
    fiat_cost: decOut(l.fiat),
    fiat_value: decOut(fiatValue(l.tu, peg)),
    tu_peg_value: decOut(peg),
    unrepaid_slash: decOut(l.slash),
    unrepaid_fiat: decOut(l.unrepaidFiat),
    slash_count: l.count,
    excluded: l.excluded,
    barred: barredOf(l),
  }
}

// The live deposits of the entries a corporation owns at a height
export function liveOwned(w: World, corp: string, h: number): PtdRow[] {
  return w.livePtd(h).filter((r) => w.ownerOf(r.vs) === corp)
}

// Get Trust Deposit: the summary and the counts of the method
export function tdJson(w: World, corp: string, h: number, j: Joins): Ex {
  const row = w.tdOf(corp, h) as TdRow
  const l = row.ledger.at(h) as Ledger
  const peg = w.epochState(h).peg
  const owned = liveOwned(w, corp, h)
  const s = lastOf(row.slashed.at(h))
  const r = lastOf(row.repaid.at(h))
  return {
    ...(tdSummary(w, corp, h) as Ex),
    last_slashed: s.time,
    last_slashed_height: s.height,
    last_repaid: r.time,
    last_repaid_height: r.height,
    participations: owned.length,
    barred_participations: owned.filter((x) => barredOf(x.ledger.at(h) as Ledger)).length,
    ecosystem_bars: w.liveBars(h).filter((b) => b.corp === corp).length,
    repay_amount: repayAmount(j, peg, l),
  }
}

// The key, ledger and marker of a participation deposit: the ParticipationSummary of the spec
export function summary(w: World, r: PtdRow, h: number, j: Joins): Ex {
  const l = r.ledger.at(h) as Ledger
  const peg = w.epochState(h).peg
  return {
    vs_id: r.vs,
    schema_id: r.schema,
    role: r.role,
    corporation_id: w.ownerOf(r.vs),
    ecosystem_id: j.eco(r.schema),
    ...ledgerFields(l),
    fiat_value: decOut(fiatValue(l.tu, peg)),
    barred: barredOf(l),
    accreditation_ids: r.ids.at(h),
    ...w.markerAt(r.end, h),
  }
}

// Get Participation Trust Deposit: the summary and the fields of the method
export function ptdJson(w: World, r: PtdRow, h: number, j: Joins): Ex {
  const l = r.ledger.at(h) as Ledger
  const peg = w.epochState(h).peg
  const sums = r.sums.at(h)
  const part = w.partLast.get(`${r.vs}/${r.schema}/${r.role}`)
  const s = lastOf(part?.slashed.at(h))
  const p = lastOf(part?.repaid.at(h))
  const owner = w.ownerOf(r.vs) as string
  const eco = j.eco(r.schema)
  const deleted = !w.liveAt(r.end, h)
  return {
    id: undefined,
    ...summary(w, r, h, j),
    vid: j.vid(r.vs),
    last_slashed: s.time,
    last_slashed_height: s.height,
    last_repaid: p.time,
    last_repaid_height: p.height,
    slashed_tu: decOut(sums?.slashedTu ?? 0n),
    slashed_fiat: decOut(sums?.slashedFiat ?? 0n),
    repaid_tu: decOut(sums?.repaidTu ?? 0n),
    repaid_fiat: decOut(sums?.repaidFiat ?? 0n),
    corporation_barred: w.tdBarred(owner, h),
    ecosystem_barred: w.liveBarOf(eco, owner, h) !== undefined,
    repay_amount: repayAmount(j, peg, l, deleted),
  }
}

// An EcosystemBar at a height; `expand` turns each key into its ParticipationSummary
export function barJson(w: World, b: BarRow, h: number, j: Joins, expand = false): Ex {
  const parts = b.parts.at(h) ?? []
  return {
    id: undefined,
    ecosystem_id: b.eco,
    corporation_id: b.corp,
    participations: parts.map((x) => {
      if (!expand) return { vs_id: x.vs, schema_id: x.schema, role: x.role }
      const row = w.ptdOf(x.vs, x.schema, x.role, h) as PtdRow
      return summary(w, row, h, j)
    }),
    ...w.markerAt(b.end, h),
  }
}

// A mint as List Mints serves it
export function mintJson(m: { [k: string]: any }, j: Joins): Ex {
  return {
    id: undefined,
    height: String(m.height),
    time: m.time,
    tx_hash: m.tx_hash,
    msg_index: m.msg_index,
    msg: m.msg,
    corporation_id: m.corp,
    vs_id: m.vs,
    schema_id: m.schema,
    role: m.role,
    vid: j.vid(m.vs),
    ecosystem_id: j.eco(m.schema),
    amount: { denom: 'uvna', amount: m.amount },
    minted_tu: decOut(dec(m.tu)),
    minted_fiat: decOut(dec(m.fiat)),
    tu_peg_value: decOut(dec(m.peg)),
    accreditation_id: m.accreditation_id,
  }
}

// An object against the expected one: a key whose expectation is undefined is only present, `id` of a row is not compared
export function expectLike(actual: any, want: Ex, where = '', skip: string[] = []): void {
  const exp: Ex = {}
  const got: Ex = {}
  for (const [k, v] of Object.entries(want)) {
    if (skip.includes(k)) continue
    if (v === undefined) {
      expect({ k, present: k in actual }).toEqual({ k, present: true })
      continue
    }
    exp[k] = v
    got[k] = actual[k]
  }
  expect({ where, ...got }).toEqual({ where, ...exp })
  // fields M6 serves on the objects of this model
  const served = ['issued', 'verified', 'exchange_id']
  expect(
    Object.keys(actual)
      .filter((k) => !served.includes(k) || k in want)
      .sort()
  ).toEqual(Object.keys(want).sort())
}
