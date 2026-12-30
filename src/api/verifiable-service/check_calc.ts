import { DEC18_SCALE, encodeCoins, encodeDec18 } from '../../core/encode'
import {
  amountOf as amountIn,
  availableFeeSpend,
  expired,
  isObj,
  coinsOf as readCoins,
  timeOf,
} from '../delegation/fee_allowance'

// The arithmetic and the verdict rules of Check VS Account Message: pure functions, nothing here reads a database or a node.

export type Tri = boolean | null

export interface CoinN {
  denom: string
  amount: bigint
}

export const NATIVE = 'uvna'

export const and3 = (...v: Tri[]): Tri => (v.includes(false) ? false : v.includes(null) ? null : true)
export const not3 = (v: Tri): Tri => (v === null ? null : !v)

// The reasons in the order of the table
export const REASONS = [
  'WRONG_STATE',
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'PARTICIPATION_BARRED',
  'CORPORATION_BARRED',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'NO_ACCREDITATION',
  'VS_ACCOUNT_NOT_AUTHORIZED',
  'BUDGET_EXCEEDED',
  'FEE_ALLOWANCE_EXHAUSTED',
  'GAS_LIMIT_EXCEEDED',
  'FEE_PAYER_INSUFFICIENT_FUNDS',
  'INSUFFICIENT_FUNDS',
  'NO_EXCHANGE_RATE',
  'PRESENTATION_DIGEST_REQUIRED',
  'REFERENCE_MISMATCH',
  'DIGEST_NOT_FOUND',
] as const
export type Reason = (typeof REASONS)[number]

// What each check found: true fails, null could not be evaluated
export class Findings {
  private readonly found = new Map<Reason, Tri>()

  set(code: Reason, failed: Tri): void {
    if (failed !== false) this.found.set(code, failed)
  }

  reasons(): Reason[] {
    return REASONS.filter((r) => this.found.get(r) === true)
  }

  unevaluated(): Reason[] {
    return REASONS.filter((r) => this.found.get(r) === null)
  }

  allowed(): boolean | null {
    if (this.reasons().length > 0) return false
    return this.unevaluated().length > 0 ? null : true
  }
}

// Decimals: values times 10^18

const SCALE = DEC18_SCALE
const DECIMAL = /^(\d+)(?:\.(\d{0,18})0*)?$/

// A stored or encoded decimal as an integer scaled by 10^18
export function scaledOf(text: unknown): bigint {
  const m = DECIMAL.exec(String(text))
  if (!m) throw new RangeError(`not a decimal: ${String(text)}`)
  return BigInt(m[1]) * SCALE + BigInt((m[2] ?? '').padEnd(18, '0'))
}

export const decimalText = (scaled: bigint): string =>
  encodeDec18(`${scaled / SCALE}.${(scaled % SCALE).toString().padStart(18, '0')}`)

// v x rate rounded down, v an integer and rate scaled
export const floorMul = (v: bigint, rate: bigint): bigint => (v * rate) / SCALE

// An integer amount of a stored numeric column
export const integerOf = (v: unknown): bigint => BigInt(String(v).split('.')[0])

// [NET-FEE-2]: gas_limit x the gas price in uvna, rounded up
export const networkFee = (gasLimit: bigint, priceScaled: bigint): bigint =>
  (gasLimit * priceScaled + SCALE - 1n) / SCALE

export interface Settlement {
  // sum of fee x (1 - discount), each share rounded down, scaled
  trustFees: bigint
  // null when a conversion finds no rate
  debit: CoinN[] | null
  // some deposit-bound amount is greater than 0: the exchange mints trust units
  mints: boolean
}

export interface SettleInput {
  // the fee attribute of each beneficiary
  fees: bigint[]
  // scaled
  discount: bigint
  pricing: { type: string; asset: string }
  // scaled `trust_deposit_rate`
  depositRate: bigint
  vua: { rate: bigint; barred: boolean } | null
  // pricing asset to uvna; null when no rate applies
  convert: (amount: bigint) => Promise<bigint | null>
}

export const nativePricing = (p: { type: string; asset: string }): boolean => p.type === 'COIN' && p.asset === NATIVE

// [MOD-AC-MSG-17-3] with the rounding of [MOD-AC-MSG-17-4]: each share is rounded where the node rounds it
export async function settle(input: SettleInput): Promise<Settlement> {
  const { fees, discount, pricing, depositRate, vua } = input
  const keep = SCALE - discount
  let trustFees = 0n
  for (const fee of fees) trustFees += floorMul(fee, keep) * SCALE
  const totals = new Map<string, bigint>()
  const add = (denom: string, amount: bigint): void => {
    if (amount > 0n) totals.set(denom, (totals.get(denom) ?? 0n) + amount)
  }
  let reward = 0n
  let mints = false
  for (const fee of fees) {
    if (fee === 0n) continue
    const amount = floorMul(fee, keep)
    let native = amount
    if (!nativePricing(pricing)) {
      const converted = await input.convert(amount)
      if (converted === null) return { trustFees, debit: null, mints }
      native = converted
    }
    const deposit = floorMul(native, depositRate)
    if (nativePricing(pricing)) add(NATIVE, native - deposit)
    else if (pricing.type === 'COIN') add(pricing.asset, amount - floorMul(amount, depositRate))
    add(NATIVE, deposit * 2n)
    if (deposit > 0n) mints = true
    if (vua) reward += floorMul(native, vua.rate)
  }
  if (vua && !vua.barred && reward > 0n) {
    add(NATIVE, reward)
    if (floorMul(reward, depositRate) > 0n) mints = true
  }
  const debit = encodeCoins([...totals].map(([denom, amount]) => ({ denom, amount: amount.toString() })))
  return { trustFees, debit: debit.map((c) => ({ denom: c.denom, amount: BigInt(c.amount) })), mints }
}

export const coinsOut = (coins: CoinN[]): { denom: string; amount: string }[] =>
  coins.map((c) => ({ denom: c.denom, amount: c.amount.toString() }))

// The coins of a list; null when the value is no list
export const coinsOf = (v: unknown): CoinN[] | null => (Array.isArray(v) ? readCoins(v) : null)

const amountOf = (coins: CoinN[], denom: string): bigint => amountIn(coins, denom) ?? 0n

// Whether `balance` covers `debit` in every denom, with `fee` taken from the `uvna` first; one answer for each
// possible fee (the fee payer may not be known). A denom absent from the balance is not covered.
export function covers(balance: CoinN[] | null, debit: CoinN[], fees: bigint[] = [0n]): Tri {
  if (balance === null) return null
  const answers = fees.map((fee) =>
    debit.every((c) => amountOf(balance, c.denom) - (c.denom === NATIVE ? fee : 0n) >= c.amount)
  )
  if (answers.every((a) => a)) return true
  return answers.every((a) => !a) ? false : null
}

export interface FundingCandidate {
  // the account holds the sponsorship terms and the active sponsor of the corporation (null: none)
  sponsor: { applies: Tri; balance: CoinN[] | null; fees: bigint[] } | null
  corporation: { balance: CoinN[] | null; fees: bigint[] }
}

// [FUND-CHECK-1]: the sponsor when it qualifies, else the corporation; `fails` when neither does. A sponsor that cannot
// be judged leaves the choice open: the corporation is named and `fails` holds only when it is sure.
export function resolveFunding(debit: CoinN[], c: FundingCandidate): { kind: 'SPONSOR' | 'CORPORATION'; fails: Tri } {
  const first: Tri =
    c.sponsor === null ? false : and3(c.sponsor.applies, covers(c.sponsor.balance, debit, c.sponsor.fees))
  const second = covers(c.corporation.balance, debit, c.corporation.fees)
  if (first === true) return { kind: 'SPONSOR', fails: false }
  if (first === false) return { kind: 'CORPORATION', fails: not3(second) }
  return { kind: 'CORPORATION', fails: second === true ? false : null }
}

const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
const ALLOWED = '/cosmos.feegrant.v1beta1.AllowedMsgAllowance'

// A BasicAllowance with no spend limit that has not expired
function unlimited(grant: unknown, t: bigint): boolean {
  let allowance = isObj(grant) ? grant.allowance : null
  for (let depth = 0; isObj(allowance) && allowance['@type'] === ALLOWED && depth < 8; depth++)
    allowance = allowance.allowance
  if (!isObj(allowance) || allowance['@type'] !== BASIC) return false
  if (Array.isArray(allowance.spend_limit) && allowance.spend_limit.length > 0) return false
  return !expired(timeOf(allowance.expiration), t)
}

// Whether the allowance of the node accepts `fee` at `t`: its available fee spend covers it, or it sets no limit and has
// not expired. null: the node gave no allowance.
export function acceptsFee(grant: unknown, fee: bigint, t: bigint): Tri {
  if (grant === null || grant === undefined) return null
  const available = availableFeeSpend(grant, t)
  if (available !== null) return amountOf(coinsOf(available) ?? [], NATIVE) >= fee
  return unlimited(grant, t)
}
