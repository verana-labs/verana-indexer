import { encodeCoins, fieldOf } from '../../core/encode'
import type { Coin, DecodedMsg, Fields } from '../../core/types'

// The budget configuration of a service: `msg_types`, `spend_limit`, `fee_spend_limit` and `period` (seconds, null when none)
export interface VsConfig {
  msg_types: string[]
  spend_limit: Coin[]
  fee_spend_limit: Coin[]
  period: bigint | null
}

export const EMPTY_CONFIG: VsConfig = { msg_types: [], spend_limit: [], fee_spend_limit: [], period: null }

const DURATION = /^(\d+)(?:\.0+)?s$/

// `3600s` to seconds; zero is no period (the node stores 0 for none)
export function periodSeconds(value: unknown): bigint | null {
  if (value === null || value === undefined || value === '') return null
  const m = typeof value === 'string' ? DURATION.exec(value) : null
  if (!m) throw new RangeError(`not a whole-second duration: ${String(value)}`)
  const seconds = BigInt(m[1])
  return seconds === BigInt(0) ? null : seconds
}

const asCoins = (value: unknown): Coin[] =>
  Array.isArray(value) ? encodeCoins(value.map((c) => ({ denom: String(c.denom), amount: String(c.amount) }))) : []

const asNames = (value: unknown): string[] => (Array.isArray(value) ? value.map(String) : [])

// The configuration a message carries (`vs_account_*` of a register, update or create_corporation message): used
// when its `vs_account_msg_types` is not empty, else the entry has none
export function configOfMessage(msg: DecodedMsg | null): VsConfig {
  if (msg === null) return EMPTY_CONFIG
  const types = asNames(fieldOf(msg.value, 'vs_account_msg_types'))
  if (types.length === 0) return EMPTY_CONFIG
  return {
    msg_types: types,
    spend_limit: asCoins(fieldOf(msg.value, 'vs_account_spend_limit')),
    fee_spend_limit: asCoins(fieldOf(msg.value, 'vs_account_fee_spend_limit')),
    period: periodSeconds(fieldOf(msg.value, 'vs_account_period')),
  }
}

// Genesis `verifiable_services[]` entry: the stored fields as exported; `spend_limit` is the entry's row of
// `vs_account_budgets[]`, none is `[]`
export function configOfExport(entry: Record<string, unknown>, budget?: unknown): VsConfig {
  return {
    msg_types: asNames(entry.msg_types),
    spend_limit: asCoins(budget),
    fee_spend_limit: asCoins(entry.fee_spend_limit),
    period: periodSeconds(entry.period),
  }
}

export const configFields = (config: VsConfig): Fields => ({
  msg_types: config.msg_types,
  spend_limit: config.spend_limit,
  fee_spend_limit: config.fee_spend_limit,
  period: config.period,
})
