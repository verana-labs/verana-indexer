import { canonicalJson, fieldOf } from '../../core/encode'
import { itemFields } from '../../core/store/entity_table'
import type { Coin, DecodedMsg, EntityDef, Fields, Json as JsonValue } from '../../core/types'
import { type Json, timeOf } from '../_values'
import { coinsOf, periodOf } from './values'

// What a sponsorship holds of its terms, as stored: names of the message types, coins, nanoseconds, seconds
export interface SponsorTerms {
  msg_types: string[]
  spend_limit: Coin[]
  expiration: bigint | null
  period: bigint | null
  covers_fees: boolean
  fee_spend_limit: Coin[]
}

const namesOf = (v: unknown): string[] => (Array.isArray(v) ? v.map(String) : [])

// `fee_spend_limit` is kept only when the sponsorship covers fees
function termsOf(read: (name: string) => unknown): SponsorTerms {
  const covers = read('covers_fees') === true
  return {
    msg_types: namesOf(read('msg_types')),
    spend_limit: coinsOf(read('spend_limit')),
    expiration: timeOf(read('expiration')),
    period: periodOf(read('period')),
    covers_fees: covers,
    fee_spend_limit: covers ? coinsOf(read('fee_spend_limit')) : [],
  }
}

export const termsOfMessage = (msg: DecodedMsg): SponsorTerms => termsOf((name) => fieldOf(msg.value, name))

export const termsOfExport = (entry: Json): SponsorTerms => termsOf((name) => entry[name])

export const termFields = (t: SponsorTerms): Fields => ({ ...t })

// The stored fields whose encoded values differ: the changes of a raise, with the same names as the entity
export function changedFields(def: EntityDef, before: Fields, after: Fields): Fields {
  const known = itemFields(def)
  const out: Fields = {}
  for (const [name, value] of Object.entries(after)) {
    const field = known.get(name)
    if (!field) throw new Error(`${def.type}: unknown field "${name}"`)
    const encode = (v: unknown): JsonValue => (v === null || v === undefined ? null : field.encode(v))
    if (canonicalJson(encode(before[name])) !== canonicalJson(encode(value))) out[name] = value
  }
  return out
}

// Terms of the SPONSORSHIP fee grant a sponsorship builds
export function feeGrantTerms(t: SponsorTerms): {
  spend_limit: Coin[]
  expiration: bigint | null
  period: bigint | null
} {
  const periodic = t.fee_spend_limit.length > 0 && t.period !== null
  return {
    spend_limit: t.fee_spend_limit,
    period: periodic ? t.period : null,
    expiration: periodic || t.period === null ? t.expiration : null,
  }
}
