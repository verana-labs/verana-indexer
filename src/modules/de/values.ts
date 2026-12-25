import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { buildMsgTypeMap } from '../../core/activity/msg_type'
import { encodeCoins, fieldOf } from '../../core/encode'
import type { Coin, Fields, HandlerCtx, MsgHookCtx } from '../../core/types'
import { MsgType } from '../../gen/verana/de/v1/msg_type'
import { durationSeconds } from '../_values'

export const ACCOUNT_PREFIX = 'verana'

export const compositeOf = (...parts: (string | number | bigint)[]): string => parts.join('/')

// Canonical lower-case spelling of a bech32 account of the chain; equal bytes give equal text. Throws on anything else.
export function canonicalAccount(address: string): string {
  const { prefix, data } = fromBech32(address)
  if (prefix !== ACCOUNT_PREFIX) throw new RangeError(`not an account of the chain: ${address}`)
  return toBech32(prefix, data)
}

export function tryCanonicalAccount(address: string | null | undefined): string | null {
  if (address === null || address === undefined || address === '') return null
  try {
    return canonicalAccount(address)
  } catch {
    return null
  }
}

// Two spellings of an address are the same account when their decoded bytes are equal
export function sameAccount(a: string | null | undefined, b: string | null | undefined): boolean {
  const x = tryCanonicalAccount(a)
  return x !== null && x === tryCanonicalAccount(b)
}

export const MSG_TYPE_NAMES: readonly string[] = Object.keys(MsgType).filter(
  (n) => n.startsWith('MSG_TYPE_') && n !== 'MSG_TYPE_UNSPECIFIED'
)

// Type URLs of every message that carries a MsgType name, from the verana codecs
export function msgTypeUrls(name: string): string[] {
  const urls: string[] = []
  for (const [url, n] of buildMsgTypeMap()) if (n === name) urls.push(url)
  return urls.sort()
}

// Coins of a decoded message or genesis list, sorted, zero amounts dropped
export const coinsOf = (value: unknown): Coin[] =>
  Array.isArray(value)
    ? encodeCoins(value.map((c) => ({ denom: String(fieldOf(c, 'denom')), amount: String(fieldOf(c, 'amount')) })))
    : []

// Whole seconds of a period, null when unset or zero
export function periodOf(value: unknown): bigint | null {
  const seconds = durationSeconds(value, { truncate: true })
  return seconds === BigInt(0) ? null : seconds
}

// The fields that end a row
export const ended = (ctx: Pick<HandlerCtx | MsgHookCtx, 'block' | 'batch'>, reason: string): Fields => ({
  deleted: true,
  deleted_at: ctx.block.timeNs,
  deleted_height: ctx.block.height,
  end_reason: reason,
  deleted_tx_hash: ctx.batch.txHash,
})
