import { parseTimeNs } from '../../core/decode/time'
import type { Fields } from '../../core/types'
import { durationSeconds, wholeSecondsNs } from '../_values'
import { PRICING_ASSET_TYPES } from '../cs/enums'

// The node keeps whole seconds of a duration
export const secondsOf = (raw: unknown): bigint => durationSeconds(raw, { truncate: true })

// A time of a message or the genesis, cut to whole seconds
export const timeOfSeconds = (raw: unknown): bigint => wholeSecondsNs(parseTimeNs(String(raw)))

// Enum name, or the number of the node's pricing asset type
export function assetTypeOf(raw: unknown): string {
  if (typeof raw === 'number') {
    const name = PRICING_ASSET_TYPES[raw]
    if (name === undefined) throw new RangeError(`unknown asset type ${raw}`)
    return name
  }
  return String(raw)
}

export const expiredAt = (expires: bigint, timeNs: bigint): boolean => expires <= timeNs

export const usableAt = (state: boolean, expires: bigint, timeNs: bigint): boolean =>
  state && !expiredAt(expires, timeNs)

export interface RateFlags {
  changes: Fields
  previous: Fields
}

// `expired` and `usable` of an item: the values after it against those before it, both at the block time of the item
export function flagsOf(
  before: { state: boolean; expires: bigint },
  after: { state: boolean; expires: bigint },
  timeNs: bigint
): RateFlags {
  const changes: Fields = {}
  const previous: Fields = {}
  const eb = expiredAt(before.expires, timeNs)
  const ea = expiredAt(after.expires, timeNs)
  if (eb !== ea) {
    changes.expired = ea
    previous.expired = eb
  }
  const ub = usableAt(before.state, before.expires, timeNs)
  const ua = usableAt(after.state, after.expires, timeNs)
  if (ub !== ua) {
    changes.usable = ua
    previous.usable = ub
  }
  return { changes, previous }
}

export const authKey = (xrId: string, feeder: string): string => `${xrId}/${feeder}`
