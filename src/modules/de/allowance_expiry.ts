import { parseTimeNs } from '../../core/decode/time'
import { fieldOf } from '../../core/encode'

const BASIC = '/cosmos.feegrant.v1beta1.BasicAllowance'
const PERIODIC = '/cosmos.feegrant.v1beta1.PeriodicAllowance'
const ALLOWED = '/cosmos.feegrant.v1beta1.AllowedMsgAllowance'

const SECOND = BigInt(1000000000)

// An RFC3339 text, or a `{seconds, nanos}` timestamp; the year 1 and nothing are no time
function timeOf(value: unknown): bigint | null {
  if (value === null || value === undefined || value === '') return null
  if (typeof value === 'string') return value.startsWith('0001-01-01') ? null : parseTimeNs(value)
  const seconds = fieldOf(value, 'seconds')
  if (seconds === undefined || seconds === null) return null
  return BigInt(String(seconds)) * SECOND + BigInt(String(fieldOf(value, 'nanos') ?? 0))
}

// When x/feegrant prunes an allowance: its `ExpiresAt`, null when it has none or the type is unknown
export function allowanceExpiryNs(allowance: unknown, depth = 0): bigint | null {
  if (allowance === null || typeof allowance !== 'object' || depth > 8) return null
  switch (fieldOf(allowance, '@type')) {
    case BASIC:
      return timeOf(fieldOf(allowance, 'expiration'))
    case PERIODIC:
      return timeOf(fieldOf(fieldOf(allowance, 'basic'), 'expiration'))
    case ALLOWED:
      return allowanceExpiryNs(fieldOf(allowance, 'allowance'), depth + 1)
    default:
      return null
  }
}

// The expiration the node builds into the allowance of a grant with these terms
export const termsExpiryNs = (period: unknown, expiration: unknown): bigint | null => {
  if (period !== null && period !== undefined && period !== '' && !/^0+(\.0+)?s?$/.test(String(period))) return null
  return timeOf(expiration)
}
