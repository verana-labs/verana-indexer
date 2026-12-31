import { createHash } from 'node:crypto'
import { clampNs, isoOf } from '../eval/util'
import { jcs, parseDateTimeStamp } from './canonical'

// A verification method as the indexer stores and compares it (IDX-VT-EVAL-12)
export interface VerificationMethodRef {
  id: string
  digestSri: string
  // UTC text; null when absent, and when not a `dateTimeStamp` (the key then verifies nothing)
  expires: string | null
  revoked: string | null
}

// A date of a key as UTC text, read as `validFrom` is; null when absent, undefined when it is not a date
export function keyDate(method: object, name: 'expires' | 'revoked'): string | null | undefined {
  if (!Object.hasOwn(method, name)) return null
  const at = parseDateTimeStamp((method as Record<string, unknown>)[name])
  // rounded up past the ninth digit, so that "at or after" holds at whole nanoseconds
  return at ? isoOf(clampNs(at.rest ? at.ns + 1n : at.ns)) : undefined
}

// The one place a verification method is hashed: SHA-384 of the object as published, `id` in absolute form, in JCS
// form. Null when the object has no JCS form (a lone surrogate, a non-finite number).
export function verificationMethodRef(method: Record<string, unknown>, id: string): VerificationMethodRef | null {
  try {
    const text = jcs({ ...method, id })
    return {
      id,
      digestSri: `sha384-${createHash('sha384').update(text, 'utf8').digest('base64')}`,
      expires: keyDate(method, 'expires') ?? null,
      revoked: keyDate(method, 'revoked') ?? null,
    }
  } catch {
    return null
  }
}
