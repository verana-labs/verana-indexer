import { createHash } from 'node:crypto'
import { jcs } from './canonical'

// A verification method as the indexer stores and compares it (IDX-VT-EVAL-12)
export interface VerificationMethodRef {
  id: string
  digestSri: string
}

// The one place a verification method is hashed: SHA-384 of the object as published, `id` in absolute form, in JCS
// form. Null when the object has no JCS form (a lone surrogate, a non-finite number).
export function verificationMethodRef(method: Record<string, unknown>, id: string): VerificationMethodRef | null {
  try {
    const text = jcs({ ...method, id })
    return { id, digestSri: `sha384-${createHash('sha384').update(text, 'utf8').digest('base64')}` }
  } catch {
    return null
  }
}
