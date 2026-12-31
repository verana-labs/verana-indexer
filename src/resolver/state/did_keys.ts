import { parseDidDocument } from '../material/did_document'
import type { VerificationMethodRef } from '../material/vm_digest'

// The verification methods a DID Document lists under `assertionMethod`, in its order. Null when the bytes are not a
// DID Document of `did`.
export function didKeysOf(bytes: Uint8Array | string, did: string): VerificationMethodRef[] | null {
  return parseDidDocument(bytes, did)?.assertionMethods.map((m) => m.ref) ?? null
}
