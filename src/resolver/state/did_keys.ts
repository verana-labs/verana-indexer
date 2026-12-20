import type { DidKey } from '../eval/types'
import { asArray, isObject } from '../material/canonical'
import { keyTextOf } from '../material/key_text'
import type { VerificationMethod } from '../material/proof'

const absolute = (did: string, ref: string): string => (ref.startsWith('#') ? `${did}${ref}` : ref)

// The verification methods a DID Document lists: its own entries and those embedded in a relationship. Null when the
// bytes are not a DID Document of `did`.
export function didKeysOf(bytes: Uint8Array | string, did: string): DidKey[] | null {
  let json: unknown
  try {
    json = JSON.parse(typeof bytes === 'string' ? bytes : new TextDecoder('utf-8', { fatal: true }).decode(bytes))
  } catch {
    return null
  }
  if (!isObject(json) || json.id !== did) return null
  const out = new Map<string, DidKey>()
  const add = (entry: unknown): void => {
    if (!isObject(entry) || typeof entry.id !== 'string') return
    const id = absolute(did, entry.id)
    if (!out.has(id)) out.set(id, { id, key: keyTextOf(entry as unknown as VerificationMethod) })
  }
  for (const entry of asArray(json.verificationMethod)) add(entry)
  for (const name of [
    'authentication',
    'assertionMethod',
    'keyAgreement',
    'capabilityInvocation',
    'capabilityDelegation',
  ])
    for (const entry of asArray(json[name])) if (typeof entry !== 'string') add(entry)
  return [...out.values()]
}
