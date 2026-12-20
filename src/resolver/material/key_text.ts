import type { VerificationMethod } from './proof'

// The key of a verification method as text, one format for stored proofs and for the DID Document keys they are compared with
export function keyTextOf(vm: VerificationMethod): string | null {
  if (typeof vm.publicKeyMultibase === 'string') return vm.publicKeyMultibase
  const jwk = vm.publicKeyJwk
  if (jwk && typeof jwk === 'object') {
    const part = (v: unknown): string => (typeof v === 'string' ? v : '')
    return `jwk:${part(jwk.kty)}:${part(jwk.crv)}:${part(jwk.x)}:${part(jwk.y)}`
  }
  if (typeof vm.publicKeyBase58 === 'string') return `base58:${vm.publicKeyBase58}`
  return null
}
