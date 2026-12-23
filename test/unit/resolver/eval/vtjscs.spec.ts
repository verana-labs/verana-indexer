import { describe, expect, test } from '@jest/globals'
import { type ListingWorld, qualifiesForListing } from '../../../../src/resolver/eval/vtjscs'

// L6086: a copy qualifies when it named a schema of the ecosystem, with an issuer that is or was an identifier of its
// entry (or a former entry) and a proof that verified; the block of the first such copy is stored per ecosystem
const world: ListingWorld = {
  ecosystemOf: (schema) => (schema === '1' || schema === '2' ? 'E1' : schema === '9' ? 'E2' : null),
  identifiersOf: (eco) => new Set(eco === 'E1' ? ['did:e', 'did:old'] : ['did:other']),
}
const v = (schemaId: string | null, signerDid: string | null, proofValid: boolean | null) => ({
  schemaId,
  signerDid,
  proofValid,
})

describe('qualifiesForListing', () => {
  test('a schema of the ecosystem, an identifier as issuer, a verified proof', () => {
    expect(qualifiesForListing(v('1', 'did:e', true), 'E1', world)).toBe(true)
    expect(qualifiesForListing(v('2', 'did:old', true), 'E1', world)).toBe(true)
  })

  test.each([
    ['no schema', v(null, 'did:e', true)],
    ['a schema of no ecosystem', v('7', 'did:e', true)],
    ['a schema of another ecosystem', v('9', 'did:e', true)],
    ['an issuer that never identified it', v('1', 'did:x', true)],
    ['no issuer', v('1', null, true)],
    ['a proof that failed', v('1', 'did:e', false)],
    ['a proof not verified', v('1', 'did:e', null)],
  ])('not for %s', (_n, version) => {
    expect(qualifiesForListing(version, 'E1', world)).toBe(false)
  })
})
