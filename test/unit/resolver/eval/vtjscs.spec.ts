import { describe, expect, test } from '@jest/globals'
import { type ListingWorld, listed, qualifiesForListing } from '../../../../src/resolver/eval/vtjscs'

// L6084: listed from the first copy that named a schema of the ecosystem with an issuer that is or was an identifier of
// its entry (or a former entry) and a proof that verified; then while a copy is in force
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

describe('listed', () => {
  test('from the first qualifying copy, and after it whatever the proof of the copy in force', () => {
    expect(listed([v('1', 'did:e', false), v('1', 'did:e', true)], 'E1', world)).toBe(true)
    expect(listed([v('1', 'did:e', true), v('1', 'did:e', false)], 'E1', world)).toBe(true)
    expect(listed([v('1', 'did:e', true), v('1', 'did:x', false)], 'E1', world)).toBe(true)
  })

  test('not while no copy qualified', () => {
    expect(listed([v('1', 'did:e', false), v('1', 'did:x', true)], 'E1', world)).toBe(false)
    expect(listed([], 'E1', world)).toBe(false)
  })

  test('not when the copy in force names no schema of the ecosystem', () => {
    expect(listed([v('1', 'did:e', true), v('9', 'did:e', true)], 'E1', world)).toBe(false)
    expect(listed([v('1', 'did:e', true), v(null, null, null)], 'E1', world)).toBe(false)
  })
})
