import { describe, expect, test } from '@jest/globals'
import { keyTextOf } from '../../../../src/resolver/material/key_text'

describe('the text of a verification method key', () => {
  test('publicKeyMultibase as it is', () => {
    expect(keyTextOf({ id: 'did:web:a#k', publicKeyMultibase: 'z6MkAbc' })).toBe('z6MkAbc')
  })

  test('a JWK as jwk:<kty>:<crv>:<x>:<y>, y empty for an OKP key', () => {
    expect(keyTextOf({ id: 'did:web:a#k', publicKeyJwk: { kty: 'EC', crv: 'P-256', x: 'XX', y: 'YY' } })).toBe(
      'jwk:EC:P-256:XX:YY'
    )
    expect(keyTextOf({ id: 'did:web:a#k', publicKeyJwk: { kty: 'OKP', crv: 'Ed25519', x: 'XX' } })).toBe(
      'jwk:OKP:Ed25519:XX:'
    )
  })

  test('publicKeyBase58 as base58:<key>; nothing for a method with no key', () => {
    expect(keyTextOf({ id: 'did:web:a#k', publicKeyBase58: 'Qm1' })).toBe('base58:Qm1')
    expect(keyTextOf({ id: 'did:web:a#k' })).toBeNull()
  })

  test('the multibase form wins when several are present', () => {
    expect(keyTextOf({ id: 'x', publicKeyMultibase: 'zA', publicKeyJwk: { kty: 'EC' }, publicKeyBase58: 'B' })).toBe(
      'zA'
    )
  })
})
