import { describe, expect, test } from '@jest/globals'
import { verificationMethodRef } from '../../../../src/resolver/material/vm_digest'
import { sriOracle } from '../../../helper/resolver/signer'

const ID = 'did:web:a.test#k1'
const METHOD = { type: 'Multikey', controller: 'did:web:a.test', publicKeyMultibase: 'z6MkOne' }

describe('verificationMethodRef (IDX-VT-EVAL-12, L5963)', () => {
  test('SHA-384 of the object with its id in absolute form, in JCS, as sha384-<base64>', () => {
    expect(verificationMethodRef({ ...METHOD, id: '#k1' }, ID)).toEqual({
      id: ID,
      digestSri: sriOracle({ ...METHOD, id: ID }),
    })
    expect(verificationMethodRef(METHOD, ID)?.digestSri).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
  })

  test('the order of members does not matter', () => {
    const reversed = Object.fromEntries(Object.entries(METHOD).reverse())
    expect(verificationMethodRef(reversed, ID)).toEqual(verificationMethodRef(METHOD, ID))
  })

  test('any other member, or a member added anywhere, changes it', () => {
    const base = verificationMethodRef(METHOD, ID)
    expect(verificationMethodRef({ ...METHOD, extra: 1 }, ID)).not.toEqual(base)
    expect(verificationMethodRef({ ...METHOD, controller: 'did:web:b.test' }, ID)).not.toEqual(base)
    const jwk = { kty: 'OKP', crv: 'Ed25519', x: 'abc' }
    expect(verificationMethodRef({ ...METHOD, publicKeyJwk: { ...jwk, kid: 'k' } }, ID)).not.toEqual(
      verificationMethodRef({ ...METHOD, publicKeyJwk: jwk }, ID)
    )
  })

  test('an object with no JCS form has no digest', () => {
    expect(verificationMethodRef({ ...METHOD, n: Number.POSITIVE_INFINITY }, ID)).toBeNull()
    expect(verificationMethodRef({ ...METHOD, s: '\ud800' }, ID)).toBeNull()
  })
})
