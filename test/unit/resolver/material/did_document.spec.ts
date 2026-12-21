import { describe, expect, test } from '@jest/globals'
import { parseDidDocument } from '../../../../src/resolver/material/did_document'
import { sriOracle } from '../../../helper/resolver/signer'

// The verification methods a DID Document lists under assertionMethod (IDX-VT-EVAL-12, L5963)
const DID = 'did:web:a.test'
const mk = (id: string, key = 'z6MkOne') => ({ id, type: 'Multikey', controller: DID, publicKeyMultibase: key })
const listed = (doc: unknown) =>
  parseDidDocument(JSON.stringify(doc), DID)?.assertionMethods.map((m) => [m.ref.id, m.ref.digestSri]) ?? null

describe('assertionMethod', () => {
  test('an embedded method is listed with its id in absolute form and the digest of that object', () => {
    const doc = { id: DID, assertionMethod: [mk('#k1')] }
    expect(listed(doc)).toEqual([[`${DID}#k1`, sriOracle(mk(`${DID}#k1`))]])
  })

  test('a reference, absolute or relative, to a method of verificationMethod or of another relationship', () => {
    const doc = {
      id: DID,
      verificationMethod: [mk(`${DID}#k1`, 'a')],
      authentication: [mk(`${DID}#k2`, 'b')],
      capabilityInvocation: [mk('#k3', 'c')],
      assertionMethod: [`${DID}#k1`, '#k2', '#k3'],
    }
    expect(listed(doc)).toEqual([
      [`${DID}#k1`, sriOracle(mk(`${DID}#k1`, 'a'))],
      [`${DID}#k2`, sriOracle(mk(`${DID}#k2`, 'b'))],
      [`${DID}#k3`, sriOracle(mk(`${DID}#k3`, 'c'))],
    ])
  })

  test('a reference to another DID Document, or to no method of the document, lists nothing', () => {
    const doc = {
      id: DID,
      verificationMethod: [mk(`${DID}#k1`)],
      assertionMethod: ['did:web:other.test#k1', `${DID}#missing`, '#missing'],
    }
    expect(listed(doc)).toEqual([])
  })

  test('a method that assertionMethod does not name is not listed', () => {
    expect(listed({ id: DID, verificationMethod: [mk(`${DID}#k1`)], authentication: [`${DID}#k1`] })).toEqual([])
  })

  test('a method whose id has no fragment is listed too', () => {
    const doc = { id: DID, verificationMethod: [mk(DID)], assertionMethod: [DID, mk('did:web:a.test:sub')] }
    expect(listed(doc)).toEqual([
      [DID, sriOracle(mk(DID))],
      ['did:web:a.test:sub', sriOracle(mk('did:web:a.test:sub'))],
    ])
  })

  test('a method listed twice is listed once, in the order of its first place', () => {
    const doc = {
      id: DID,
      verificationMethod: [mk(`${DID}#k1`), mk(`${DID}#k2`, 'b')],
      assertionMethod: [`${DID}#k2`, `${DID}#k1`, '#k2', mk(`${DID}#k1`)],
    }
    expect(listed(doc)?.map(([id]) => id)).toEqual([`${DID}#k2`, `${DID}#k1`])
  })

  test('two objects with one id and different digests are both listed', () => {
    const doc = { id: DID, assertionMethod: [mk(`${DID}#k1`, 'a'), mk(`${DID}#k1`, 'b')] }
    expect(listed(doc)?.length).toBe(2)
  })

  test('a method the digest cannot be computed for is not listed', () => {
    const text = JSON.stringify({ id: DID, assertionMethod: [mk(`${DID}#k1`), mk(`${DID}#k2`)] })
    const bad = text.replace('"id":"did:web:a.test#k2"', '"id":"did:web:a.test#k2","x":"\\ud800"')
    const parsed = parseDidDocument(bad, DID)
    expect(parsed?.assertionMethods.map((m) => m.ref.id)).toEqual([`${DID}#k1`])
  })

  test('no assertionMethod lists nothing; bytes of another DID are no document', () => {
    expect(listed({ id: DID, verificationMethod: [mk(`${DID}#k1`)] })).toEqual([])
    expect(listed({ id: 'did:web:other.test', assertionMethod: [mk('#k1')] })).toBeNull()
  })
})
