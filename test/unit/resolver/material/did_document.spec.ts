import { describe, expect, test } from '@jest/globals'
import { parseDidDocument } from '../../../../src/resolver/material/did_document'
import { sriOracle } from '../../../helper/resolver/signer'
import { validator } from '../../../spec/m8/_schemas'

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

  test('a document with a lone surrogate in a method is no document', () => {
    const text = JSON.stringify({ id: DID, assertionMethod: [mk(`${DID}#k1`), mk(`${DID}#k2`)] })
    const bad = text.replace('"id":"did:web:a.test#k2"', '"id":"did:web:a.test#k2","x":"\\ud800"')
    expect(parseDidDocument(bad, DID)).toBeNull()
  })

  test('no assertionMethod lists nothing; bytes of another DID are no document', () => {
    expect(listed({ id: DID, verificationMethod: [mk(`${DID}#k1`)] })).toEqual([])
    expect(listed({ id: 'did:web:other.test', assertionMethod: [mk('#k1')] })).toBeNull()
  })
})

describe('services', () => {
  const entries = (service: unknown[]) => parseDidDocument(JSON.stringify({ id: DID, service }), DID)?.services ?? []

  test('the members of an entry other than id, type and serviceEndpoint are kept as published', () => {
    const published = {
      id: `${DID}#v1`,
      type: 'did-communication',
      priority: 0,
      recipientKeys: ['#key-1'],
      accept: ['didcomm/aip2;env=rfc19'],
      description: null,
      serviceEndpoint: 'https://a.test/didcomm',
    }
    expect(entries([published])).toEqual([published])
  })

  test('id and type are read as before: a list keeps its text items, a missing type is empty', () => {
    expect(entries([{ id: `${DID}#a`, type: ['MCP', 7], serviceEndpoint: 'u', note: 1 }])).toEqual([
      { id: `${DID}#a`, type: ['MCP'], serviceEndpoint: 'u', note: 1 },
    ])
    expect(
      entries([
        { id: `${DID}#b`, type: 5, serviceEndpoint: 'u' },
        { id: `${DID}#c`, serviceEndpoint: 'u' },
      ])
    ).toEqual([
      { id: `${DID}#b`, type: '', serviceEndpoint: 'u' },
      { id: `${DID}#c`, type: '', serviceEndpoint: 'u' },
    ])
  })

  test('whatever members a controller publishes, the entry still has the shape of the response', () => {
    const valid = validator('response', 'ServiceEndpoint')
    const odd = [
      { id: `${DID}#1`, type: 'X', serviceEndpoint: 'u', '': 1, 'a b': [1, { c: null }], é: 'é' },
      JSON.parse(`{"id":"${DID}#2","type":["X"],"serviceEndpoint":{"uri":"u"},"__proto__":{"type":5},"constructor":7}`),
      {
        id: `${DID}#3`,
        type: 'X',
        serviceEndpoint: ['u'],
        properties: 1,
        required: 'no',
        $ref: '#',
        additionalProperties: false,
      },
      { id: `${DID}#4`, type: ['X', 3, null], serviceEndpoint: 'u', priority: 'high', routingKeys: [[], {}] },
    ]
    const kept = entries(odd)
    expect(kept).toHaveLength(odd.length)
    for (const service of kept) expect(valid(JSON.parse(JSON.stringify(service)))).toBe(true)
    expect(Object.keys(kept[0]).sort()).toEqual(['', 'a b', 'id', 'serviceEndpoint', 'type', 'é'])
    expect(Object.getPrototypeOf(kept[1])).toBe(Object.prototype)
  })
})

describe('the dates of a verification method (L6089)', () => {
  test('the methods under `assertionMethod` carry `expires` and `revoked`', () => {
    const dated = { ...mk(`${DID}#k`), expires: '2030-01-01T00:00:00Z' }
    const doc = parseDidDocument(JSON.stringify({ id: DID, assertionMethod: [dated] }), DID)
    expect(doc?.assertionMethods.map((m) => m.ref)).toEqual([
      expect.objectContaining({ id: `${DID}#k`, expires: '2030-01-01T00:00:00Z', revoked: null }),
    ])
  })
})
