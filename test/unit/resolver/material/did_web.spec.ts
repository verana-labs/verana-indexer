import { describe, expect, test } from '@jest/globals'
import { documentUrl, isDid } from '../../../../src/resolver/material/did_web'

describe('did:web to the URL of the DID Document', () => {
  test.each([
    ['did:web:example.com', 'https://example.com/.well-known/did.json'],
    ['did:web:Example.COM', 'https://Example.COM/.well-known/did.json'],
    ['did:web:example.com:user:alice', 'https://example.com/user/alice/did.json'],
    ['did:web:example.com%3A3000', 'https://example.com:3000/.well-known/did.json'],
    ['did:web:example.com%3a3000', 'https://example.com:3000/.well-known/did.json'],
    ['did:web:example.com%3A3000:a:b', 'https://example.com:3000/a/b/did.json'],
    ['did:web:sub.host-1.example', 'https://sub.host-1.example/.well-known/did.json'],
    ['did:web:93.184.216.34', 'https://93.184.216.34/.well-known/did.json'],
  ])('%s', (did, url) => {
    expect(documentUrl(did)).toEqual({ status: 'URL', url })
  })

  test.each([
    'did:example:iss-179742983513055',
    'did:key:z6MkmQfK9VJ49a4E7z2fh2Z4oU8oAh922eMwAWnzHQyyTzen',
    'did:webvh:QmdhkL:example.com',
    'did:web2:example.com',
    'did:indy:sovrin:abc',
  ])('another method has no document and no network: %s', (did) => {
    expect(documentUrl(did)).toEqual({ status: 'UNSUPPORTED' })
  })

  test.each([
    'did:web:example.com%2F..%2Fx',
    'did:web:example.com%3A99999',
    'did:web:example.com%3Ax',
    'did:web:%2F',
    'did:web:example.com:..:x',
    'did:web:example.com:%2e%2e:x',
    'did:web:example.com:a%2Fb',
    'did:web:example.com:a%5Cb',
    'did:web:example.com:%zz',
    'did:web:ex%00ample.com',
    'did:web:-example.com',
  ])('a did:web that maps to no URL fetches nothing: %s', (did) => {
    expect(documentUrl(did)).toEqual({ status: 'UNSUPPORTED' })
  })

  test.each([
    '',
    'example.com',
    'https://example.com/.well-known/did.json',
    'did:web:',
    'did:web',
    'did::x',
    'DID:web:example.com',
    'did:web:example.com#key-1',
    'did:web:example.com/path',
    'did:web:example.com?x=1',
    'did:web:example.com:',
    'did:web:user@evil.com',
    'did:web:exa mple.com',
    'did:web:exämple.com',
    'urn:uuid:7f3c9a2e-9c8e-4f6e-9c0b-1e3f2d8a91ab',
    'vpr:verana:vna-testnet:cs:1',
  ])('not a DID: %j', (text) => {
    expect(documentUrl(text)).toEqual({ status: 'NOT_A_DID' })
    expect(isDid(text)).toBe(false)
  })

  test('DID syntax', () => {
    expect(isDid('did:example:123')).toBe(true)
    expect(isDid('did:web:a.b:c')).toBe(true)
  })
})
