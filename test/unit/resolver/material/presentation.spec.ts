// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of fixtures
import fs from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { digestJcs, jcs, sha256Hex } from '../../../../src/resolver/material/canonical'
import { credentialLinkedVps, lookupIn, parseDidDocument } from '../../../../src/resolver/material/did_document'
import { readPresentation } from '../../../../src/resolver/material/presentation'

const credo = JSON.parse(fs.readFileSync(path.join(__dirname, '../../../fixtures/resolver/credo.json'), 'utf8'))
const bytes = (o: unknown) => new TextEncoder().encode(JSON.stringify(o))

describe('Linked VPs signed by the Credo build of the VS Agent', () => {
  test.each(['ed25519', 'p256', 'p384'])('%s', (name) => {
    const f = credo[name]
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    expect(doc).not.toBeNull()
    if (!doc) return
    const read = readPresentation(bytes(f.vp), doc)
    expect(read?.signatureValid).toBe(true)
    expect(read?.signature.code).toBe('OK')
    expect(read?.credentialIds).toEqual([f.vc.id])
    const [c] = read?.credentials ?? []
    expect(c).toMatchObject({
      format: 'W3C_VTC',
      id: f.vc.id,
      issuerDid: f.did,
      subjectId: f.did,
      vtjscUrl: 'https://example.org/vt/schemas-x-jsc.json',
      validFrom: '2026-12-01T00:00:00Z',
      validUntil: null,
      claims: f.vc.credentialSubject,
      identity: sha256Hex(jcs(f.vc)),
      digestSha384: digestJcs(f.vc, 'sha384'),
      digestSha512: digestJcs(f.vc, 'sha512'),
    })
    // the presentation altered after signing
    const tampered = structuredClone(f.vp)
    tampered.holder = 'did:web:other.example'
    expect(readPresentation(bytes(tampered), doc)?.signatureValid).toBe(false)
    expect(readPresentation(bytes(tampered), doc)?.credentials).toEqual([])
  })

  test('a verdict already known is not computed again', () => {
    const f = credo.ed25519
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    if (!doc) throw new Error('document')
    expect(readPresentation(bytes(f.vp), doc, { code: 'SIGNATURE_INVALID' })?.credentials).toEqual([])
    expect(readPresentation(bytes(f.vp), doc, { code: 'OK' })?.credentials).toHaveLength(1)
  })

  test('not a JSON object', () => {
    const f = credo.ed25519
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    if (!doc) throw new Error('document')
    expect(readPresentation(new TextEncoder().encode('[1]'), doc)).toBeNull()
    expect(readPresentation(new TextEncoder().encode('nope'), doc)).toBeNull()
    expect(readPresentation(new Uint8Array([0xff]), doc)).toBeNull()
  })
})

describe('DID Document', () => {
  const did = 'did:web:x.example'
  const doc = (extra: Record<string, unknown>) => bytes({ id: did, ...extra })

  test('is for the DID that was asked for', () => {
    expect(parseDidDocument(doc({}), did)?.id).toBe(did)
    expect(parseDidDocument(doc({}), 'did:web:y.example')).toBeNull()
    expect(parseDidDocument(bytes({ ...{}, nothing: 1 }), did)).toBeNull()
    expect(parseDidDocument(bytes([did]), did)).toBeNull()
    expect(parseDidDocument('nope', did)).toBeNull()
    expect(parseDidDocument(new Uint8Array([0xc3, 0x28]), did)).toBeNull()
  })

  test('relative references, embedded methods, controllers', () => {
    const parsed = parseDidDocument(
      doc({
        controller: ['did:web:boss.example', 5],
        verificationMethod: [
          { id: '#a', type: 'Multikey', publicKeyMultibase: 'zA' },
          { id: `${did}#b`, type: 'Multikey', controller: 'did:web:boss.example', publicKeyMultibase: 'zB' },
          { type: 'Multikey' },
          'x',
        ],
        authentication: ['#a', { id: '#c', type: 'Multikey', publicKeyMultibase: 'zC' }],
        assertionMethod: [`${did}#b`, 7],
      }),
      did
    )
    if (!parsed) throw new Error('document')
    expect(parsed.controllers).toEqual(['did:web:boss.example'])
    expect([...parsed.relationships.authentication]).toEqual([`${did}#a`, `${did}#c`])
    expect(parsed.assertionMethods.map((m) => m.ref.id)).toEqual([`${did}#b`])
    expect(parsed.methods.get(`${did}#a`)?.controller).toBe(did)
    const any = lookupIn(parsed)
    expect(any('#a', 'authentication')?.publicKeyMultibase).toBe('zA')
    expect(any(`${did}#c`, 'authentication')?.publicKeyMultibase).toBe('zC')
    expect(any(`${did}#a`, 'assertionMethod')).toBeUndefined()
    expect(any(`${did}#b`, 'authentication')).toBeUndefined()
    expect(any(`${did}#b`, 'capabilityInvocation')).toBeUndefined()
    // a key whose controller is another DID is not the document's own, unless that DID is its controller
    const own = lookupIn(parsed, { controllerOnly: true })
    expect(own(`${did}#b`, 'assertionMethod')?.publicKeyMultibase).toBe('zB')
    const strangers = parseDidDocument(
      doc({
        verificationMethod: [
          { id: `${did}#k`, type: 'Multikey', controller: 'did:web:stranger.example', publicKeyMultibase: 'zK' },
        ],
        assertionMethod: [`${did}#k`],
      }),
      did
    )
    if (!strangers) throw new Error('document')
    expect(lookupIn(strangers)(`${did}#k`, 'assertionMethod')).toBeDefined()
    expect(lookupIn(strangers, { controllerOnly: true })(`${did}#k`, 'assertionMethod')).toBeUndefined()
  })

  test('services: Linked VPs apart, the rest verbatim; credential presentations by fragment', () => {
    const parsed = parseDidDocument(
      doc({
        service: [
          { id: `${did}#chat`, type: 'DIDCommMessaging', serviceEndpoint: { uri: 'https://x.example/chat' } },
          {
            id: '#vpr-schemas-service-vtc-vp',
            type: 'LinkedVerifiablePresentation',
            serviceEndpoint: ['https://x.example/a.json', 5, 'https://x.example/b.json'],
          },
          {
            id: `${did}#vpr-schemas-org-vtc-vp`,
            type: ['LinkedVerifiablePresentation', 'Other'],
            serviceEndpoint: 'https://x.example/c.json',
          },
          {
            id: `${did}#vpr-schemas-x-vtjsc-vp`,
            type: 'LinkedVerifiablePresentation',
            serviceEndpoint: ['https://x.example/d.json'],
          },
          { id: `${did}#vpr-schemas--vtc-vp`, type: 'LinkedVerifiablePresentation', serviceEndpoint: [] },
          { id: 'no-fragment', type: 'LinkedVerifiablePresentation', serviceEndpoint: ['https://x.example/e.json'] },
          { id: `${did}#vtc-vp`, type: 'LinkedVerifiablePresentation', serviceEndpoint: ['https://x.example/f.json'] },
          { id: `${did}#other`, type: ['A', 'B'], serviceEndpoint: ['u'] },
          { type: 'NoId' },
          'text',
        ],
      }),
      did
    )
    if (!parsed) throw new Error('document')
    // a Linked VP entry whose fragment is not a credential presentation's is not read, and `services` returns it
    expect(parsed.services).toEqual([
      { id: `${did}#chat`, type: 'DIDCommMessaging', serviceEndpoint: { uri: 'https://x.example/chat' } },
      {
        id: `${did}#vpr-schemas-x-vtjsc-vp`,
        type: 'LinkedVerifiablePresentation',
        serviceEndpoint: ['https://x.example/d.json'],
      },
      { id: 'no-fragment', type: 'LinkedVerifiablePresentation', serviceEndpoint: ['https://x.example/e.json'] },
      { id: `${did}#vtc-vp`, type: 'LinkedVerifiablePresentation', serviceEndpoint: ['https://x.example/f.json'] },
      { id: `${did}#other`, type: ['A', 'B'], serviceEndpoint: ['u'] },
    ])
    expect(credentialLinkedVps(parsed).map((s) => [s.fragment, s.endpoints])).toEqual([
      ['#vpr-schemas-service-vtc-vp', ['https://x.example/a.json', 'https://x.example/b.json']],
      ['#vpr-schemas-org-vtc-vp', ['https://x.example/c.json']],
      ['#vpr-schemas--vtc-vp', []],
    ])
  })
})
