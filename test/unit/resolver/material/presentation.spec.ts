// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of fixtures
import { createHash } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { digestJcs, jcs, sha256Hex } from '../../../../src/resolver/material/canonical'
import { credentialLinkedVps, lookupIn, parseDidDocument } from '../../../../src/resolver/material/did_document'
import { readPresentation } from '../../../../src/resolver/material/presentation'
import { createKey, didDocument, jcsOracle, vp } from '../../../helper/resolver/signer'

const credo = JSON.parse(fs.readFileSync(path.join(__dirname, '../../../fixtures/resolver/credo.json'), 'utf8'))
const bytes = (o: unknown) => new TextEncoder().encode(JSON.stringify(o))

// IDX-VT-EVAL-12 (L5972): a Linked VP signed for `authentication`, as VS Agent 2.1.0 signs it, is disregarded with its
// credentials; one signed for `assertionMethod` with a method the DID Document lists there counts
describe('Linked VPs signed by the Credo build of the VS Agent', () => {
  test.each([
    ['ed25519', { code: 'PURPOSE_INVALID', detail: 'authentication' }],
    ['p256', { code: 'UNSUPPORTED_SUITE', detail: 'cryptosuite ecdsa-jcs-2019' }],
    ['p384', { code: 'UNSUPPORTED_SUITE', detail: 'cryptosuite ecdsa-jcs-2019' }],
  ])('%s: signed for authentication, disregarded', async (name, verdict) => {
    const f = credo[name]
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    if (!doc) throw new Error('document')
    const read = await readPresentation(bytes(f.vp), doc)
    expect(read?.signatureValid).toBe(false)
    expect(read?.signature).toEqual(verdict)
    expect(read?.credentialIds).toEqual([f.vc.id])
    expect(read?.credentials).toEqual([])
  })

  test('a Linked VP signed for assertionMethod with a method listed there counts', async () => {
    const did = 'did:web:holder.example'
    const key = createKey('ed25519', 'p1')
    const doc = parseDidDocument(bytes(didDocument({ did, keys: [{ fragment: 'k', key }] })), did)
    if (!doc) throw new Error('document')
    const presentation = vp({ holder: did, credentials: [], sign: { key, verificationMethod: `${did}#k` } })
    expect((await readPresentation(bytes(presentation), doc))?.signatureValid).toBe(true)
    const tampered = { ...presentation, holder: 'did:web:other.example' }
    expect((await readPresentation(bytes(tampered), doc))?.signature.code).toBe('SIGNATURE_INVALID')
  })

  test('a method listed only under authentication does not verify a Linked VP', async () => {
    const did = 'did:web:holder.example'
    const key = createKey('ed25519', 'p2')
    const raw = didDocument({ did, keys: [{ fragment: 'k', key }] }) as Record<string, unknown>
    const doc = parseDidDocument(bytes({ ...raw, assertionMethod: [] }), did)
    if (!doc) throw new Error('document')
    const presentation = vp({ holder: did, credentials: [], sign: { key, verificationMethod: `${did}#k` } })
    expect((await readPresentation(bytes(presentation), doc))?.signature.code).toBe('KEY_NOT_FOUND')
  })

  test.each(['ed25519', 'p256', 'p384'])('%s: the credential read from a verdict known as OK', async (name) => {
    const f = credo[name]
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    expect(doc).not.toBeNull()
    if (!doc) return
    const read = await readPresentation(bytes(f.vp), doc, { code: 'OK' })
    expect(read?.signatureValid).toBe(true)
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
  })

  test('a verdict already known is not computed again', async () => {
    const f = credo.ed25519
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    if (!doc) throw new Error('document')
    expect((await readPresentation(bytes(f.vp), doc, { code: 'SIGNATURE_INVALID' }))?.credentials).toEqual([])
    expect((await readPresentation(bytes(f.vp), doc, { code: 'OK' }))?.credentials).toHaveLength(1)
  })

  test('not a JSON object', async () => {
    const f = credo.ed25519
    const doc = parseDidDocument(bytes(f.didDocument), f.did)
    if (!doc) throw new Error('document')
    expect(await readPresentation(new TextEncoder().encode('[1]'), doc)).toBeNull()
    expect(await readPresentation(new TextEncoder().encode('nope'), doc)).toBeNull()
    expect(await readPresentation(new Uint8Array([0xff]), doc)).toBeNull()
  })
})

// IDX-VT-EVAL-12 (L6085): identity and digestSri of each carried element
describe('the identity and digestSri of a credential', () => {
  const sri = (text: string) => `sha384-${createHash('sha384').update(text, 'utf8').digest('base64')}`
  const carried = async (...elements: unknown[]) => {
    const did = 'did:web:holder.example'
    const key = createKey('ed25519', 'p3')
    const doc = parseDidDocument(bytes(didDocument({ did, keys: [{ fragment: 'k', key }] })), did)
    if (!doc) throw new Error('document')
    const sign = { key, verificationMethod: `${did}#k` }
    const read = await readPresentation(bytes(vp({ holder: did, credentials: elements, sign })), doc)
    return read?.credentials ?? []
  }

  test('another container, an object or a string, is the JCS form of the element as it appears', async () => {
    const object = { type: 'EnvelopedVerifiableCredential', id: 'data:application/dc+sd-jwt,eyJ~' }
    const text = 'eyJhbGciOiJFUzI1NiJ9.e30.c2ln~'
    const read = await carried(object, text)
    for (const [i, element] of [object, text].entries()) {
      expect(read[i]).toMatchObject({
        format: 'OTHER',
        identity: sha256Hex(jcsOracle(element)),
        digestSri: sri(jcsOracle(element)),
        digestSha384: null,
        digestSha512: null,
      })
    }
  })

  test('a W3C VTC has its digestJCS under sha384', async () => {
    const vtc = { type: ['VerifiableCredential', 'VerifiableTrustCredential'], id: 'urn:uuid:1' }
    expect((await carried(vtc))[0].digestSri).toBe(sri(jcsOracle(vtc)))
  })

  test('two credentials of one id differ in digestSri', async () => {
    const [a, b] = await carried({ id: 'urn:x', n: 1 }, { id: 'urn:x', n: 2 })
    expect(a.id).toBe(b.id)
    expect(a.digestSri).not.toBe(b.digestSri)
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
    expect(parsed.assertionMethods.map((m) => m.ref.id)).toEqual([`${did}#b`])
    expect(parsed.methods.get(`${did}#a`)?.controller).toBe(did)
    const any = lookupIn(parsed)
    expect(parsed.methods.get(`${did}#c`)?.publicKeyMultibase).toBe('zC')
    expect(any(`${did}#a`, 'assertionMethod')).toBeUndefined()
    expect(any(`${did}#a`, 'authentication')).toBeUndefined()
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
