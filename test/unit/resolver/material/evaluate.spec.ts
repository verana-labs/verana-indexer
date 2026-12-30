// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of documents
import { createHash } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { sha256Hex } from '../../../../src/resolver/material/canonical'
import {
  type CredentialRecord,
  evaluateDid,
  reverseIndexRows,
  sameEvaluation,
  vtjscRecord,
} from '../../../../src/resolver/material/evaluate'
import { blockFetcher, reevaluate, storeReader } from '../../../../src/resolver/material/store'
import { MemoryStore } from '../../../helper/resolver/memory_store'
import { type Party, party, publishParty, publishVtjsc, selfVtc, sign } from '../../../helper/resolver/party'
import {
  createKey,
  didDocument,
  digestOf,
  jcsOracle,
  signDocument,
  sriOracle,
  vp,
  vtc,
} from '../../../helper/resolver/signer'
import { World } from '../../../helper/resolver/world'
import { closeServers } from '../fetch/helpers'

let world: World
let store: MemoryStore
beforeEach(async () => {
  world = await World.start()
  store = new MemoryStore()
})
afterEach(closeServers)

// one block: the fetches of the DIDs, stored; the evaluations
async function block(height: number, dids: string[], urls: string[] = []) {
  const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
  await Promise.all(dids.map((d) => f.fetchDid(d)))
  if (urls.length > 0) await f.fetchVtjscs(urls)
  await store.saveFetches(f.records())
  const reader = storeReader(store, height)
  const out = []
  for (const did of dids) out.push(await reevaluate(store, reader, did, height))
  return out
}
const at = (height: number) => storeReader(store, height)
const SERVICE = 'vpr-schemas-service-vtc-vp'
const ORG = 'vpr-schemas-org-vtc-vp'

function scenario() {
  const eco = party(world, 'e.example')
  const a = party(world, 'a.example')
  const jsc = publishVtjsc(world, eco, '/jsc.json')
  world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
  const service = selfVtc(world, a, {
    id: 'urn:uuid:service',
    schemaUrl: jsc,
    claims: { name: 'Service A', countryCode: 'AR' },
    validUntil: '2030-01-01T00:00:00Z',
  })
  const org = selfVtc(world, a, { id: 'urn:uuid:org', schemaUrl: jsc, claims: { legalName: 'A Corp' } })
  publishParty(
    world,
    a,
    [
      { fragment: SERVICE, path: '/vp-service.json', credentials: [service] },
      { fragment: ORG, path: '/vp-org.json', credentials: [org] },
    ],
    { services: [{ fragment: 'chat', type: 'DIDCommMessaging', endpoint: 'https://a.example/chat' }] }
  )
  return { eco, a, jsc, service, org }
}

describe('the own evaluation of a DID', () => {
  test('document, services, presentations, credentials, digests and proof outcomes', async () => {
    const { a, service, org, jsc, eco } = scenario()
    const [{ evaluation: ev, changed }] = await block(7, [a.did])
    expect(changed).toBe(true)
    expect(ev.method).toBe('WEB')
    expect(ev.didDocument).toEqual({
      url: world.url('a.example', '/.well-known/did.json'),
      fetchedHeight: 7,
      sha256: expect.stringMatching(/^[0-9a-f]{64}$/),
      error: null,
    })
    expect(ev.services).toEqual([
      { id: `${a.did}#chat`, type: 'DIDCommMessaging', serviceEndpoint: ['https://a.example/chat'] },
    ])
    expect(ev.presentations).toEqual([
      expect.objectContaining({
        ord: 0,
        serviceId: `${a.did}#${SERVICE}`,
        endpoint: world.url('a.example', '/vp-service.json'),
        fetched: true,
        error: null,
        signatureValid: true,
        credentialIds: ['urn:uuid:service'],
      }),
      expect.objectContaining({
        ord: 1,
        serviceId: `${a.did}#${ORG}`,
        fetched: true,
        signatureValid: true,
        credentialIds: ['urn:uuid:org'],
      }),
    ])
    expect(ev.credentials).toHaveLength(2)
    const [s, o] = ev.credentials
    expect(s).toMatchObject({
      identity: createHash('sha256').update(jcsOracle(service)).digest('hex'),
      format: 'W3C_VTC',
      id: 'urn:uuid:service',
      issuerDid: a.did,
      subjectId: a.did,
      vtjscUrl: jsc,
      validFrom: null,
      validUntil: '2030-01-01T00:00:00Z',
      validFromNs: null,
      validUntilNs: 1893456000000000000n,
      claims: { id: a.did, name: 'Service A', countryCode: 'AR' },
      digestSha384: digestOf(service, 'sha384'),
      digestSha512: digestOf(service, 'sha512'),
      presentations: [0],
    })
    expect(s.proof).toEqual({
      valid: true,
      code: 'OK',
      detail: null,
      used: [
        {
          verificationMethod: a.vm,
          cryptosuite: 'eddsa-jcs-2022',
          keyType: 'Ed25519',
          publicKeyMultibase: a.key.multibase,
          expires: null,
          revoked: null,
          digestSri: sriOracle({
            id: a.vm,
            type: 'Multikey',
            controller: a.did,
            publicKeyMultibase: a.key.multibase,
          }),
        },
      ],
      signer: { url: ev.didDocument.url, fetchedHeight: 7, sha256: ev.didDocument.sha256 },
    })
    expect(o).toMatchObject({ id: 'urn:uuid:org', digestSha384: digestOf(org, 'sha384'), presentations: [1] })

    const rec = await vtjscRecord(jsc, at(7), 'vna-test')
    await block(7, [eco.did])
    const rec2 = await vtjscRecord(jsc, at(7), 'vna-test')
    expect(rec.resolves).toBe(true)
    expect(rec).toMatchObject({
      signerDid: eco.did,
      vprRef: 'vpr:verana:vna-test:cs:1',
      vprSchemaId: 1,
      digestSri: 'sha384-AAAA',
    })
    // the signer's document was not fetched yet
    expect(rec.proof).toEqual({ valid: false, code: 'DID_DOCUMENT_NOT_FETCHED', detail: null, used: [], signer: null })
    expect(rec2.proof).toMatchObject({ valid: true, code: 'OK' })
  })

  test('a credential that several presentations carry is one credential', async () => {
    const { a, jsc, service } = scenario()
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp-service.json', credentials: [service] },
      {
        fragment: ORG,
        path: '/vp-org.json',
        credentials: [service, selfVtc(world, a, { id: 'urn:uuid:other', schemaUrl: jsc })],
      },
    ])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.credentials.map((c) => [c.id, c.presentations])).toEqual([
      ['urn:uuid:service', [0, 1]],
      ['urn:uuid:other', [1]],
    ])
    expect(ev.presentations[1].credentialIdentities).toEqual([ev.credentials[0].identity, ev.credentials[1].identity])
  })

  test('only the entries named for credentials are read', async () => {
    const { a, jsc } = scenario()
    const other = selfVtc(world, a, { id: 'urn:uuid:x', schemaUrl: jsc })
    publishParty(world, a, [
      { fragment: 'vpr-schemas-x-vtjsc-vp', path: '/a.json', credentials: [other] },
      { fragment: 'other-vtc-vp', path: '/b.json', credentials: [other] },
      { fragment: 'vpr-schemas-x-vtc-vp-extra', path: '/c.json', credentials: [other] },
      { fragment: 'vpr-schemas-y-vtc-vp', path: '/d.json', credentials: [other] },
    ])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations.map((p) => p.endpoint)).toEqual([world.url('a.example', '/d.json')])
    expect(
      world.hitsOf('a.example', '/a.json') + world.hitsOf('a.example', '/b.json') + world.hitsOf('a.example', '/c.json')
    ).toBe(0)
  })

  test('a presentation not signed by the controller is ignored and reported', async () => {
    const { a, eco, jsc } = scenario()
    publishParty(world, a, [
      {
        fragment: SERVICE,
        path: '/vp-service.json',
        credentials: [selfVtc(world, a, { id: 'urn:uuid:s', schemaUrl: jsc })],
        signer: eco,
      },
      { fragment: ORG, path: '/vp-org.json', credentials: [selfVtc(world, a, { id: 'urn:uuid:o', schemaUrl: jsc })] },
    ])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations[0]).toMatchObject({
      fetched: true,
      signatureValid: false,
      signature: { code: 'KEY_NOT_FOUND' },
      credentialIds: ['urn:uuid:s'],
      credentialIdentities: [],
    })
    expect(ev.presentations[1].signatureValid).toBe(true)
    expect(ev.credentials.map((c) => c.id)).toEqual(['urn:uuid:o'])
  })

  test('a presentation with no proof, a bad one, one signed with a key of another purpose', async () => {
    const { a, jsc } = scenario()
    const c = selfVtc(world, a, { id: 'urn:uuid:c', schemaUrl: jsc })
    const common = {
      '@context': ['https://www.w3.org/ns/credentials/v2'],
      type: ['VerifiablePresentation'],
      holder: a.did,
      verifiableCredential: [c],
    }
    const sign = { key: a.key, verificationMethod: a.vm }
    world.set('a.example', '/vp-service.json', common)
    world.set(
      'a.example',
      '/vp-org.json',
      vp({ holder: a.did, credentials: [c], sign: { ...sign, tamper: { badSignature: true } } })
    )
    world.set('a.example', '/vp-third.json', signDocument(common, { ...sign, purpose: 'assertionMethod' }))
    world.set('a.example', '/vp-fourth.json', signDocument(common, { ...sign, purpose: 'keyAgreement' }))
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [SERVICE, ORG, 'vpr-schemas-3-vtc-vp', 'vpr-schemas-4-vtc-vp'].map((f, i) => ({
          fragment: f,
          endpoint: world.url(
            'a.example',
            ['/vp-service.json', '/vp-org.json', '/vp-third.json', '/vp-fourth.json'][i]
          ),
        })),
      })
    )
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations.map((p) => [p.signatureValid, p.signature?.code])).toEqual([
      [false, 'NO_PROOF'],
      [false, 'SIGNATURE_INVALID'],
      [true, 'OK'],
      [false, 'PURPOSE_INVALID'],
    ])
    expect(ev.credentials).toHaveLength(1)
    expect(ev.credentials[0].presentations).toEqual([2])
  })

  test('a credential with a bad proof stays in the evaluation with its digests', async () => {
    const { a, jsc } = scenario()
    const bad = vtc({
      id: 'urn:uuid:bad',
      issuer: a.did,
      schemaUrl: jsc,
      sign: { key: a.key, verificationMethod: a.vm, tamper: { badSignature: true } },
    })
    const changed = { ...selfVtc(world, a, { id: 'urn:uuid:changed', schemaUrl: jsc }) } as any
    changed.credentialSubject = { ...changed.credentialSubject, name: 'other' }
    const noProof = vtc({
      id: 'urn:uuid:none',
      issuer: a.did,
      schemaUrl: jsc,
      sign: { key: a.key, verificationMethod: a.vm, tamper: { noProof: true } },
    })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [bad, changed, noProof] }])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.credentials.map((c) => [c.id, c.proof?.code, c.digestSha384 !== null])).toEqual([
      ['urn:uuid:bad', 'SIGNATURE_INVALID', true],
      ['urn:uuid:changed', 'SIGNATURE_INVALID', true],
      ['urn:uuid:none', 'NO_PROOF', true],
    ])
    expect(ev.credentials[0].proof?.valid).toBe(false)
  })

  test('a credential of another issuer is verified against that issuer, once its document is there', async () => {
    const { a, eco, jsc } = scenario()
    const issued = vtc({
      id: 'urn:uuid:by-eco',
      issuer: eco.did,
      subject: a.did,
      schemaUrl: jsc,
      sign: { key: eco.key, verificationMethod: eco.vm },
    })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [issued] }])
    // the issuer's document is not fetched at this block
    const [first] = await block(1, [a.did])
    expect(first.evaluation.credentials[0].proof).toEqual({
      valid: false,
      code: 'DID_DOCUMENT_NOT_FETCHED',
      detail: null,
      used: [],
      signer: null,
    })
    expect(first.verified).toBe(1)

    // fetching the issuer is no trigger for a: its evaluation is unchanged until it is re-evaluated
    await block(2, [eco.did])
    expect((await store.evaluationAt(a.did, 2))?.credentials[0].proof?.code).toBe('DID_DOCUMENT_NOT_FETCHED')
    const second = await reevaluate(store, at(3), a.did, 3)
    expect(second.evaluation.credentials[0].proof).toMatchObject({
      valid: true,
      code: 'OK',
      used: [{ verificationMethod: eco.vm, keyType: 'Ed25519' }],
      signer: { fetchedHeight: 2 },
    })
    expect(second.changed).toBe(true)
    expect(second.verified).toBe(1)
    expect(second.reused).toBe(1)
  })

  test('a proof is verified again only when the signer document changed', async () => {
    const { a, eco, jsc } = scenario()
    const issued = vtc({
      id: 'urn:uuid:by-eco',
      issuer: eco.did,
      subject: a.did,
      schemaUrl: jsc,
      sign: { key: eco.key, verificationMethod: eco.vm },
    })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [issued] }])
    await block(1, [a.did, eco.did])
    const base = await evaluateDid(a.did, at(1), await store.evaluationAt(a.did, 1))
    expect(base.changed).toBe(false)
    expect(base.verified).toBe(0)
    expect(base.reused).toBe(2)
    expect(base.evaluation).toEqual(await store.evaluationAt(a.did, 1))

    // the same bytes fetched again: same signer document
    await block(2, [eco.did])
    const same = await reevaluate(store, at(2), a.did, 2)
    expect(same.changed).toBe(false)
    expect(same.verified).toBe(0)
    expect(store.evaluations.get(a.did)).toHaveLength(1)

    // the issuer's document with another key: the credential is verified again and fails
    world.setDid(
      'e.example',
      didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: createKey('ed25519', 'rotated') }] })
    )
    await block(3, [eco.did])
    const rotated = await reevaluate(store, at(3), a.did, 3)
    expect(rotated.verified).toBe(1)
    expect(rotated.reused).toBe(1)
    expect(rotated.changed).toBe(true)
    expect(rotated.evaluation.credentials[0].proof).toMatchObject({ valid: false, code: 'SIGNATURE_INVALID' })
    expect(store.evaluations.get(a.did)).toHaveLength(2)

    // the key is gone from the issuer's document
    world.setDid('e.example', didDocument({ did: eco.did, keys: [] }))
    await block(4, [eco.did])
    expect((await reevaluate(store, at(4), a.did, 4)).evaluation.credentials[0].proof).toMatchObject({
      code: 'KEY_NOT_FOUND',
      valid: false,
    })

    // the key is back: a proof that failed is not verified again until the holder's re-evaluation, which this is
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    await block(5, [eco.did])
    expect((await store.evaluationAt(a.did, 5))?.credentials[0].proof?.code).toBe('KEY_NOT_FOUND')
    expect((await reevaluate(store, at(5), a.did, 5)).evaluation.credentials[0].proof?.code).toBe('OK')
  })

  test('another container than a W3C VTC is identified by the JCS form of its element and has no digestJCS', async () => {
    const { a, jsc } = scenario()
    const sdJwt = 'eyJhbGciOiJFZERTQSJ9.eyJpc3MiOiJkaWQ6d2ViOmEifQ.c2ln~WyJzYWx0Il0~'
    const enveloped = {
      '@context': ['https://www.w3.org/ns/credentials/v2'],
      id: 'data:application/vc+sd-jwt,abc',
      type: 'EnvelopedVerifiableCredential',
    }
    const plainVc = signDocument(
      {
        '@context': ['https://www.w3.org/ns/credentials/v2'],
        id: 'urn:uuid:plain',
        type: ['VerifiableCredential'],
        issuer: a.did,
        credentialSubject: { id: a.did },
        credentialSchema: { id: jsc, type: 'JsonSchemaCredential' },
      },
      { key: a.key, verificationMethod: a.vm }
    )
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [sdJwt, enveloped, plainVc] }])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.credentials.map((c) => c.format)).toEqual(['OTHER', 'OTHER', 'OTHER'])
    expect(ev.credentials[0].identity).toBe(sha256Hex(jcsOracle(sdJwt)))
    expect(ev.credentials[1].identity).toBe(createHash('sha256').update(jcsOracle(enveloped)).digest('hex'))
    expect(ev.credentials[1].id).toBe('data:application/vc+sd-jwt,abc')
    for (const c of ev.credentials) {
      expect(c).toMatchObject({
        digestSha384: null,
        digestSha512: null,
        proof: null,
        issuerDid: null,
        subjectId: null,
        vtjscUrl: null,
        claims: null,
      })
    }
    // the VTJSC of a credential of another container is not fetched
    expect(world.hitsOf('e.example', '/jsc.json')).toBe(0)
  })

  test('a credential with no subject id, issuer as an object, a list of schemas', async () => {
    const { a, jsc } = scenario()
    const c = vtc({
      id: 'urn:uuid:ns',
      issuer: a.did,
      subject: null,
      schemaUrl: jsc,
      claims: { name: 'x' },
      sign: { key: a.key, verificationMethod: a.vm },
      extra: { issuer: { id: a.did, name: 'A' }, credentialSchema: [{ id: jsc, type: 'JsonSchemaCredential' }] },
    })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [c] }])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.credentials[0]).toMatchObject({ subjectId: null, issuerDid: a.did, vtjscUrl: jsc, claims: { name: 'x' } })
  })

  test('a presentation with a lone surrogate in a credential is an unreachable resource', async () => {
    const { a } = scenario()
    const text = JSON.stringify({
      '@context': 'https://www.w3.org/ns/credentials/v2',
      type: ['VerifiablePresentation'],
      verifiableCredential: [
        {
          id: 'urn:uuid:bad',
          type: ['VerifiableCredential', 'VerifiableTrustCredential'],
          issuer: a.did,
          credentialSubject: { id: a.did, name: 'PLACEHOLDER' },
        },
      ],
    }).replace('PLACEHOLDER', '\\ud800')
    world.set('a.example', '/vp-service.json', { body: text })
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp-service.json') }],
      })
    )
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations[0]).toMatchObject({ fetched: false, error: 'UNREACHABLE', signatureValid: null })
  })

  test('a signed presentation with a lone surrogate added to a credential is an unreachable resource', async () => {
    const { a } = scenario()
    const signed = vp({
      holder: a.did,
      credentials: [
        {
          id: 'urn:uuid:bad',
          type: ['VerifiableCredential', 'VerifiableTrustCredential'],
          issuer: a.did,
          credentialSubject: { id: a.did, name: 'x' },
        },
      ],
      sign: { key: a.key, verificationMethod: a.vm },
    })
    // the bad string is only in the credential, not in the signed data
    const text = JSON.stringify(signed).replace('"name":"x"', '"name":"\\ud800"')
    world.set('a.example', '/vp-service.json', { body: text })
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp-service.json') }],
      })
    )
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations[0]).toMatchObject({ fetched: false, error: 'UNREACHABLE', signatureValid: null })
    expect(ev.credentials).toEqual([])
  })

  test.each<['mldsa44' | 'mldsa65' | 'ed25519', string, 'Multikey' | 'JsonWebKey2020', boolean]>([
    ['mldsa44', 'mldsa44-jcs-2024', 'Multikey', true],
    ['mldsa65', 'mldsa65-jcs-2024', 'Multikey', true],
    ['ed25519', 'eddsa-jcs-2022', 'JsonWebKey2020', false],
  ])('key forms of the signer: %s, %s in a %s', async (type, cryptosuite, format, valid) => {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const signer = createKey(type)
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const issued = vtc({
      id: 'urn:uuid:p',
      issuer: a.did,
      schemaUrl: jsc,
      sign: { key: signer, verificationMethod: `${a.did}#p`, purpose: 'assertionMethod' },
    })
    const holderVp = vp({ holder: a.did, credentials: [issued], sign: { key: a.key, verificationMethod: a.vm } })
    world.set('a.example', '/vp-service.json', holderVp)
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [
          { fragment: 'key-1', key: a.key },
          { fragment: 'p', key: signer, format },
        ],
        services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp-service.json') }],
      })
    )
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.credentials[0].proof).toMatchObject(
      valid
        ? {
            valid: true,
            used: [
              {
                cryptosuite,
                publicKeyMultibase: signer.multibase,
                digestSri: sriOracle({
                  id: `${a.did}#p`,
                  type: format,
                  controller: a.did,
                  publicKeyMultibase: signer.multibase,
                }),
                expires: null,
                revoked: null,
              },
            ],
          }
        : { valid: false, code: 'KEY_TYPE_MISMATCH', used: [] }
    )
  })
})

// block h has the time 2026-01-01T00:00:<h>Z in the test store
describe('credentials disregarded for their dates (L5795)', () => {
  const dated = (a: Party, jsc: string, id: string, dates: { validFrom?: string; validUntil?: string }) =>
    vtc({ id, issuer: a.did, schemaUrl: jsc, claims: { name: id }, sign: sign(a), ...dates })
  const NS = (second: number): bigint => (1_767_225_600n + BigInt(second)) * 1_000_000_000n

  async function evaluated(dates: { validFrom?: string; validUntil?: string }, height = 10, signer?: Party) {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp.json', credentials: [dated(a, jsc, 'urn:c', dates)], signer },
    ])
    const [{ evaluation }] = await block(height, [a.did])
    return evaluation
  }

  test('a validFrom later than the block time of the fetch: no result, id kept, listed in notYetValid', async () => {
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:11Z' })
    expect(ev.credentials).toEqual([])
    expect(ev.presentations[0]).toMatchObject({ credentialIds: ['urn:c'], credentialIdentities: [] })
    expect(ev.presentations[0].notYetValid).toEqual([
      {
        id: 'urn:c',
        digestSri: expect.stringMatching(/^sha384-/),
        validFromNs: NS(11),
        vtjscUrl: expect.stringMatching(/jsc\.json$/),
      },
    ])
  })

  test('a validFrom at the block time or before is taken into account', async () => {
    for (const validFrom of ['2026-01-01T00:00:10Z', '2026-01-01T00:00:09.999999999Z', '2025-12-31T23:00:00-01:00']) {
      world = await World.start()
      store = new MemoryStore()
      const ev = await evaluated({ validFrom })
      expect([validFrom, ev.credentials.length, ev.presentations[0].notYetValid]).toEqual([validFrom, 1, []])
    }
  })

  test('instants are compared at full precision: a digit after the 9th decides', async () => {
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:10.0000000001Z' })
    expect(ev.credentials).toEqual([])
    expect(ev.presentations[0].notYetValid.map((n) => n.id)).toEqual(['urn:c'])
  })

  // IDX-VT-EVAL-3 (L5799): a date that is no `dateTimeStamp`, nor one without its offset, is invalid; the credential is
  // kept and counted, and is never disregarded for a `validFrom` it does not have
  test('a validFrom or validUntil that is no dateTimeStamp is kept, flagged, and not listed in notYetValid', async () => {
    const bad = [
      { validFrom: '2026-01-01 00:00:00Z' },
      { validFrom: '2026-02-30T00:00:00Z' },
      { validFrom: '2026-01-01T00:00:00z' },
      { validUntil: '2030-01-01' },
      { validUntil: '2030-01-01T25:00:00Z' },
      { validUntil: '2030-01-01T00:00:60Z' },
    ]
    for (const dates of bad) {
      world = await World.start()
      store = new MemoryStore()
      const ev = await evaluated(dates)
      expect([dates, ev.credentials.length, ev.presentations[0].notYetValid]).toEqual([dates, 1, []])
      expect(ev.credentials[0].datesValid).toBe(false)
      expect(ev.credentials[0].validFromNs === null || ev.credentials[0].validUntilNs === null).toBe(true)
      expect(ev.presentations[0].credentialIdentities).toEqual([ev.credentials[0].identity])
    }
  })

  // L5793: only a credential whose dates are valid is disregarded as not yet valid
  test('a valid future validFrom with an invalid validUntil is counted, not listed in notYetValid', async () => {
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:11Z', validUntil: '2030-01-01' })
    expect(ev.credentials.length).toBe(1)
    expect(ev.credentials[0].datesValid).toBe(false)
    expect(ev.presentations[0].notYetValid).toEqual([])
    expect(ev.presentations[0].credentialIdentities).toEqual([ev.credentials[0].identity])
  })

  test('a date without an offset is valid and read as UTC', async () => {
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:10', validUntil: '2030-01-01T00:00:00' })
    expect(ev.credentials[0]).toMatchObject({
      datesValid: true,
      validFromNs: NS(10),
      validUntilNs: 1893456000000000000n,
    })
  })

  test('a date outside the years 0001 to 9999 is valid and exact', async () => {
    const ev = await evaluated({ validUntil: '12026-01-01T00:00:00Z' })
    expect(ev.credentials[0]).toMatchObject({ datesValid: true, validUntilNs: 317336745600n * 1_000_000_000n })
  })

  test('the offset is read: +01:00 one hour ahead is later than the block', async () => {
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:10+01:00' })
    expect(ev.credentials.length).toBe(1)
    world = await World.start()
    store = new MemoryStore()
    const later = await evaluated({ validFrom: '2026-01-01T00:00:10-01:00' })
    expect(later.credentials).toEqual([])
  })

  test('a presentation not signed by the controller lists nothing and brings no result', async () => {
    const eco = party(world, 'e.example')
    const ev = await evaluated({ validFrom: '2026-01-01T00:00:11Z' }, 10, eco)
    expect(ev.credentials).toEqual([])
    expect(ev.presentations[0].notYetValid).toEqual([])
  })

  test('the latest fetch of a signed presentation that carries it decides, and a later fetch brings it in', async () => {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const c = dated(a, jsc, 'urn:c', { validFrom: '2026-01-01T00:00:08Z' })
    publishParty(world, a, [
      { fragment: SERVICE, path: '/vp1.json', credentials: [c] },
      { fragment: ORG, path: '/vp2.json', credentials: [c] },
    ])
    const [{ evaluation: early }] = await block(5, [a.did])
    expect(early.credentials).toEqual([])
    expect(early.presentations.map((p) => p.notYetValid.map((n) => n.id))).toEqual([['urn:c'], ['urn:c']])
    world.set('a.example', '/vp2.json', { body: {}, status: 502 })
    const [{ evaluation: late }] = await block(10, [a.did])
    expect(late.presentations[1].artifact?.fetchedHeight).toBe(5)
    expect(late.credentials.map((x) => x.id)).toEqual(['urn:c'])
    expect(late.presentations.map((p) => p.notYetValid)).toEqual([[], []])
  })
})

describe('the fetch of a presentation (L6116)', () => {
  test('its block and time, null when nothing was fetched', async () => {
    const { a } = scenario()
    world.set('a.example', '/vp-org.json', { body: {}, status: 502 })
    const [{ evaluation }] = await block(7, [a.did])
    expect(evaluation.presentations.map((p) => [p.fetched, p.fetchedAtBlock, p.fetchedAtTime])).toEqual([
      [true, 7, 1_767_225_607n * 1_000_000_000n],
      [false, null, null],
    ])
  })

  test('an earlier fetch stays in force through one failed fetch and gives its own block', async () => {
    const { a } = scenario()
    await block(5, [a.did])
    world.set('a.example', '/vp-service.json', { body: {}, status: 502 })
    const [{ evaluation }] = await block(9, [a.did])
    expect(evaluation.presentations[0]).toMatchObject({
      fetchedAtBlock: 5,
      fetchedAtTime: 1_767_225_605n * 1_000_000_000n,
    })
  })
})

describe('the schema its record named, and what an unlisted record fixes', () => {
  const OUTCOME = (schemaId: string) => ({
    schemaId,
    ecosystemId: '1',
    ecsKind: 'SERVICE',
    public: true,
    schema: { code: null, rule: null, unknown: false },
    conformance: { code: null, rule: null, unknown: false },
    vtjscSigner: { code: null, rule: null, unknown: false },
    vtjscKeys: [],
  })

  function records(named: { value: number | null }, listed: { value: boolean }) {
    const calls = { named: 0, unlisted: 0, order: [] as string[] }
    const port = {
      namedSchema: async () => {
        calls.named++
        return named.value
      },
      checkConformance: async (c: Pick<CredentialRecord, 'vtjscSchemaId'>) => {
        calls.order.push(`check under ${c.vtjscSchemaId}`)
      },
      listed: async () => listed.value,
      unlisted: async () => {
        calls.unlisted++
        calls.order.push('unlisted')
        return OUTCOME(String(named.value))
      },
    }
    return { port, calls }
  }

  async function run(height: number, did: string, port: ReturnType<typeof records>['port']) {
    const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(did)
    await store.saveFetches(f.records())
    return reevaluate(store, storeReader(store, height), did, height, port)
  }

  async function rerun(height: number, did: string, port: ReturnType<typeof records>['port']) {
    return reevaluate(store, storeReader(store, height), did, height, port)
  }

  test('stored at a fetch of the DID material, kept by a re-evaluation with no fetch, replaced by the next fetch', async () => {
    const { a } = scenario()
    const named = { value: 7 as number | null }
    const { port } = records(named, { value: true })
    const first = await run(3, a.did, port)
    expect(first.evaluation.credentials.map((c) => c.vtjscSchemaId)).toEqual([7, 7])
    named.value = 9
    const quiet = await rerun(4, a.did, port)
    expect(quiet.evaluation.credentials.map((c) => c.vtjscSchemaId)).toEqual([7, 7])
    expect(quiet.changed).toBe(false)
    const fetched = await run(5, a.did, port)
    expect(fetched.evaluation.credentials.map((c) => c.vtjscSchemaId)).toEqual([9, 9])
    expect(fetched.changed).toBe(true)
  })

  test('none when the record has no copy in force or no reference that resolves', async () => {
    const { a } = scenario()
    const { port } = records({ value: null }, { value: true })
    const r = await run(3, a.did, port)
    expect(r.evaluation.credentials.map((c) => c.vtjscSchemaId)).toEqual([null, null])
  })

  test('no port: nothing is stored', async () => {
    const { a } = scenario()
    const [{ evaluation }] = await block(3, [a.did])
    expect(evaluation.credentials.map((c) => [c.vtjscSchemaId, c.unlisted])).toEqual([
      [null, null],
      [null, null],
    ])
  })

  test('check 3 is made under the schema stored with the credential, before what an unlisted record fixes is read', async () => {
    const { a } = scenario()
    const named = { value: 7 as number | null }
    const { port, calls } = records(named, { value: false })
    await run(3, a.did, port)
    named.value = 9
    await rerun(4, a.did, port)
    expect(calls.order).toEqual(Array(4).fill(['check under 7', 'unlisted']).flat())
  })

  test('a record a vtjscs lists fixes nothing; one that none lists is fixed at each re-evaluation', async () => {
    const { a } = scenario()
    const named = { value: 7 as number | null }
    const listed = { value: true }
    const { port, calls } = records(named, listed)
    const first = await run(3, a.did, port)
    expect(first.evaluation.credentials.map((c) => c.unlisted)).toEqual([null, null])
    expect(calls.unlisted).toBe(0)
    listed.value = false
    const second = await rerun(4, a.did, port)
    expect(second.changed).toBe(true)
    expect(second.evaluation.credentials.map((c) => c.unlisted)).toEqual([OUTCOME('7'), OUTCOME('7')])
    // whatever a later fetch of the record finds, the outcome stays until the DID is evaluated again
    named.value = 9
    const same = await rerun(5, a.did, { ...port, unlisted: async () => OUTCOME('7') })
    expect(same.evaluation.credentials.map((c) => c.vtjscSchemaId)).toEqual([7, 7])
    expect(same.changed).toBe(false)
  })
})

describe('what is not a DID with a document', () => {
  test('another method, not a DID, a DID that maps to nothing', async () => {
    for (const [did, method, error] of [
      // another method is never fetched, so it has no fetch error (IDX-VT-FETCH-1)
      ['did:example:abc', 'UNSUPPORTED', null],
      ['did:key:z6Mk', 'UNSUPPORTED', null],
      ['vpr:verana:x:cs:1', 'NOT_A_DID', null],
      ['did:web:a.example:..:x', 'UNSUPPORTED', 'UNREACHABLE'],
    ] as const) {
      const r = await evaluateDid(did, at(1))
      expect(r.evaluation).toEqual({
        did,
        method,
        didDocument: { url: null, fetchedHeight: null, sha256: null, error },
        services: [],
        presentations: [],
        credentials: [],
      })
    }
    expect(world.totalHits).toBe(0)
  })

  test('a DID with no document in force', async () => {
    const a = party(world, 'a.example')
    const [r] = await block(3, [a.did])
    expect(r.evaluation.method).toBe('WEB')
    expect(r.evaluation.didDocument).toEqual({
      url: world.url('a.example', '/.well-known/did.json'),
      fetchedHeight: null,
      sha256: null,
      error: 'UNREACHABLE',
    })
    expect(r.evaluation.presentations).toEqual([])
    expect(r.changed).toBe(true)
  })

  test('a DID never fetched has an evaluation of nothing', async () => {
    const a = party(world, 'a.example')
    const r = await evaluateDid(a.did, at(3))
    expect(r.evaluation.didDocument).toEqual({
      url: world.url('a.example', '/.well-known/did.json'),
      fetchedHeight: null,
      sha256: null,
      error: null,
    })
  })
})

describe('failed fetches in the evaluation (FETCH-8)', () => {
  test('a presentation that fails keeps its copy for one fetch, then goes', async () => {
    const { a } = scenario()
    const [{ evaluation: one }] = await block(1, [a.did])
    expect(one.credentials).toHaveLength(2)
    world.set('a.example', '/vp-org.json', { body: {}, status: 502 })

    const [{ evaluation: two, changed }] = await block(2, [a.did])
    expect(changed).toBe(true)
    expect(two.presentations[1]).toMatchObject({ fetched: true, error: 'UNREACHABLE', signatureValid: true })
    expect(two.presentations[1].artifact?.fetchedHeight).toBe(1)
    expect(two.credentials.map((c) => c.id)).toEqual(['urn:uuid:service', 'urn:uuid:org'])

    const [{ evaluation: three }] = await block(3, [a.did])
    expect(three.presentations[1]).toMatchObject({
      fetched: false,
      error: 'UNREACHABLE',
      signatureValid: null,
      artifact: null,
      credentialIds: [],
    })
    expect(three.credentials.map((c) => c.id)).toEqual(['urn:uuid:service'])
  })

  test('a DID Document that fails keeps its copy, with the error', async () => {
    const { a } = scenario()
    await block(1, [a.did])
    world.set('a.example', '/.well-known/did.json', { body: '', status: 500 })
    const [{ evaluation: two }] = await block(2, [a.did])
    expect(two.didDocument).toMatchObject({ fetchedHeight: 1, error: 'UNREACHABLE' })
    expect(two.credentials).toHaveLength(2)
    const [{ evaluation: three }] = await block(3, [a.did])
    expect(three.didDocument).toMatchObject({ fetchedHeight: null, sha256: null, error: 'UNREACHABLE' })
    expect(three.presentations).toEqual([])
    expect(three.credentials).toEqual([])
  })

  test('a presentation the new document no longer names is dropped at once', async () => {
    const { a, service } = scenario()
    await block(1, [a.did])
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [service] }])
    const [{ evaluation: two }] = await block(2, [a.did])
    expect(two.presentations).toHaveLength(1)
    expect(two.credentials.map((c) => c.id)).toEqual(['urn:uuid:service'])
  })
})

describe('the VTJSC record', () => {
  test('a bare credential and a presentation that carries it', async () => {
    const eco = party(world, 'e.example')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const url = publishVtjsc(world, eco, '/jsc.json', { vprRef: 'vpr:verana:vna-test:cs:12', digestSri: 'sha384-XYZ' })
    const carried = (world.docs.get('e.example/jsc.json')?.body ?? {}) as any
    world.set(
      'e.example',
      '/jsc-vp.json',
      vp({ holder: eco.did, credentials: [carried], sign: { key: eco.key, verificationMethod: eco.vm } })
    )
    const vpUrl = world.url('e.example', '/jsc-vp.json')
    await block(1, [eco.did], [url, vpUrl])
    const bare = await vtjscRecord(url, at(1), 'vna-test')
    expect(bare).toMatchObject({
      resolves: true,
      fetchedHeight: 1,
      error: null,
      signerDid: eco.did,
      vprRef: 'vpr:verana:vna-test:cs:12',
      vprSchemaId: 12,
      digestSri: 'sha384-XYZ',
    })
    expect(bare.proof).toMatchObject({ valid: true, code: 'OK', used: [{ verificationMethod: eco.vm }] })
    const wrapped = await vtjscRecord(vpUrl, at(1), 'vna-test')
    expect(wrapped).toMatchObject({ resolves: true, signerDid: eco.did, vprSchemaId: 12 })
    expect(wrapped.proof?.valid).toBe(true)
  })

  test('the reference names a schema only of the indexed VPR', async () => {
    const eco = party(world, 'e.example')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const refs: [string, number | null][] = [
      ['vpr:verana:vna-test:cs:5', 5],
      ['vpr:verana:other:cs:5', null],
      ['vpr:verana:vna-test:cs:x', null],
      ['vpr:verana:vna-test:cs:5:more', null],
      ['https://example.org/schema', null],
      ['vpr:verana:vna-test:cs:99999999999999999999', null],
    ]
    const urls: string[] = []
    for (const [i, [ref]] of refs.entries()) urls.push(publishVtjsc(world, eco, `/j${i}.json`, { vprRef: ref }))
    await block(1, [eco.did], urls)
    for (const [i, [ref, id]] of refs.entries()) {
      const rec = await vtjscRecord(urls[i], at(1), 'vna-test')
      expect([ref, rec.vprRef, rec.vprSchemaId, rec.resolves]).toEqual([ref, ref, id, true])
    }
  })

  test('not resolved: not fetched, and every body that is no JSON Schema Credential is a fetch failure', async () => {
    const eco = party(world, 'e.example')
    world.set('e.example', '/array.json', '[1]')
    world.set('e.example', '/other.json', { type: ['VerifiableCredential'], issuer: eco.did })
    world.set('e.example', '/vp-two.json', {
      type: ['VerifiablePresentation'],
      verifiableCredential: [
        { type: ['VerifiableCredential', 'JsonSchemaCredential'], id: 'a' },
        { type: ['VerifiableCredential', 'JsonSchemaCredential'], id: 'b' },
      ],
    })
    world.set('e.example', '/500.json', { body: {}, status: 500 })
    const urls = ['/missing.json', '/array.json', '/other.json', '/vp-two.json', '/500.json'].map((p) =>
      world.url('e.example', p)
    )
    await block(1, [], urls)
    const records = []
    for (const u of urls) records.push(await vtjscRecord(u, at(1), 'vna-test'))
    expect(records.map((r) => r.resolves)).toEqual([false, false, false, false, false])
    expect(records.map((r) => r.error)).toEqual(Array(5).fill('UNREACHABLE'))
    expect(records.map((r) => r.proof)).toEqual([null, null, null, null, null])
    // never fetched
    const never = await vtjscRecord(world.url('e.example', '/never.json'), at(1), 'vna-test')
    expect(never).toMatchObject({ resolves: false, error: null, fetchedHeight: null })
  })

  test('a body that is JSON but no JSON Schema Credential keeps the earlier copy in force', async () => {
    const eco = party(world, 'e.example')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const url = publishVtjsc(world, eco, '/jsc.json')
    const good = world.docs.get('e.example/jsc.json')?.body
    await block(1, [eco.did], [url])
    world.set('e.example', '/jsc.json', { type: ['VerifiableCredential'], issuer: eco.did })
    await block(2, [], [url])
    expect(await vtjscRecord(url, at(2), 'vna-test')).toMatchObject({ resolves: true, fetchedHeight: 1 })
    await block(3, [], [url])
    expect(await vtjscRecord(url, at(3), 'vna-test')).toMatchObject({ resolves: false, error: 'UNREACHABLE' })
    world.set('e.example', '/jsc.json', good as never)
    await block(4, [], [url])
    expect(await vtjscRecord(url, at(4), 'vna-test')).toMatchObject({ resolves: true, fetchedHeight: 4 })
  })

  // TR-3 (L5970): the record names a schema only if it existed at the end of the block of its copy's fetch
  test('a schema created after the fetch is not named, until a later fetch', async () => {
    const eco = party(world, 'e.example')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    const url = publishVtjsc(world, eco, '/jsc.json')
    const good = world.docs.get('e.example/jsc.json')?.body
    const createdAt = 3
    const exists = async (_id: number, height: number) => height >= createdAt
    await block(1, [eco.did], [url])
    expect(await vtjscRecord(url, at(1), 'vna-test', exists)).toMatchObject({
      vprRef: 'vpr:verana:vna-test:cs:1',
      vprSchemaId: null,
    })
    // the copy of block 1 stays in force through a failed fetch: still read at block 1
    world.set('e.example', '/jsc.json', { body: {}, status: 502 })
    await block(4, [], [url])
    expect((await vtjscRecord(url, at(4), 'vna-test', exists)).vprSchemaId).toBeNull()
    world.set('e.example', '/jsc.json', good as never)
    await block(5, [], [url])
    expect((await vtjscRecord(url, at(5), 'vna-test', exists)).vprSchemaId).toBe(1)
  })

  test('a VTJSC with a bad proof, and one signed by a key its signer does not list', async () => {
    const eco = party(world, 'e.example')
    world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
    world.set('e.example', '/bad.json', vtjscDoc(eco, { tamper: { badSignature: true } }))
    world.set('e.example', '/unlisted.json', vtjscDoc(eco, { verificationMethod: `${eco.did}#other` }))
    const urls = ['/bad.json', '/unlisted.json'].map((p) => world.url('e.example', p))
    await block(1, [eco.did], urls)
    expect((await vtjscRecord(urls[0], at(1), 'v')).proof).toMatchObject({ valid: false, code: 'SIGNATURE_INVALID' })
    expect((await vtjscRecord(urls[1], at(1), 'v')).proof).toMatchObject({ valid: false, code: 'KEY_NOT_FOUND' })
  })
})

function vtjscDoc(eco: Party, o: { tamper?: { badSignature?: boolean }; verificationMethod?: string }) {
  return signDocument(
    {
      '@context': ['https://www.w3.org/ns/credentials/v2'],
      id: 'https://e.example/x.json',
      type: ['VerifiableCredential', 'JsonSchemaCredential'],
      issuer: eco.did,
      credentialSubject: { id: 'vpr:verana:v:cs:1', jsonSchema: { $ref: 'vpr:verana:v:cs:1' }, digestSRI: 'sha384-A' },
    },
    { key: eco.key, verificationMethod: o.verificationMethod ?? eco.vm, tamper: o.tamper }
  )
}

describe('equality of evaluations', () => {
  test('bigint and key order do not matter', async () => {
    const { a } = scenario()
    const [{ evaluation }] = await block(1, [a.did])
    const copy = structuredClone(evaluation)
    expect(sameEvaluation(evaluation, copy)).toBe(true)
    copy.credentials[0].validUntilNs = 1n
    expect(sameEvaluation(evaluation, copy)).toBe(false)
  })
})

describe('reverse index rows', () => {
  test('digests under both algorithms, VTJSC URLs and issuers', async () => {
    const { a, jsc, service, org } = scenario()
    const [{ evaluation }] = await block(1, [a.did])
    expect(reverseIndexRows(evaluation)).toEqual({
      digests: [
        { digest: digestOf(service, 'sha384'), algorithm: 'sha384' },
        { digest: digestOf(service, 'sha512'), algorithm: 'sha512' },
        { digest: digestOf(org, 'sha384'), algorithm: 'sha384' },
        { digest: digestOf(org, 'sha512'), algorithm: 'sha512' },
      ],
      vtjscUrls: [jsc],
      issuerDids: [a.did],
    })
  })
})

describe('signers of another DID method, and what is kept of the proofs', () => {
  const stranger = () => {
    const key = createKey('ed25519', 'stranger')
    const did = `did:key:${key.multibase}`
    return { did, key, vm: `${did}#${key.multibase}` }
  }

  test('a credential and a VTJSC of a did:key issuer fail with DID_METHOD_NOT_ALLOWED, kept by the next evaluation', async () => {
    const { a, jsc } = scenario()
    const x = stranger()
    const issued = vtc({
      id: 'urn:uuid:x',
      issuer: x.did,
      subject: a.did,
      schemaUrl: jsc,
      sign: { key: x.key, verificationMethod: x.vm },
    })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [issued] }])
    const [{ evaluation }] = await block(1, [a.did])
    expect(evaluation.credentials[0].proof).toEqual({
      valid: false,
      code: 'DID_METHOD_NOT_ALLOWED',
      detail: null,
      used: [],
      signer: null,
    })
    const again = await evaluateDid(a.did, at(1), evaluation)
    expect(again.changed).toBe(false)
    expect(again.evaluation.credentials[0].proof?.code).toBe('DID_METHOD_NOT_ALLOWED')

    const url = world.url('e.example', '/key-jsc.json')
    world.set(
      'e.example',
      '/key-jsc.json',
      signDocument(
        {
          '@context': ['https://www.w3.org/ns/credentials/v2'],
          id: url,
          type: ['VerifiableCredential', 'JsonSchemaCredential'],
          issuer: x.did,
          credentialSubject: { id: 'vpr:verana:vna-test:cs:1', jsonSchema: { $ref: 'vpr:verana:vna-test:cs:1' } },
        },
        { key: x.key, verificationMethod: x.vm }
      )
    )
    await block(3, [], [url])
    const record = await vtjscRecord(url, at(3), 'vna-test')
    expect(record.proof?.code).toBe('DID_METHOD_NOT_ALLOWED')
  })

  test('the verification methods of every proof, with their dates, and the digestSri of every credential', async () => {
    const { a, jsc } = scenario()
    const dates = { expires: '2030-01-01T00:00:00Z', revoked: '2031-01-01T00:00:00Z' }
    const method = { id: a.vm, type: 'Multikey', controller: a.did, publicKeyMultibase: a.key.multibase, ...dates }
    const held = selfVtc(world, a, { id: 'urn:uuid:held', schemaUrl: jsc })
    const late = vtc({
      id: 'urn:uuid:late',
      issuer: a.did,
      schemaUrl: jsc,
      validFrom: '2099-01-01T00:00:00Z',
      sign: sign(a),
    })
    const container = { type: ['Other'], id: 'urn:uuid:other' }
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [held, late, container] }])
    const doc = didDocument({
      did: a.did,
      keys: [{ fragment: 'key-1', key: a.key }],
      services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp-service.json') }],
      extra: { verificationMethod: [method], assertionMethod: [a.vm], authentication: [] },
    })
    world.setDid('a.example', doc)
    const [{ evaluation: ev }] = await block(1, [a.did])
    const key = { verificationMethod: a.vm, digestSri: sriOracle(method), ...dates }
    const sri = (c: unknown) => `sha384-${digestOf(c, 'sha384')}`
    expect(ev.presentations[0].proofKeys).toEqual([key])
    expect(ev.presentations[0].notYetValid).toEqual([expect.objectContaining({ id: late.id, digestSri: sri(late) })])
    expect(ev.credentials.map((c) => c.digestSri)).toEqual([sri(held), sri(container)])
    expect(ev.credentials[0].proof?.used).toEqual([expect.objectContaining(key)])

    const again = await evaluateDid(a.did, at(1), ev)
    expect(again.reused).toBeGreaterThan(0)
    expect(again.changed).toBe(false)
  })

  test('an outcome stored without its keys is reached again, not reused', async () => {
    const { a } = scenario()
    const [{ evaluation }] = await block(1, [a.did])
    const older = structuredClone(evaluation)
    for (const p of older.presentations) p.proofKeys = null
    for (const c of older.credentials)
      for (const u of c.proof?.used ?? []) {
        Object.assign(u, { expires: undefined, revoked: undefined })
      }
    const r = await evaluateDid(a.did, at(1), older)
    expect(r.reused).toBe(0)
    expect(r.evaluation).toEqual(evaluation)
  })

  test('a presentation that is not signed lists the ids it carries and no verification method', async () => {
    const { a, eco, jsc } = scenario()
    const c = selfVtc(world, a, { id: 'urn:uuid:s', schemaUrl: jsc })
    publishParty(world, a, [{ fragment: SERVICE, path: '/vp-service.json', credentials: [c], signer: eco }])
    const [{ evaluation: ev }] = await block(1, [a.did])
    expect(ev.presentations[0]).toMatchObject({
      signatureValid: false,
      proofKeys: null,
      credentialIds: ['urn:uuid:s'],
    })
  })
})
