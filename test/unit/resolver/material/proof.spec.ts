// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of fixtures
import { Buffer } from 'node:buffer'
import { createHash, sign as nodeSign } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { ml_dsa44, ml_dsa65 } from '@noble/post-quantum/ml-dsa.js'
import { parseDidDocument } from '../../../../src/resolver/material/did_document'
import { readPresentation } from '../../../../src/resolver/material/presentation'
import {
  base58Decode,
  type LookupKey,
  publicKeyOf,
  type VerificationMethod,
  verifyDocument,
} from '../../../../src/resolver/material/proof'
import { readVtjsc, verifyVtjsc } from '../../../../src/resolver/material/vtjsc'
import { createKey, jcsOracle, mbEncode, signDocument, sriOracle, uEncode, vtc } from '../../../helper/resolver/signer'
import { verifyDataIntegrity } from '../../../helper/resolver/verify'

type Json = Record<string, any>
const fixture = (name: string): Json =>
  JSON.parse(fs.readFileSync(path.join(__dirname, '../../../fixtures/resolver', name), 'utf8'))
const credo = fixture('credo.json')
const enc = (o: unknown) => new TextEncoder().encode(JSON.stringify(o))
const clone = <T>(o: T): T => structuredClone(o)

// the key of a did:key as a did:web or did:webvh document publishes it: Multikey, the multibase being the DID suffix
const multikey = (f: Json): VerificationMethod => ({
  id: f.vm,
  type: 'Multikey',
  controller: f.did,
  publicKeyMultibase: f.did.slice('did:key:'.length),
})
const listing =
  (vm: VerificationMethod): LookupKey =>
  (id) =>
    id === vm.id ? vm : undefined
const CREDENTIAL = { purposes: ['assertionMethod'] }
// the purpose the Credo vector of a presentation was signed for; the resolver accepts assertionMethod only
const PRESENTATION = { purposes: ['authentication'] }

describe.each([['ed25519', 'eddsa-jcs-2022', 'Ed25519']])('Credo output, %s', (name, suite, keyType) => {
  const f = credo[name]
  const look = listing(multikey(f))

  test('credential and presentation verify, and the key used is reported', async () => {
    const vc = await verifyDataIntegrity(enc(f.vc), look, CREDENTIAL)
    expect(vc).toEqual({
      code: 'OK',
      used: [
        {
          verificationMethod: f.vm,
          cryptosuite: suite,
          keyType,
          publicKeyMultibase: f.did.slice(8),
          digestSri: sriOracle(multikey(f)),
          expires: null,
          revoked: null,
        },
      ],
    })
    expect((await verifyDataIntegrity(enc(f.vp), look, PRESENTATION)).code).toBe('OK')
    expect((await verifyDataIntegrity(enc(f.vp.verifiableCredential[0]), look, CREDENTIAL)).code).toBe('OK')
    expect(f.vc.proof.cryptosuite).toBe(suite)
  })

  test('the document as bytes or as text', async () => {
    expect((await verifyDataIntegrity(JSON.stringify(f.vc), look, CREDENTIAL)).code).toBe('OK')
    expect((await verifyDataIntegrity(Buffer.from(JSON.stringify(f.vc, null, 2)), look, CREDENTIAL)).code).toBe('OK')
  })

  test('a changed document fails, in any member', async () => {
    const t = clone(f.vc)
    t.credentialSubject.name = 'Tampered'
    expect(await verifyDataIntegrity(enc(t), look, CREDENTIAL)).toMatchObject({ code: 'SIGNATURE_INVALID' })
    const u = clone(f.vc)
    u.validFrom = '2020-01-01T00:00:00Z'
    expect((await verifyDataIntegrity(enc(u), look, CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
    const w = clone(f.vc)
    w.extra = 1
    expect((await verifyDataIntegrity(enc(w), look, CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
    const p = clone(f.vc)
    p.proof.created = '2020-01-01T00:00:00Z'
    expect((await verifyDataIntegrity(enc(p), look, CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
  })

  test('a presentation changed in its embedded credential fails', async () => {
    const t = clone(f.vp)
    t.verifiableCredential[0].credentialSubject.name = 'Tampered'
    expect((await verifyDataIntegrity(enc(t), look, PRESENTATION)).code).toBe('SIGNATURE_INVALID')
  })

  test('another suite name fails as unsupported', async () => {
    for (const cryptosuite of [
      'eddsa-rdfc-2022',
      'ecdsa-rdfc-2019',
      'ecdsa-sd-2023',
      'bbs-2023',
      'ecdsa-jcs-2019',
      'mldsa87-jcs-2024',
      'nope',
    ]) {
      const t = clone(f.vc)
      t.proof.cryptosuite = cryptosuite
      expect(await verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
        code: 'UNSUPPORTED_SUITE',
        detail: `cryptosuite ${cryptosuite}`,
      })
    }
  })

  test('the other supported suites fail on this key', async () => {
    for (const cryptosuite of ['mldsa44-jcs-2024', 'mldsa65-jcs-2024']) {
      const t = clone(f.vc)
      t.proof.cryptosuite = cryptosuite
      expect((await verifyDataIntegrity(enc(t), look, CREDENTIAL)).code).toBe('KEY_TYPE_MISMATCH')
    }
  })

  test('a presentation does not pass as a credential', async () => {
    expect(await verifyDataIntegrity(enc(f.vp), look, CREDENTIAL)).toEqual({
      code: 'PURPOSE_INVALID',
      detail: 'authentication',
    })
  })

  test('a proof purpose the verifier did not accept', async () => {
    const t = clone(f.vc)
    t.proof.proofPurpose = 'capabilityInvocation'
    expect((await verifyDataIntegrity(enc(t), look, CREDENTIAL)).code).toBe('PURPOSE_INVALID')
  })

  test('the key is not listed', async () => {
    expect(await verifyDataIntegrity(enc(f.vc), () => undefined, CREDENTIAL)).toEqual({
      code: 'KEY_NOT_FOUND',
      detail: f.vm,
    })
  })

  test('a key of another party', async () => {
    const other = credo.p256
    const wrong = { ...multikey(f), publicKeyMultibase: other.did.slice(8) }
    expect((await verifyDataIntegrity(enc(f.vc), () => wrong, CREDENTIAL)).code).toBe('KEY_TYPE_MISMATCH')
  })

  test('a corrupted or short signature', async () => {
    const t = clone(f.vc)
    const value: string = t.proof.proofValue
    t.proof.proofValue = value.slice(0, -1) + (value.endsWith('A') ? 'B' : 'A')
    expect(['SIGNATURE_INVALID', 'MALFORMED']).toContain((await verifyDataIntegrity(enc(t), look, CREDENTIAL)).code)
    const short = clone(f.vc)
    short.proof.proofValue = value.slice(0, 20)
    expect(await verifyDataIntegrity(enc(short), look, CREDENTIAL)).toEqual({
      code: 'SIGNATURE_INVALID',
      detail: 'signature length',
    })
    const bad = clone(f.vc)
    bad.proof.proofValue = `z${'0OIl'.repeat(10)}`
    expect((await verifyDataIntegrity(enc(bad), look, CREDENTIAL)).code).toBe('MALFORMED')
    const prefix = clone(f.vc)
    prefix.proof.proofValue = `m${value.slice(1)}`
    expect((await verifyDataIntegrity(enc(prefix), look, CREDENTIAL)).code).toBe('MALFORMED')
  })

  test('the proof context must lead the document context', async () => {
    const t = clone(f.vc)
    t.proof['@context'] = ['https://example.org/other']
    expect(await verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'SIGNATURE_INVALID',
      detail: 'proof context is not a prefix of the document context',
    })
  })
})

describe('what is not a signed document', () => {
  const f = credo.ed25519
  const look = listing(multikey(f))

  test('no proof, not JSON, not an object', async () => {
    const { proof: _p, ...bare } = f.vc
    expect((await verifyDataIntegrity(enc(bare), look, CREDENTIAL)).code).toBe('NO_PROOF')
    expect((await verifyDataIntegrity('{', look, CREDENTIAL)).code).toBe('MALFORMED')
    expect((await verifyDataIntegrity(new Uint8Array([0xff, 0xfe, 0x7b]), look, CREDENTIAL)).code).toBe('MALFORMED')
    expect((await verifyDataIntegrity('[1]', look, CREDENTIAL)).code).toBe('MALFORMED')
    expect((await verifyDataIntegrity('"x"', look, CREDENTIAL)).code).toBe('MALFORMED')
    expect((await verifyDataIntegrity('null', look, CREDENTIAL)).code).toBe('MALFORMED')
    expect((await verifyDocument(5, look, CREDENTIAL)).code).toBe('MALFORMED')
  })

  test('a proof of another type', async () => {
    const t = clone(f.vc)
    t.proof.type = 'Ed25519Signature2020'
    expect(await verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'UNSUPPORTED_SUITE',
      detail: 'proof type Ed25519Signature2020',
    })
    const s = clone(f.vc)
    s.proof = 'x'
    expect((await verifyDataIntegrity(enc(s), look, CREDENTIAL)).code).toBe('UNSUPPORTED_SUITE')
  })

  test('a proof with no proofValue or method', async () => {
    const { proofValue: _v, ...noValue } = f.vc.proof
    expect((await verifyDataIntegrity(enc({ ...f.vc, proof: noValue }), look, CREDENTIAL)).code).toBe('MALFORMED')
    const { verificationMethod: _m, ...noMethod } = f.vc.proof
    expect((await verifyDataIntegrity(enc({ ...f.vc, proof: noMethod }), look, CREDENTIAL)).code).toBe('MALFORMED')
  })

  test('a proof set: every proof must verify', async () => {
    const key = createKey('ed25519', 'set')
    const vm = 'did:web:s.example#key-1'
    const unsigned = {
      '@context': ['https://www.w3.org/ns/credentials/v2'],
      id: 'urn:uuid:1',
      type: ['VerifiableCredential'],
      issuer: 'did:web:s.example',
    }
    const one = signDocument(unsigned, { key, verificationMethod: vm }).proof as Json
    const two = signDocument(unsigned, { key, verificationMethod: vm, created: '2026-01-01T00:00:00Z' }).proof as Json
    const keyed = listing({ id: vm, type: 'Multikey', publicKeyMultibase: key.multibase })
    expect(await verifyDocument({ ...unsigned, proof: [one, two] }, keyed, CREDENTIAL)).toMatchObject({ code: 'OK' })
    expect((await verifyDocument({ ...unsigned, proof: [one, two] }, keyed, CREDENTIAL)).used).toHaveLength(2)
    const broken = {
      ...two,
      proofValue:
        signDocument(unsigned, { key, verificationMethod: vm, tamper: { badSignature: true } }).proof &&
        (signDocument(unsigned, { key, verificationMethod: vm, tamper: { badSignature: true } }).proof as Json)
          .proofValue,
    }
    expect((await verifyDocument({ ...unsigned, proof: [one, broken] }, keyed, CREDENTIAL)).code).toBe(
      'SIGNATURE_INVALID'
    )
  })
})

describe('a proof that names a member of Object.prototype', () => {
  const f = credo.ed25519
  const look = listing(multikey(f))
  const names = Object.getOwnPropertyNames(Object.prototype)
  const unreadable = { toString: 1, valueOf: 1 }

  test.each(names)('cryptosuite %s is an unsupported suite', async (cryptosuite) => {
    const t = clone(f.vc)
    t.proof.cryptosuite = cryptosuite
    expect(await verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'UNSUPPORTED_SUITE',
      detail: `cryptosuite ${cryptosuite}`,
    })
  })

  test('a cryptosuite, type or purpose that cannot be read as text is a failed proof', async () => {
    const suite = clone(f.vc)
    suite.proof.cryptosuite = unreadable
    expect((await verifyDataIntegrity(enc(suite), look, CREDENTIAL)).code).toBe('UNSUPPORTED_SUITE')
    const type = clone(f.vc)
    type.proof.type = unreadable
    expect((await verifyDataIntegrity(enc(type), look, CREDENTIAL)).code).toBe('UNSUPPORTED_SUITE')
    const purpose = clone(f.vc)
    purpose.proof.proofPurpose = unreadable
    expect((await verifyDataIntegrity(enc(purpose), look, CREDENTIAL)).code).toBe('PURPOSE_INVALID')
    let deep: unknown = 'x'
    for (let i = 0; i < 20000; i++) deep = [deep]
    const nested = clone(f.vc)
    nested.proof.cryptosuite = deep
    expect((await verifyDocument(nested, look, CREDENTIAL)).code).toBe('UNSUPPORTED_SUITE')
  })

  describe('through the presentation and the VTJSC readers', () => {
    const did = 'did:web:evil.example'
    const key = createKey('ed25519', 'proto')
    const parsed = parseDidDocument(
      JSON.stringify({
        id: did,
        verificationMethod: [{ id: `${did}#k`, type: 'Multikey', controller: did, publicKeyMultibase: key.multibase }],
        assertionMethod: [`${did}#k`],
      }),
      did
    )
    const proofOf = (cryptosuite: string) => ({
      type: 'DataIntegrityProof',
      cryptosuite,
      proofPurpose: 'assertionMethod',
      verificationMethod: `${did}#k`,
      proofValue: `z${b58(new Uint8Array(64).fill(1))}`,
    })

    test.each(names)('%s', async (cryptosuite) => {
      if (!parsed) throw new Error('document')
      const vp = { type: ['VerifiablePresentation'], verifiableCredential: [], proof: proofOf(cryptosuite) }
      expect((await readPresentation(enc(vp), parsed))?.signature.code).toBe('UNSUPPORTED_SUITE')
      const jsc = {
        type: ['VerifiableCredential', 'JsonSchemaCredential'],
        issuer: did,
        credentialSubject: { jsonSchema: { $ref: 'vpr:verana:x:cs:1' } },
        proof: proofOf(cryptosuite),
      }
      const read = readVtjsc(enc(jsc), 'https://evil.example/jsc.json')
      if (!read) throw new Error('vtjsc')
      expect((await verifyVtjsc(read, parsed)).code).toBe('UNSUPPORTED_SUITE')
    })
  })
})

describe('independent signers', () => {
  test('digitalbazaar db-eddsa-jcs.json', async () => {
    const { didDoc, vc } = fixture('db-eddsa-jcs.json')
    const vm = didDoc.verificationMethod[0]
    expect((await verifyDataIntegrity(enc(vc), (id) => (id === vm.id ? vm : undefined), CREDENTIAL)).code).toBe('OK')
    const t = clone(vc)
    t.credentialSubject.name = 'x'
    expect((await verifyDataIntegrity(enc(t), () => vm, CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
  })

  test.each(['ed2020-vc.json', 'rdfc-vc.json'])('%s is an unsupported suite', async (name) => {
    const { didDoc, vc } = fixture(name)
    const vm = didDoc.verificationMethod[0]
    const verdict = await verifyDataIntegrity(enc(vc), () => vm, CREDENTIAL)
    expect(verdict.code).toBe('UNSUPPORTED_SUITE')
  })

  test.each<['ed25519' | 'mldsa44' | 'mldsa65', string]>([
    ['ed25519', 'eddsa-jcs-2022'],
    ['mldsa44', 'mldsa44-jcs-2024'],
    ['mldsa65', 'mldsa65-jcs-2024'],
  ])('the test signer, %s', async (type, suite) => {
    const key = createKey(type)
    const vm = {
      id: 'did:web:t.example#k',
      type: 'Multikey',
      controller: 'did:web:t.example',
      publicKeyMultibase: key.multibase,
    }
    const doc = vtc({
      id: 'urn:uuid:9',
      issuer: 'did:web:t.example',
      schemaUrl: 'https://t.example/s.json',
      sign: { key, verificationMethod: vm.id },
    })
    expect((doc.proof as Json).cryptosuite).toBe(suite)
    expect((await verifyDataIntegrity(enc(doc), listing(vm), CREDENTIAL)).code).toBe('OK')
    const noContext = vtc({
      id: 'urn:uuid:9',
      issuer: 'did:web:t.example',
      schemaUrl: 'https://t.example/s.json',
      sign: { key, verificationMethod: vm.id, proofContext: false },
    })
    expect((noContext.proof as Json)['@context']).toBeUndefined()
    expect((await verifyDataIntegrity(enc(noContext), listing(vm), CREDENTIAL)).code).toBe('OK')
    const bad = vtc({
      id: 'urn:uuid:9',
      issuer: 'did:web:t.example',
      schemaUrl: 'https://t.example/s.json',
      sign: { key, verificationMethod: vm.id, tamper: { badSignature: true } },
    })
    expect((await verifyDataIntegrity(enc(bad), listing(vm), CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
    expect(
      (
        await verifyDataIntegrity(
          enc(doc),
          listing({ ...vm, publicKeyMultibase: createKey(type).multibase }),
          CREDENTIAL
        )
      ).code
    ).toBe('SIGNATURE_INVALID')
  })

  test('the proof options are taken from the proof alone, whatever the document context is', async () => {
    const key = createKey('ed25519')
    const vm = {
      id: 'did:web:t.example#k',
      type: 'Multikey',
      controller: 'did:web:t.example',
      publicKeyMultibase: key.multibase,
    }
    const unsecured: Json = {
      '@context': ['https://www.w3.org/ns/credentials/v2'],
      id: 'urn:uuid:9',
      type: ['VerifiableCredential', 'VerifiableTrustCredential'],
      issuer: 'did:web:t.example',
      credentialSubject: { id: 'did:web:t.example', name: 'x' },
    }
    const options = {
      type: 'DataIntegrityProof',
      cryptosuite: 'eddsa-jcs-2022',
      verificationMethod: vm.id,
      created: '2026-01-01T00:00:00Z',
      proofPurpose: 'assertionMethod',
    }
    const sha256 = (t: string) => createHash('sha256').update(t, 'utf8').digest()
    const secure = (hashed: Json, published: Json): Json => {
      const data = Buffer.concat([sha256(jcsOracle(hashed)), sha256(jcsOracle(unsecured))])
      const proofValue = mbEncode(nodeSign(null, data, key.privateKey))
      return { ...unsecured, proof: { ...published, proofValue } }
    }
    const lookup = listing(vm)
    expect((await verifyDocument(secure(options, options), lookup, CREDENTIAL)).code).toBe('OK')
    const withContext = { ...options, '@context': unsecured['@context'] }
    expect((await verifyDocument(secure(withContext, withContext), lookup, CREDENTIAL)).code).toBe('OK')
    expect((await verifyDocument(secure(withContext, options), lookup, CREDENTIAL)).code).toBe('SIGNATURE_INVALID')
  })
})

const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
function b58(bytes: Uint8Array): string {
  let n = BigInt(`0x0${Buffer.from(bytes).toString('hex')}`)
  let out = ''
  while (n > 0n) {
    out = B58[Number(n % 58n)] + out
    n /= 58n
  }
  return out
}

// L6089, VT-SIG-2: an ecdsa proof is one of a suite outside the list
describe('ecdsa-jcs-2019 no longer verifies', () => {
  const unsupported = { code: 'UNSUPPORTED_SUITE', detail: 'cryptosuite ecdsa-jcs-2019' }

  test.each(['p256', 'p384'])('the Credo %s credential', async (name) => {
    const f = credo[name]
    expect(await verifyDataIntegrity(enc(f.vc), listing(multikey(f)), CREDENTIAL)).toEqual(unsupported)
  })

  test('the digitalbazaar and the test signer credential', async () => {
    const { didDoc, vc } = fixture('db-ecdsa-jcs.json')
    expect(await verifyDataIntegrity(enc(vc), () => didDoc.verificationMethod[0], CREDENTIAL)).toEqual(unsupported)
    const key = createKey('p256')
    const vm = { id: 'did:web:t.example#k', type: 'Multikey', publicKeyMultibase: key.multibase }
    const doc = signDocument({ id: 'urn:uuid:9' }, { key, verificationMethod: vm.id })
    expect(await verifyDataIntegrity(enc(doc), listing(vm), CREDENTIAL)).toEqual(unsupported)
  })
})

const VM = 'did:web:pq.example#k'
const UNSECURED: Json = {
  '@context': ['https://www.w3.org/ns/credentials/v2'],
  id: 'urn:uuid:pq',
  type: ['VerifiableCredential'],
  issuer: 'did:web:pq.example',
}
const optionsOf = (cryptosuite: string): Json => ({
  type: 'DataIntegrityProof',
  cryptosuite,
  verificationMethod: VM,
  proofPurpose: 'assertionMethod',
})
// proof configuration hash, then document hash, as eddsa-jcs-2022 orders them
const hashData = (hash: string, options: Json): Buffer =>
  Buffer.concat([options, UNSECURED].map((o) => createHash(hash).update(jcsOracle(o), 'utf8').digest()))

const PQ = [
  { suite: 'mldsa44-jcs-2024', algorithm: ml_dsa44, header: [0x90, 0x24], hash: 'sha256', other: 'sha384', size: 2420 },
  { suite: 'mldsa65-jcs-2024', algorithm: ml_dsa65, header: [0x91, 0x24], hash: 'sha384', other: 'sha256', size: 3309 },
]

describe.each(PQ)('$suite (VT-SIG-2, VT-SIG-10)', ({ suite, algorithm, header, hash, other, size }) => {
  const keys = algorithm.keygen(new Uint8Array(32).fill(7))
  const raw = Buffer.concat([Buffer.from(header), keys.publicKey])
  const vm = { id: VM, type: 'Multikey', publicKeyMultibase: uEncode(raw) }
  const options = optionsOf(suite)
  const signature = algorithm.sign(hashData(hash, options), keys.secretKey)
  const proof = { ...options, proofValue: uEncode(signature) }
  const verdict = async (p: Json, key: VerificationMethod = vm) =>
    await verifyDocument({ ...UNSECURED, proof: p }, listing(key), CREDENTIAL)

  test('the signed test vector of the cryptosuite verifies, and fails once altered', async () => {
    const vector = fixture(`signed-${suite}.json`)
    const id: string = vector.proof.verificationMethod
    const key = { id, type: 'Multikey', publicKeyMultibase: id.slice('did:key:'.length) }
    expect(await verifyDocument(vector, listing(key), CREDENTIAL)).toMatchObject({ code: 'OK' })
    expect((await verifyDocument({ ...vector, name: 'Altered' }, listing(key), CREDENTIAL)).code).toBe(
      'SIGNATURE_INVALID'
    )
  })

  test('the signature has the length of the table', async () => {
    expect(signature.length).toBe(size)
    expect(await verdict(proof)).toMatchObject({ code: 'OK', used: [{ verificationMethod: VM }] })
  })

  test('the hash of the other suite does not verify', async () => {
    const wrong = uEncode(algorithm.sign(hashData(other, options), keys.secretKey))
    expect((await verdict({ ...options, proofValue: wrong })).code).toBe('SIGNATURE_INVALID')
  })

  test('a signature made with a context string does not verify', async () => {
    const context = new TextEncoder().encode(suite)
    const wrong = uEncode(algorithm.sign(hashData(hash, options), keys.secretKey, { context }))
    expect((await verdict({ ...options, proofValue: wrong })).code).toBe('SIGNATURE_INVALID')
  })

  test('a signature of another length or in another base', async () => {
    for (const value of [signature.slice(0, -1), signature.slice(0, 64), Buffer.concat([signature, Buffer.alloc(1)])]) {
      expect(await verdict({ ...options, proofValue: uEncode(value) })).toEqual({
        code: 'SIGNATURE_INVALID',
        detail: 'signature length',
      })
    }
    expect((await verdict({ ...options, proofValue: mbEncode(signature) })).code).toBe('MALFORMED')
    const padded = `u${Buffer.from(signature).toString('base64')}`
    expect((await verdict({ ...options, proofValue: padded })).code).toBe('MALFORMED')
  })

  test('a key in another base, header or length verifies nothing', async () => {
    for (const publicKeyMultibase of [
      mbEncode(raw),
      uEncode(keys.publicKey),
      uEncode(raw.subarray(0, -1)),
      uEncode(Buffer.concat([Buffer.from([0x92, 0x24]), keys.publicKey])),
    ]) {
      expect(publicKeyOf({ ...vm, publicKeyMultibase })).toBeNull()
      expect((await verdict(proof, { ...vm, publicKeyMultibase })).code).toBe('KEY_TYPE_MISMATCH')
    }
  })
})

// L6089, VT-SIG-3 and VT-SIG-10: a key in another form verifies nothing
describe('key forms', () => {
  const key = createKey('ed25519', 'forms')
  const raw = Buffer.from(base58Decode(key.multibase.slice(1)))
  const vm = { id: VM, type: 'Multikey', publicKeyMultibase: key.multibase }
  const signed = signDocument(UNSECURED, { key, verificationMethod: VM })
  const code = async (method: VerificationMethod) => (await verifyDocument(signed, listing(method), CREDENTIAL)).code

  test('a Multikey in base58-btc', async () => {
    expect(publicKeyOf(vm)).toEqual({ type: 'Ed25519', bytes: Uint8Array.from(raw.subarray(2)) })
    expect(await code(vm)).toBe('OK')
  })

  test.each<[string, Partial<VerificationMethod> & Record<string, unknown>]>([
    [
      'JsonWebKey2020',
      { type: 'JsonWebKey2020', publicKeyMultibase: undefined, publicKeyJwk: key.publicKey.export({ format: 'jwk' }) },
    ],
    [
      'JsonWebKey',
      { type: 'JsonWebKey', publicKeyMultibase: undefined, publicKeyJwk: key.publicKey.export({ format: 'jwk' }) },
    ],
    ['Ed25519VerificationKey2020', { type: 'Ed25519VerificationKey2020' }],
    [
      'Ed25519VerificationKey2018',
      {
        type: 'Ed25519VerificationKey2018',
        publicKeyMultibase: undefined,
        publicKeyBase58: mbEncode(raw.subarray(2)).slice(1),
      },
    ],
    ['no type', { type: undefined }],
    ['the key in base64url', { publicKeyMultibase: uEncode(raw) }],
    ['a P-256 key', { publicKeyMultibase: createKey('p256').multibase }],
  ])('%s verifies nothing', async (_name, change) => {
    const method = { ...vm, ...change } as VerificationMethod
    expect(publicKeyOf(method)).toBeNull()
    expect(await code(method)).toBe('KEY_TYPE_MISMATCH')
  })

  test('keys that are not usable', () => {
    for (const publicKeyMultibase of ['z', 'zabc', 'f00', 'u***', `z${b58(Buffer.alloc(34, 1))}`]) {
      expect(publicKeyOf({ ...vm, publicKeyMultibase })).toBeNull()
    }
  })

  // VT-SIG-11: the two dates are read as `validFrom` is; their end is not tested here
  test('the dates of the key are returned as UTC text, a past one included', async () => {
    const dated = { ...vm, expires: '2000-01-01T01:00:00+01:00', revoked: '1999-06-01T12:00:00.5' }
    expect(await verifyDocument(signed, listing(dated), CREDENTIAL)).toMatchObject({
      code: 'OK',
      used: [{ expires: '2000-01-01T00:00:00Z', revoked: '1999-06-01T12:00:00.500Z', digestSri: sriOracle(dated) }],
    })
  })

  test('a key that many proofs name is read once', async () => {
    let reads = 0
    const counted = {
      ...vm,
      digestSri: sriOracle(vm),
      get expires() {
        reads++
        return '2000-01-01T00:00:00Z'
      },
    }
    const proof = Array.from({ length: 20 }, () => signed.proof)
    expect((await verifyDocument({ ...signed, proof }, listing(counted), CREDENTIAL)).code).toBe('OK')
    expect(reads).toBe(1)
  })

  test.each(['expires', 'revoked'])('a `%s` that is not a date: the key verifies nothing', async (name) => {
    for (const value of ['tomorrow', '2030-01-01', '2030-02-30T00:00:00Z', '', 5, null]) {
      expect(await code({ ...vm, [name]: value })).toBe('KEY_TYPE_MISMATCH')
    }
  })
})

// RFC 8032, 5.1.3 and 5.1.7: with such a key, R and S that verify need no private key
describe('an Ed25519 point of small order', () => {
  // every encoding of the eight points: seven values of y, each without and with the sign bit
  const points = [
    '00'.repeat(32),
    `01${'00'.repeat(31)}`,
    '26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05',
    'c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a',
    `ec${'ff'.repeat(30)}7f`,
    `ed${'ff'.repeat(30)}7f`,
    `ee${'ff'.repeat(30)}7f`,
  ].flatMap((hex) => {
    const [bare, signed] = [Buffer.from(hex, 'hex'), Buffer.from(hex, 'hex')]
    signed[31] |= 0x80
    return [bare, signed]
  })
  // the base point plus each of the eight: R of a forged signature with S = 1
  const shifted = [
    '5866666666666666666666666666666666666666666666666666666666666666',
    'da99e28ba529cdde35a25fba9059e78ecaee239f99755b9b1aa4f65df00803e2',
    '5252cc0a7f208133b620acbd4537eba2a4123bf0a8c2e4f980c3b31bb69765ea',
    '98519eadf35b995233b51b5cd23e9cc5a28b639b5a4af0ec903cb960d81b7819',
    '9599999999999999999999999999999999999999999999999999999999999999',
    '13661d745ad63221ca5da0456fa618713511dc60668aa464e55b09a20ff7fc1d',
    '9bad33f580df7ecc49df5342bac8145d5bedc40f573d1b067f3c4ce449689a15',
    '55ae61520ca466adcc4ae4a32dc1633a5d749c64a5b50f136fc3469f27e487e6',
  ].map((hex) => Buffer.from(hex, 'hex'))
  const verdict = async (raw: Uint8Array, options: Json, signature: Uint8Array) => {
    const vm = { id: VM, type: 'Multikey', publicKeyMultibase: mbEncode(Buffer.concat([Buffer.from([0xed, 1]), raw])) }
    const proof = { ...options, proofValue: mbEncode(signature) }
    return (await verifyDocument({ ...UNSECURED, proof }, listing(vm), CREDENTIAL)).code
  }

  test('as the key verifies nothing', async () => {
    const [zero, one] = [Buffer.alloc(32), Buffer.alloc(32)]
    one[0] = 1
    const forged = [...points.map((r) => Buffer.concat([r, zero])), ...shifted.map((r) => Buffer.concat([r, one]))]
    const codes = new Set<string>()
    for (const key of points) {
      for (const signature of forged) {
        for (let nonce = 0; nonce < 16; nonce++) {
          codes.add(await verdict(key, { ...optionsOf('eddsa-jcs-2022'), nonce: `${nonce}` }, signature))
        }
      }
    }
    expect([...codes]).toEqual(['SIGNATURE_INVALID'])
  })

  test('as the R of a signature by the key itself verifies nothing', async () => {
    const key = createKey('ed25519', 'small')
    const raw = base58Decode(key.multibase.slice(1)).slice(2)
    const options = optionsOf('eddsa-jcs-2022')
    const data = hashData('sha256', options)
    expect(await verdict(raw, options, nodeSign(null, data, key.privateKey))).toBe('OK')

    const number = (bytes: Uint8Array) => BigInt(`0x${Buffer.from(bytes).reverse().toString('hex')}`)
    const sha512 = (...parts: Uint8Array[]) => createHash('sha512').update(Buffer.concat(parts)).digest()
    const secret = sha512(createHash('sha256').update('small').digest()).subarray(0, 32)
    secret[0] &= 0xf8
    secret[31] = (secret[31] & 0x7f) | 0x40
    const r = Buffer.from(`01${'00'.repeat(31)}`, 'hex')
    const s = (number(sha512(r, raw, data)) * number(secret)) % (2n ** 252n + 27742317777372353535851937790883648493n)
    const ofS = Buffer.from(s.toString(16).padStart(64, '0'), 'hex').reverse()
    expect(await verdict(raw, options, Buffer.concat([r, ofS]))).toBe('SIGNATURE_INVALID')
  })
})

describe('proof members (VT-SIG-4, VT-SIG-5)', () => {
  const key = createKey('ed25519', 'members')
  const vm = { id: VM, type: 'Multikey', publicKeyMultibase: key.multibase }
  const sign = (extra: Json): Json => {
    const options = { ...optionsOf('eddsa-jcs-2022'), ...extra }
    return { ...options, proofValue: mbEncode(nodeSign(null, hashData('sha256', options), key.privateKey)) }
  }
  const verdict = async (proof: Json | Json[]) => await verifyDocument({ ...UNSECURED, proof }, listing(vm), CREDENTIAL)

  test('a proof that holds `previousProof` does not verify, alone or in a set', async () => {
    const chained = sign({ previousProof: 'urn:uuid:first' })
    const failed = { code: 'SIGNATURE_INVALID', detail: 'previousProof' }
    expect(await verdict(chained)).toEqual(failed)
    expect(await verdict([sign({}), chained])).toEqual(failed)
  })

  test('`created`, `expires`, `domain`, `challenge` and `nonce` are not evaluated', async () => {
    const past = sign({ created: 'never', expires: '2000-01-01T00:00:00Z', domain: 'a', challenge: 'b', nonce: 'c' })
    expect((await verdict(past)).code).toBe('OK')
  })

  test('a suite or purpose that is an array of one name is no such name', async () => {
    expect((await verdict(sign({ cryptosuite: ['eddsa-jcs-2022'] }))).code).toBe('UNSUPPORTED_SUITE')
    expect((await verdict(sign({ proofPurpose: ['assertionMethod'] }))).code).toBe('PURPOSE_INVALID')
  })

  test('a long set: the time follows the size of the document, and the event loop keeps its turns', async () => {
    const doc = { ...UNSECURED, data: 'x'.repeat(500_000) }
    const options = optionsOf('eddsa-jcs-2022')
    const digest = (o: Json) => createHash('sha256').update(jcsOracle(o), 'utf8').digest()
    const signature = nodeSign(null, Buffer.concat([digest(options), digest(doc)]), key.privateKey)
    const proof = Array.from({ length: 2000 }, () => ({ ...options, proofValue: mbEncode(signature) }))
    let turns = 0
    const timer = setInterval(() => turns++, 1)
    const started = performance.now()
    const read = await verifyDocument({ ...doc, proof }, listing(vm), CREDENTIAL)
    clearInterval(timer)
    expect(read.used).toHaveLength(2000)
    expect(turns).toBeGreaterThan(1)
    expect(performance.now() - started).toBeLessThan(10_000)
  })

  test('an empty set holds no proof', async () => {
    expect((await verdict([])).code).toBe('NO_PROOF')
  })
})

describe('base58', () => {
  test('base58', () => {
    expect([...base58Decode('')]).toEqual([])
    expect([...base58Decode('1112')]).toEqual([0, 0, 0, 1])
    expect([...base58Decode('2g')]).toEqual([0x61])
    expect(() => base58Decode('0')).toThrow()
  })

  describe('base58 against the digit by digit decoder', () => {
    const ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
    const reference = (text: string): Uint8Array => {
      let zeros = 0
      while (zeros < text.length && text[zeros] === '1') zeros++
      let n = 0n
      for (const ch of text) {
        const i = ALPHABET.indexOf(ch)
        if (i < 0) throw new Error('base58: bad character')
        n = n * 58n + BigInt(i)
      }
      const bytes: number[] = []
      while (n > 0n) {
        bytes.unshift(Number(n & 0xffn))
        n >>= 8n
      }
      return Uint8Array.from([...new Array<number>(zeros).fill(0), ...bytes])
    }
    const outcome = (decode: (t: string) => Uint8Array, text: string): string => {
      try {
        return Buffer.from(decode(text)).toString('hex')
      } catch (e) {
        return `throws ${(e as Error).message}`
      }
    }

    let state = 99
    const random = (n: number): number => {
      state = (Math.imul(state, 1664525) + 1013904223) >>> 0
      return state % n
    }
    const textOfLength = (length: number): string =>
      Array.from({ length }, () => ALPHABET[random(random(4) === 0 ? 1 : 58)]).join('')

    test('the same bytes, and the same error for a bad character', () => {
      const texts = ['', '1', '2', '11', '111', 'z', '0', '1112', '2g', '1O', 'l1', '😀', '1😀1']
      for (let i = 0; i < 3000; i++) {
        let text = textOfLength(random(300))
        if (i % 7 === 0 && text.length > 0) {
          const at = [0, Math.floor(text.length / 2), text.length - 1][random(3)]
          text = `${text.slice(0, at)}${'0OIl+/ _'[random(8)]}${text.slice(at + 1)}`
        }
        texts.push(text)
      }
      for (const text of texts) expect(outcome(base58Decode, text)).toBe(outcome(reference, text))
    })

    test('a text of 1,000,000 characters decodes in a time that stays small', () => {
      const text = `11${textOfLength(1_000_000)}`
      const start = performance.now()
      const bytes = base58Decode(text)
      expect(performance.now() - start).toBeLessThan(5000)
      expect(bytes.length).toBeGreaterThan(700_000)
      expect([...bytes.slice(0, 2)]).toEqual([0, 0])
    })
  })
})
