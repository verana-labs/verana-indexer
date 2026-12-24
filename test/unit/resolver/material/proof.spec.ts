// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of fixtures
import { Buffer } from 'node:buffer'
import { createHash, sign as nodeSign } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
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
import { createKey, jcsOracle, mbEncode, signDocument, sriOracle, vtc } from '../../../helper/resolver/signer'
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

describe.each([
  ['ed25519', 'eddsa-jcs-2022', 'Ed25519'],
  ['p256', 'ecdsa-jcs-2019', 'P-256'],
  ['p384', 'ecdsa-jcs-2019', 'P-384'],
])('Credo output, %s', (name, suite, keyType) => {
  const f = credo[name]
  const look = listing(multikey(f))

  test('credential and presentation verify, and the key used is reported', () => {
    const vc = verifyDataIntegrity(enc(f.vc), look, CREDENTIAL)
    expect(vc).toEqual({
      code: 'OK',
      used: [
        {
          verificationMethod: f.vm,
          cryptosuite: suite,
          keyType,
          publicKeyMultibase: f.did.slice(8),
          digestSri: sriOracle(multikey(f)),
        },
      ],
    })
    expect(verifyDataIntegrity(enc(f.vp), look, PRESENTATION).code).toBe('OK')
    expect(verifyDataIntegrity(enc(f.vp.verifiableCredential[0]), look, CREDENTIAL).code).toBe('OK')
    expect(f.vc.proof.cryptosuite).toBe(suite)
  })

  test('the document as bytes or as text', () => {
    expect(verifyDataIntegrity(JSON.stringify(f.vc), look, CREDENTIAL).code).toBe('OK')
    expect(verifyDataIntegrity(Buffer.from(JSON.stringify(f.vc, null, 2)), look, CREDENTIAL).code).toBe('OK')
  })

  test('a changed document fails, in any member', () => {
    const t = clone(f.vc)
    t.credentialSubject.name = 'Tampered'
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL)).toMatchObject({ code: 'SIGNATURE_INVALID' })
    const u = clone(f.vc)
    u.validFrom = '2020-01-01T00:00:00Z'
    expect(verifyDataIntegrity(enc(u), look, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
    const w = clone(f.vc)
    w.extra = 1
    expect(verifyDataIntegrity(enc(w), look, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
    const p = clone(f.vc)
    p.proof.created = '2020-01-01T00:00:00Z'
    expect(verifyDataIntegrity(enc(p), look, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
  })

  test('a presentation changed in its embedded credential fails', () => {
    const t = clone(f.vp)
    t.verifiableCredential[0].credentialSubject.name = 'Tampered'
    expect(verifyDataIntegrity(enc(t), look, PRESENTATION).code).toBe('SIGNATURE_INVALID')
  })

  test('another suite name fails as unsupported', () => {
    for (const cryptosuite of [
      'eddsa-rdfc-2022',
      'ecdsa-rdfc-2019',
      'ecdsa-sd-2023',
      'bbs-2023',
      'mldsa44-jcs-2024',
      'nope',
    ]) {
      const t = clone(f.vc)
      t.proof.cryptosuite = cryptosuite
      expect(verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
        code: 'UNSUPPORTED_SUITE',
        detail: `cryptosuite ${cryptosuite}`,
      })
    }
  })

  test('the other of the two supported suites fails on this key', () => {
    const t = clone(f.vc)
    t.proof.cryptosuite = suite === 'eddsa-jcs-2022' ? 'ecdsa-jcs-2019' : 'eddsa-jcs-2022'
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL).code).toBe('KEY_TYPE_MISMATCH')
  })

  test('a presentation does not pass as a credential', () => {
    expect(verifyDataIntegrity(enc(f.vp), look, CREDENTIAL)).toEqual({
      code: 'PURPOSE_INVALID',
      detail: 'authentication',
    })
  })

  test('a proof purpose the verifier did not accept', () => {
    const t = clone(f.vc)
    t.proof.proofPurpose = 'capabilityInvocation'
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL).code).toBe('PURPOSE_INVALID')
  })

  test('the key is not listed', () => {
    expect(verifyDataIntegrity(enc(f.vc), () => undefined, CREDENTIAL)).toEqual({ code: 'KEY_NOT_FOUND', detail: f.vm })
  })

  test('a key of another party', () => {
    const other = credo[name === 'ed25519' ? 'p256' : 'ed25519']
    const wrong = { ...multikey(f), publicKeyMultibase: other.did.slice(8) }
    expect(verifyDataIntegrity(enc(f.vc), () => wrong, CREDENTIAL).code).toBe('KEY_TYPE_MISMATCH')
  })

  test('a corrupted or short signature', () => {
    const t = clone(f.vc)
    const value: string = t.proof.proofValue
    t.proof.proofValue = value.slice(0, -1) + (value.endsWith('A') ? 'B' : 'A')
    expect(['SIGNATURE_INVALID', 'MALFORMED']).toContain(verifyDataIntegrity(enc(t), look, CREDENTIAL).code)
    const short = clone(f.vc)
    short.proof.proofValue = value.slice(0, 20)
    expect(verifyDataIntegrity(enc(short), look, CREDENTIAL)).toEqual({
      code: 'SIGNATURE_INVALID',
      detail: 'signature length',
    })
    const bad = clone(f.vc)
    bad.proof.proofValue = `z${'0OIl'.repeat(10)}`
    expect(verifyDataIntegrity(enc(bad), look, CREDENTIAL).code).toBe('MALFORMED')
    const prefix = clone(f.vc)
    prefix.proof.proofValue = `m${value.slice(1)}`
    expect(verifyDataIntegrity(enc(prefix), look, CREDENTIAL).code).toBe('MALFORMED')
  })

  test('the proof context must lead the document context', () => {
    const t = clone(f.vc)
    t.proof['@context'] = ['https://example.org/other']
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'SIGNATURE_INVALID',
      detail: 'proof context is not a prefix of the document context',
    })
  })
})

describe('what is not a signed document', () => {
  const f = credo.ed25519
  const look = listing(multikey(f))

  test('no proof, not JSON, not an object', () => {
    const { proof: _p, ...bare } = f.vc
    expect(verifyDataIntegrity(enc(bare), look, CREDENTIAL).code).toBe('NO_PROOF')
    expect(verifyDataIntegrity('{', look, CREDENTIAL).code).toBe('MALFORMED')
    expect(verifyDataIntegrity(new Uint8Array([0xff, 0xfe, 0x7b]), look, CREDENTIAL).code).toBe('MALFORMED')
    expect(verifyDataIntegrity('[1]', look, CREDENTIAL).code).toBe('MALFORMED')
    expect(verifyDataIntegrity('"x"', look, CREDENTIAL).code).toBe('MALFORMED')
    expect(verifyDataIntegrity('null', look, CREDENTIAL).code).toBe('MALFORMED')
    expect(verifyDocument(5, look, CREDENTIAL).code).toBe('MALFORMED')
  })

  test('a proof of another type', () => {
    const t = clone(f.vc)
    t.proof.type = 'Ed25519Signature2020'
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'UNSUPPORTED_SUITE',
      detail: 'proof type Ed25519Signature2020',
    })
    const s = clone(f.vc)
    s.proof = 'x'
    expect(verifyDataIntegrity(enc(s), look, CREDENTIAL).code).toBe('UNSUPPORTED_SUITE')
  })

  test('a proof with no proofValue or method', () => {
    const { proofValue: _v, ...noValue } = f.vc.proof
    expect(verifyDataIntegrity(enc({ ...f.vc, proof: noValue }), look, CREDENTIAL).code).toBe('MALFORMED')
    const { verificationMethod: _m, ...noMethod } = f.vc.proof
    expect(verifyDataIntegrity(enc({ ...f.vc, proof: noMethod }), look, CREDENTIAL).code).toBe('MALFORMED')
  })

  test('a proof set: every proof must verify', () => {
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
    expect(verifyDocument({ ...unsigned, proof: [one, two] }, keyed, CREDENTIAL)).toMatchObject({ code: 'OK' })
    expect(verifyDocument({ ...unsigned, proof: [one, two] }, keyed, CREDENTIAL).used).toHaveLength(2)
    const broken = {
      ...two,
      proofValue:
        signDocument(unsigned, { key, verificationMethod: vm, tamper: { badSignature: true } }).proof &&
        (signDocument(unsigned, { key, verificationMethod: vm, tamper: { badSignature: true } }).proof as Json)
          .proofValue,
    }
    expect(verifyDocument({ ...unsigned, proof: [one, broken] }, keyed, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
  })
})

describe('a proof that names a member of Object.prototype', () => {
  const f = credo.ed25519
  const look = listing(multikey(f))
  const names = Object.getOwnPropertyNames(Object.prototype)
  const unreadable = { toString: 1, valueOf: 1 }

  test.each(names)('cryptosuite %s is an unsupported suite', (cryptosuite) => {
    const t = clone(f.vc)
    t.proof.cryptosuite = cryptosuite
    expect(verifyDataIntegrity(enc(t), look, CREDENTIAL)).toEqual({
      code: 'UNSUPPORTED_SUITE',
      detail: `cryptosuite ${cryptosuite}`,
    })
  })

  test('a cryptosuite, type or purpose that cannot be read as text is a failed proof', () => {
    const suite = clone(f.vc)
    suite.proof.cryptosuite = unreadable
    expect(verifyDataIntegrity(enc(suite), look, CREDENTIAL).code).toBe('UNSUPPORTED_SUITE')
    const type = clone(f.vc)
    type.proof.type = unreadable
    expect(verifyDataIntegrity(enc(type), look, CREDENTIAL).code).toBe('UNSUPPORTED_SUITE')
    const purpose = clone(f.vc)
    purpose.proof.proofPurpose = unreadable
    expect(verifyDataIntegrity(enc(purpose), look, CREDENTIAL).code).toBe('PURPOSE_INVALID')
    let deep: unknown = 'x'
    for (let i = 0; i < 20000; i++) deep = [deep]
    const nested = clone(f.vc)
    nested.proof.cryptosuite = deep
    expect(verifyDocument(nested, look, CREDENTIAL).code).toBe('UNSUPPORTED_SUITE')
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

    test.each(names)('%s', (cryptosuite) => {
      if (!parsed) throw new Error('document')
      const vp = { type: ['VerifiablePresentation'], verifiableCredential: [], proof: proofOf(cryptosuite) }
      expect(readPresentation(enc(vp), parsed)?.signature.code).toBe('UNSUPPORTED_SUITE')
      const jsc = {
        type: ['VerifiableCredential', 'JsonSchemaCredential'],
        issuer: did,
        credentialSubject: { jsonSchema: { $ref: 'vpr:verana:x:cs:1' } },
        proof: proofOf(cryptosuite),
      }
      const read = readVtjsc(enc(jsc), 'https://evil.example/jsc.json')
      if (!read) throw new Error('vtjsc')
      expect(verifyVtjsc(read, parsed).code).toBe('UNSUPPORTED_SUITE')
    })
  })
})

describe('independent signers', () => {
  test.each(['db-eddsa-jcs.json', 'db-ecdsa-jcs.json'])('digitalbazaar %s', (name) => {
    const { didDoc, vc } = fixture(name)
    const vm = didDoc.verificationMethod[0]
    expect(verifyDataIntegrity(enc(vc), (id) => (id === vm.id ? vm : undefined), CREDENTIAL).code).toBe('OK')
    const t = clone(vc)
    t.credentialSubject.name = 'x'
    expect(verifyDataIntegrity(enc(t), () => vm, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
  })

  test.each(['ed2020-vc.json', 'rdfc-vc.json'])('%s is an unsupported suite', (name) => {
    const { didDoc, vc } = fixture(name)
    const vm = didDoc.verificationMethod[0]
    const verdict = verifyDataIntegrity(enc(vc), () => vm, CREDENTIAL)
    expect(verdict.code).toBe('UNSUPPORTED_SUITE')
  })

  test.each<['ed25519' | 'p256', string]>([
    ['ed25519', 'eddsa-jcs-2022'],
    ['p256', 'ecdsa-jcs-2019'],
  ])('the test signer, %s', (type, suite) => {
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
    expect(verifyDataIntegrity(enc(doc), listing(vm), CREDENTIAL).code).toBe('OK')
    const noContext = vtc({
      id: 'urn:uuid:9',
      issuer: 'did:web:t.example',
      schemaUrl: 'https://t.example/s.json',
      sign: { key, verificationMethod: vm.id, proofContext: false },
    })
    expect((noContext.proof as Json)['@context']).toBeUndefined()
    expect(verifyDataIntegrity(enc(noContext), listing(vm), CREDENTIAL).code).toBe('OK')
    const bad = vtc({
      id: 'urn:uuid:9',
      issuer: 'did:web:t.example',
      schemaUrl: 'https://t.example/s.json',
      sign: { key, verificationMethod: vm.id, tamper: { badSignature: true } },
    })
    expect(verifyDataIntegrity(enc(bad), listing(vm), CREDENTIAL).code).toBe('SIGNATURE_INVALID')
    expect(
      verifyDataIntegrity(enc(doc), listing({ ...vm, publicKeyMultibase: createKey(type).multibase }), CREDENTIAL).code
    ).toBe('SIGNATURE_INVALID')
  })

  test('the proof options are taken from the proof alone, whatever the document context is', () => {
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
    expect(verifyDocument(secure(options, options), lookup, CREDENTIAL).code).toBe('OK')
    const withContext = { ...options, '@context': unsecured['@context'] }
    expect(verifyDocument(secure(withContext, withContext), lookup, CREDENTIAL).code).toBe('OK')
    expect(verifyDocument(secure(withContext, options), lookup, CREDENTIAL).code).toBe('SIGNATURE_INVALID')
  })

  test('a signature with a high S verifies as well', () => {
    const { p256 } = credo
    const vm = multikey(p256)
    const n = 0xffffffff00000000ffffffffffffffffbce6faada7179e84f3b9cac2fc632551n
    const raw = Buffer.from(base58Decode(p256.vc.proof.proofValue.slice(1)))
    const s = BigInt(`0x${raw.subarray(32).toString('hex')}`)
    const flipped = n - s
    const high = s < n / 2n ? flipped : s
    const low = s < n / 2n ? s : flipped
    for (const value of [high, low]) {
      const sig = Buffer.concat([raw.subarray(0, 32), Buffer.from(value.toString(16).padStart(64, '0'), 'hex')])
      const t = clone(p256.vc)
      t.proof.proofValue = `z${b58(sig)}`
      expect(verifyDataIntegrity(enc(t), listing(vm), CREDENTIAL).code).toBe('OK')
    }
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

describe('key forms', () => {
  test('Multikey of each curve, JWK, base58 of the 2018 type', () => {
    for (const name of ['ed25519', 'p256', 'p384']) {
      const f = credo[name]
      expect(publicKeyOf(multikey(f))?.type).toBe({ ed25519: 'Ed25519', p256: 'P-256', p384: 'P-384' }[name])
    }
    const p256Doc = credo.p256.didDocument.verificationMethod[0]
    const viaJwk = publicKeyOf(p256Doc)
    const viaMultikey = publicKeyOf(multikey(credo.p256))
    expect(viaJwk?.type).toBe('P-256')
    expect(Buffer.from(viaJwk?.bytes ?? []).toString('hex')).toBe(Buffer.from(viaMultikey?.bytes ?? []).toString('hex'))
    expect(publicKeyOf(credo.p384.didDocument.verificationMethod[0])?.type).toBe('P-384')
    const ed2018 = credo.ed25519.didDocument.verificationMethod[0]
    expect(ed2018.type).toBe('Ed25519VerificationKey2018')
    expect(publicKeyOf(ed2018)?.type).toBe('Ed25519')
    const raw = Buffer.from(base58Decode(credo.ed25519.did.slice(9)).subarray(2))
    expect(
      publicKeyOf({ id: 'x', publicKeyJwk: { kty: 'OKP', crv: 'Ed25519', x: raw.toString('base64url') } })?.type
    ).toBe('Ed25519')
  })

  test('each key form verifies', () => {
    expect(
      verifyDataIntegrity(enc(credo.p256.vc), listing(credo.p256.didDocument.verificationMethod[0]), CREDENTIAL).code
    ).toBe('OK')
    expect(
      verifyDataIntegrity(enc(credo.p384.vc), listing(credo.p384.didDocument.verificationMethod[0]), CREDENTIAL).code
    ).toBe('OK')
    expect(
      verifyDataIntegrity(enc(credo.ed25519.vc), listing(credo.ed25519.didDocument.verificationMethod[0]), CREDENTIAL)
        .code
    ).toBe('OK')
  })

  test('keys that are not usable', () => {
    expect(publicKeyOf({ id: 'x' })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyMultibase: 'z' })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyMultibase: 'zabc' })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyMultibase: 'f00' })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyMultibase: `z${b58(Buffer.alloc(34, 1))}` })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyJwk: { kty: 'RSA', n: 'x', e: 'y' } })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyJwk: { kty: 'EC', crv: 'secp256k1', x: 'AA', y: 'AA' } })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyJwk: { kty: 'EC', crv: 'P-256', x: 'AAAA', y: 'AAAA' } })).toBeNull()
    expect(publicKeyOf({ id: 'x', publicKeyJwk: { kty: 'OKP', crv: 'Ed25519', x: '***' } })).toBeNull()
    expect(publicKeyOf({ id: 'x', type: 'Multikey', publicKeyBase58: '3mJr7AoUXx2Wqd' })).toBeNull()
    expect(publicKeyOf({ id: 'x', type: 'Ed25519VerificationKey2018', publicKeyBase58: '3mJr7AoUXx2Wqd' })).toBeNull()
  })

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
