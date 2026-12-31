import { Buffer } from 'node:buffer'
import { createHash, createPublicKey, type KeyObject, verify } from 'node:crypto'
import { ml_dsa44, ml_dsa65 } from '@noble/post-quantum/ml-dsa.js'
import { asArray, isObject, jcs } from './canonical'
import { pace } from './pacer'
import { keyDate, verificationMethodRef } from './vm_digest'

// Data Integrity proofs of the suites of VT-SIG-2, verified from supplied bytes and keys: no network, no document loader.

export type ProofCode =
  | 'OK'
  | 'MALFORMED'
  | 'NO_PROOF'
  | 'UNSUPPORTED_SUITE'
  | 'KEY_NOT_FOUND'
  | 'KEY_TYPE_MISMATCH'
  | 'PURPOSE_INVALID'
  | 'SIGNATURE_INVALID'
  | 'DID_METHOD_NOT_ALLOWED'

export interface VerificationMethod {
  id: string
  type?: string
  controller?: string
  publicKeyMultibase?: string
  expires?: unknown
  revoked?: unknown
  // its digest as listed in the DID Document (IDX-VT-EVAL-12)
  digestSri?: string
}

export interface UsedKey {
  // the DID URL of the verification method in absolute form, and its digest
  verificationMethod: string
  digestSri: string
  // the two dates of the key as UTC text; null when absent
  expires: string | null
  revoked: string | null
  cryptosuite: string
  keyType: KeyType
  publicKeyMultibase: string
}

export interface ProofVerdict {
  code: ProofCode
  detail?: string
  used?: UsedKey[]
}

export type KeyType = 'Ed25519' | 'ML-DSA-44' | 'ML-DSA-65'
export type LookupKey = (verificationMethod: string, proofPurpose: string) => VerificationMethod | undefined

type Base = 'z' | 'u'

interface Algorithm {
  // VT-SIG-10: multicodec header, key length and multibase of the key; a proofValue uses the same base
  header: readonly [number, number]
  keyLength: number
  base: Base
  signatureLength: number
  hash: 'sha256' | 'sha384'
  verify: (signature: Uint8Array, data: Uint8Array, publicKey: Uint8Array) => boolean
}

// The y of the points of small order, in each encoding without its sign bit
const SMALL_ORDER = new Set([
  '00'.repeat(32),
  `01${'00'.repeat(31)}`,
  '26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05',
  'c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a',
  `ec${'ff'.repeat(30)}7f`,
  `ed${'ff'.repeat(30)}7f`,
  `ee${'ff'.repeat(30)}7f`,
])

function hasSmallOrder(point: Uint8Array): boolean {
  const y = Buffer.from(point)
  y[31] &= 0x7f
  return SMALL_ORDER.has(y.toString('hex'))
}

export interface Ed25519Key {
  object: KeyObject
  smallOrder: boolean
}

export const ed25519KeyOf = (raw: Uint8Array): Ed25519Key => ({
  object: createPublicKey({
    key: { kty: 'OKP', crv: 'Ed25519', x: Buffer.from(raw).toString('base64url') },
    format: 'jwk',
  }),
  smallOrder: hasSmallOrder(raw),
})

// A key or an R of small order verifies nothing: under such a key anyone can sign, and some Node versions accept both
export const verifyEd25519 = (signature: Uint8Array, data: Uint8Array, key: Ed25519Key): boolean =>
  !key.smallOrder && !hasSmallOrder(signature.subarray(0, 32)) && verify(null, data, key.object, signature)

const ALGORITHMS: Record<KeyType, Algorithm> = {
  Ed25519: {
    header: [0xed, 0x01],
    keyLength: 32,
    base: 'z',
    signatureLength: 64,
    hash: 'sha256',
    verify: (s, d, k) => verifyEd25519(s, d, ed25519KeyOf(k)),
  },
  // ML-DSA.Verify of FIPS 204 with an empty context
  'ML-DSA-44': {
    header: [0x90, 0x24],
    keyLength: 1312,
    base: 'u',
    signatureLength: 2420,
    hash: 'sha256',
    verify: (s, d, k) => ml_dsa44.verify(s, d, k),
  },
  'ML-DSA-65': {
    header: [0x91, 0x24],
    keyLength: 1952,
    base: 'u',
    signatureLength: 3309,
    hash: 'sha384',
    verify: (s, d, k) => ml_dsa65.verify(s, d, k),
  },
}

const SUITES: Record<string, KeyType> = {
  'eddsa-jcs-2022': 'Ed25519',
  'mldsa44-jcs-2024': 'ML-DSA-44',
  'mldsa65-jcs-2024': 'ML-DSA-65',
}

// A value of an untrusted proof as text, for a name or a detail; a value that has no text form reads as ''
function textOf(value: unknown): string {
  try {
    return String(value)
  } catch {
    return ''
  }
}

const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

const DIGITS_PER_WORD = 8
const POWERS = new Map<number, bigint>()

function power58(exponent: number): bigint {
  let held = POWERS.get(exponent)
  if (held === undefined) {
    held = 58n ** BigInt(exponent)
    if (POWERS.size > 64) POWERS.clear()
    POWERS.set(exponent, held)
  }
  return held
}

// The value of digits[from, to), halved so that the large products are the engine's fast ones
function valueOf58(digits: Uint8Array, from: number, to: number): bigint {
  if (to - from <= DIGITS_PER_WORD) {
    let n = 0
    for (let i = from; i < to; i++) n = n * 58 + digits[i]
    return BigInt(n)
  }
  const mid = from + Math.floor((to - from) / 2)
  return valueOf58(digits, from, mid) * power58(to - mid) + valueOf58(digits, mid, to)
}

export function base58Decode(text: string): Uint8Array {
  let zeros = 0
  while (zeros < text.length && text[zeros] === '1') zeros++
  const digits = new Uint8Array(text.length)
  let count = 0
  for (const ch of text) {
    const i = B58.indexOf(ch)
    if (i < 0) throw new Error('base58: bad character')
    digits[count++] = i
  }
  const n = valueOf58(digits, 0, count)
  const hex = n === 0n ? '' : n.toString(16)
  const bytes = Buffer.from(hex.length % 2 === 0 ? hex : `0${hex}`, 'hex')
  const out = new Uint8Array(zeros + bytes.length)
  out.set(bytes, zeros)
  return out
}

const B64URL = /^[A-Za-z0-9_-]*$/

export function base64UrlDecode(text: string): Uint8Array {
  if (!B64URL.test(text) || text.length % 4 === 1) throw new Error('base64url')
  return Uint8Array.from(Buffer.from(text, 'base64url'))
}

function decodeMultibase(text: string, base: Base): Uint8Array {
  if (text[0] !== base) throw new Error('multibase')
  return base === 'z' ? base58Decode(text.slice(1)) : base64UrlDecode(text.slice(1))
}

// The key of a `Multikey` in the encoding of VT-SIG-10; null for any other form, or with a date that is not one
export function publicKeyOf(vm: VerificationMethod): PublicKey | null {
  return readKey(vm).key
}

interface PublicKey {
  type: KeyType
  bytes: Uint8Array
}

interface ReadKey {
  key: PublicKey | null
  expires: string | null
  revoked: string | null
}

// Each key is read once: many proofs can name one, and its dates can be long
const READ_KEYS = new WeakMap<VerificationMethod, ReadKey>()

function keyOf(vm: VerificationMethod): ReadKey {
  let held = READ_KEYS.get(vm)
  if (!held) {
    held = readKey(vm)
    READ_KEYS.set(vm, held)
  }
  return held
}

function readKey(vm: VerificationMethod): ReadKey {
  const expires = keyDate(vm, 'expires')
  const revoked = keyDate(vm, 'revoked')
  const dated = expires !== undefined && revoked !== undefined
  return { key: dated ? multikeyOf(vm) : null, expires: expires ?? null, revoked: revoked ?? null }
}

function multikeyOf(vm: VerificationMethod): PublicKey | null {
  const text = vm.publicKeyMultibase
  if (vm.type !== 'Multikey' || typeof text !== 'string') return null
  const base = text[0]
  if (base !== 'z' && base !== 'u') return null
  try {
    const raw = decodeMultibase(text, base)
    for (const [type, a] of Object.entries(ALGORITHMS) as [KeyType, Algorithm][]) {
      if (a.base === base && raw[0] === a.header[0] && raw[1] === a.header[1] && raw.length === 2 + a.keyLength)
        return { type, bytes: raw.slice(2) }
    }
  } catch {
    return null
  }
  return null
}

const digest = (algorithm: string, text: string): Buffer => createHash(algorithm).update(text, 'utf8').digest()

// The canonical form of a value; null for a value that has none
function canonical(value: unknown): string | null {
  try {
    return jcs(value)
  } catch {
    return null
  }
}

function fail(code: ProofCode, detail?: string): ProofVerdict {
  return detail === undefined ? { code } : { code, detail }
}

export interface VerifyOptions {
  // accepted proofPurpose values: ['assertionMethod'] for a credential, a VTJSC and a Linked VP
  purposes: readonly string[]
}

// The digests of the document that the proofs of a set sign, each worked out once: a proof set may be long
function securedDigests(unsecured: Record<string, unknown>) {
  const contexts = asArray(unsecured['@context'] as unknown)
  const canonicalContexts: (string | null)[] = []
  const contextAt = (i: number): string | null => {
    if (!(i in canonicalContexts)) canonicalContexts[i] = canonical(contexts[i])
    return canonicalContexts[i]
  }
  const digests = new Map<string, Buffer>()
  return {
    // whether a proof's @context leads the document's own
    leads(proofContext: unknown): boolean {
      const listed = asArray(proofContext)
      if (listed.length > contexts.length) return false
      return listed.every((c, i) => {
        const text = canonical(c)
        return text !== null && text === contextAt(i)
      })
    },
    of(algorithm: Algorithm['hash'], config: Record<string, unknown>): Buffer {
      const bound = '@context' in config
      const key = `${algorithm} ${bound ? jcs(config['@context']) : ''}`
      let held = digests.get(key)
      if (!held) {
        held = digest(algorithm, jcs(bound ? { ...unsecured, '@context': config['@context'] } : unsecured))
        digests.set(key, held)
      }
      return held
    },
  }
}

export async function verifyDocument(doc: unknown, lookupKey: LookupKey, opts: VerifyOptions): Promise<ProofVerdict> {
  if (!isObject(doc)) return fail('MALFORMED', 'not an object')
  const proofs = asArray(doc.proof)
  if (proofs.length === 0) return fail('NO_PROOF')
  const { proof: _proof, ...unsecured } = doc
  const secured = securedDigests(unsecured)
  const used: UsedKey[] = []
  for (const proof of proofs) {
    await pace()
    if (!isObject(proof) || proof.type !== 'DataIntegrityProof') {
      return fail('UNSUPPORTED_SUITE', `proof type ${isObject(proof) ? textOf(proof.type) : 'none'}`)
    }
    const { cryptosuite, proofPurpose: purpose } = proof
    const keyType =
      typeof cryptosuite === 'string' && Object.hasOwn(SUITES, cryptosuite) ? SUITES[cryptosuite] : undefined
    if (!keyType) return fail('UNSUPPORTED_SUITE', `cryptosuite ${textOf(cryptosuite)}`)
    if ('previousProof' in proof) return fail('SIGNATURE_INVALID', 'previousProof')
    const algorithm = ALGORITHMS[keyType]
    if (typeof proof.proofValue !== 'string' || typeof proof.verificationMethod !== 'string') {
      return fail('MALFORMED', 'proofValue or verificationMethod')
    }
    if (typeof purpose !== 'string' || !opts.purposes.includes(purpose)) {
      return fail('PURPOSE_INVALID', textOf(purpose))
    }
    const vm = lookupKey(proof.verificationMethod, purpose)
    if (!vm) return fail('KEY_NOT_FOUND', proof.verificationMethod)
    const listed = vm.digestSri ?? verificationMethodRef(vm as unknown as Record<string, unknown>, vm.id)?.digestSri
    if (!listed) return fail('KEY_NOT_FOUND', proof.verificationMethod)
    const { key, expires, revoked } = keyOf(vm)
    if (key?.type !== keyType) return fail('KEY_TYPE_MISMATCH', `${key?.type ?? 'unknown'} for ${cryptosuite}`)
    let signature: Uint8Array
    try {
      signature = decodeMultibase(proof.proofValue, algorithm.base)
    } catch {
      return fail('MALFORMED', 'proofValue multibase')
    }
    if (signature.length !== algorithm.signatureLength) return fail('SIGNATURE_INVALID', 'signature length')

    const { proofValue: _value, ...config } = proof
    // the proof binds the document to its @context, which must lead the document's own
    if ('@context' in config && !secured.leads(config['@context'])) {
      return fail('SIGNATURE_INVALID', 'proof context is not a prefix of the document context')
    }
    let ok = false
    try {
      const data = Buffer.concat([digest(algorithm.hash, jcs(config)), secured.of(algorithm.hash, config)])
      ok = algorithm.verify(signature, data, key.bytes)
    } catch {
      ok = false
    }
    if (!ok) return fail('SIGNATURE_INVALID', cryptosuite as string)
    used.push({
      verificationMethod: vm.id,
      digestSri: listed,
      expires,
      revoked,
      cryptosuite: cryptosuite as string,
      keyType,
      publicKeyMultibase: vm.publicKeyMultibase as string,
    })
  }
  return { code: 'OK', used }
}
