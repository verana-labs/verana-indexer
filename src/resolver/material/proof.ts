import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { ed25519 } from '@noble/curves/ed25519.js'
import { p256, p384 } from '@noble/curves/nist.js'
import { asArray, isObject, jcs } from './canonical'
import { verificationMethodRef } from './vm_digest'

// Data Integrity proofs of the two JCS suites, verified from supplied bytes and supplied keys: no network, no
// document loader.

export type ProofCode =
  | 'OK'
  | 'MALFORMED'
  | 'NO_PROOF'
  | 'UNSUPPORTED_SUITE'
  | 'KEY_NOT_FOUND'
  | 'KEY_TYPE_MISMATCH'
  | 'PURPOSE_INVALID'
  | 'SIGNATURE_INVALID'

export interface VerificationMethod {
  id: string
  type?: string
  controller?: string
  publicKeyMultibase?: string
  publicKeyJwk?: Record<string, unknown>
  publicKeyBase58?: string
  // its digest as listed in the DID Document (IDX-VT-EVAL-12)
  digestSri?: string
}

export interface UsedKey {
  // the DID URL of the verification method in absolute form, and its digest
  verificationMethod: string
  digestSri: string
  cryptosuite: string
  keyType: KeyType
  publicKeyMultibase: string | null
}

export interface ProofVerdict {
  code: ProofCode
  detail?: string
  used?: UsedKey[]
}

export type KeyType = 'Ed25519' | 'P-256' | 'P-384'
export type LookupKey = (verificationMethod: string, proofPurpose: string) => VerificationMethod | undefined

const SUITES: Record<
  string,
  { keys: KeyType[]; signature: Partial<Record<KeyType, number>>; hash: (k: KeyType) => string }
> = {
  'eddsa-jcs-2022': { keys: ['Ed25519'], signature: { Ed25519: 64 }, hash: () => 'sha256' },
  'ecdsa-jcs-2019': {
    keys: ['P-256', 'P-384'],
    signature: { 'P-256': 64, 'P-384': 96 },
    hash: (k) => (k === 'P-384' ? 'sha384' : 'sha256'),
  },
}

// A value of an untrusted proof as text, for a name or a detail; a value that has no text form reads as ''
function textOf(value: unknown): string {
  try {
    return String(value)
  } catch {
    return ''
  }
}

const MULTICODEC: readonly [number, number, KeyType, number][] = [
  [0xed, 0x01, 'Ed25519', 32],
  [0x80, 0x24, 'P-256', 33],
  [0x81, 0x24, 'P-384', 49],
]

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

function decodeMultibase(text: string): Uint8Array {
  if (text[0] === 'z') return base58Decode(text.slice(1))
  if (text[0] === 'u') return base64UrlDecode(text.slice(1))
  throw new Error('multibase')
}

const hex = (b: Uint8Array) => Buffer.from(b).toString('hex')

// the key a verification method holds: its type and raw (Ed25519) or compressed (P-256, P-384) public key
export function publicKeyOf(vm: VerificationMethod): { type: KeyType; bytes: Uint8Array } | null {
  try {
    if (typeof vm.publicKeyMultibase === 'string') {
      const raw = decodeMultibase(vm.publicKeyMultibase)
      for (const [a, b, type, length] of MULTICODEC) {
        if (raw[0] === a && raw[1] === b && raw.length === 2 + length) return { type, bytes: raw.slice(2) }
      }
      return null
    }
    const jwk = vm.publicKeyJwk
    if (isObject(jwk) && typeof jwk.x === 'string') {
      if (jwk.kty === 'OKP' && jwk.crv === 'Ed25519') return { type: 'Ed25519', bytes: base64UrlDecode(jwk.x) }
      if (jwk.kty === 'EC' && (jwk.crv === 'P-256' || jwk.crv === 'P-384') && typeof jwk.y === 'string') {
        const curve = jwk.crv === 'P-256' ? p256 : p384
        const point = curve.Point.fromAffine({
          x: BigInt(`0x${hex(base64UrlDecode(jwk.x))}`),
          y: BigInt(`0x${hex(base64UrlDecode(jwk.y))}`),
        })
        return { type: jwk.crv, bytes: point.toBytes(true) }
      }
      return null
    }
    if (typeof vm.publicKeyBase58 === 'string' && vm.type === 'Ed25519VerificationKey2018') {
      const bytes = base58Decode(vm.publicKeyBase58)
      return bytes.length === 32 ? { type: 'Ed25519', bytes } : null
    }
  } catch {
    return null
  }
  return null
}

const digest = (algorithm: string, text: string): Buffer => createHash(algorithm).update(text, 'utf8').digest()

function sameJson(a: unknown, b: unknown): boolean {
  try {
    return jcs(a) === jcs(b)
  } catch {
    return false
  }
}

function fail(code: ProofCode, detail?: string): ProofVerdict {
  return detail === undefined ? { code } : { code, detail }
}

export interface VerifyOptions {
  // accepted proofPurpose values: ['assertionMethod'] for a credential, a VTJSC and a Linked VP
  purposes: readonly string[]
}

export function verifyDocument(doc: unknown, lookupKey: LookupKey, opts: VerifyOptions): ProofVerdict {
  if (!isObject(doc)) return fail('MALFORMED', 'not an object')
  const proofs = asArray(doc.proof)
  if (proofs.length === 0) return fail('NO_PROOF')
  const { proof: _proof, ...unsecured } = doc
  const used: UsedKey[] = []
  for (const proof of proofs) {
    if (!isObject(proof) || proof.type !== 'DataIntegrityProof') {
      return fail('UNSUPPORTED_SUITE', `proof type ${isObject(proof) ? textOf(proof.type) : 'none'}`)
    }
    const cryptosuite = textOf(proof.cryptosuite)
    const suite = Object.hasOwn(SUITES, cryptosuite) ? SUITES[cryptosuite] : undefined
    if (!suite) return fail('UNSUPPORTED_SUITE', `cryptosuite ${cryptosuite}`)
    if (typeof proof.proofValue !== 'string' || typeof proof.verificationMethod !== 'string') {
      return fail('MALFORMED', 'proofValue or verificationMethod')
    }
    const purpose = textOf(proof.proofPurpose)
    if (!opts.purposes.includes(purpose)) return fail('PURPOSE_INVALID', purpose)
    const vm = lookupKey(proof.verificationMethod, purpose)
    if (!vm) return fail('KEY_NOT_FOUND', proof.verificationMethod)
    const listed = vm.digestSri ?? verificationMethodRef(vm as unknown as Record<string, unknown>, vm.id)?.digestSri
    if (!listed) return fail('KEY_NOT_FOUND', proof.verificationMethod)
    const key = publicKeyOf(vm)
    if (!key || !suite.keys.includes(key.type))
      return fail('KEY_TYPE_MISMATCH', `${key?.type ?? 'unknown'} for ${cryptosuite}`)
    let signature: Uint8Array
    try {
      signature = decodeMultibase(proof.proofValue)
    } catch {
      return fail('MALFORMED', 'proofValue multibase')
    }
    if (signature.length !== suite.signature[key.type]) return fail('SIGNATURE_INVALID', 'signature length')

    const { proofValue: _value, ...config } = proof
    let secured: Record<string, unknown> = unsecured
    if ('@context' in config) {
      // the proof binds the document to its @context, which must lead the document's own
      const proofContext = asArray(config['@context'] as unknown)
      const docContext = asArray(unsecured['@context'] as unknown)
      if (docContext.length < proofContext.length || !proofContext.every((c, i) => sameJson(c, docContext[i]))) {
        return fail('SIGNATURE_INVALID', 'proof context is not a prefix of the document context')
      }
      secured = { ...unsecured, '@context': config['@context'] }
    } else if ('@context' in unsecured) {
      // a proof without one is hashed with the document's
      config['@context'] = unsecured['@context']
    }
    let data: Buffer
    let ok = false
    try {
      const algorithm = suite.hash(key.type)
      data = Buffer.concat([digest(algorithm, jcs(config)), digest(algorithm, jcs(secured))])
      ok =
        key.type === 'Ed25519'
          ? ed25519.verify(signature, data, key.bytes)
          : (key.type === 'P-256' ? p256 : p384).verify(signature, data, key.bytes, { lowS: false })
    } catch {
      ok = false
    }
    if (!ok) return fail('SIGNATURE_INVALID', cryptosuite)
    used.push({
      verificationMethod: vm.id,
      digestSri: listed,
      cryptosuite,
      keyType: key.type,
      publicKeyMultibase: vm.publicKeyMultibase ?? null,
    })
  }
  return { code: 'OK', used }
}
