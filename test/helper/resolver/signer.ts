// Credential signer for the resolver tests. Independent of src: own JCS, own base58, Node crypto only.
import { Buffer } from 'node:buffer'
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  type KeyObject,
  sign as nodeSign,
} from 'node:crypto'

import type { Json } from './json'

// `sha384-<base64>` of the JCS form of a verification method as published (IDX-VT-EVAL-12)
export const sriOracle = (method: unknown): string =>
  `sha384-${createHash('sha384').update(jcsOracle(method), 'utf8').digest('base64')}`

export function jcsOracle(value: unknown): string {
  if (value === null) return 'null'
  switch (typeof value) {
    case 'boolean':
      return value ? 'true' : 'false'
    case 'number':
      return JSON.stringify(value)
    case 'string':
      return JSON.stringify(value)
    case 'object': {
      if (Array.isArray(value)) return `[${value.map((v) => jcsOracle(v)).join(',')}]`
      const o = value as Json
      const keys = Object.keys(o)
        .filter((k) => o[k] !== undefined)
        .sort()
      return `{${keys.map((k) => `${JSON.stringify(k)}:${jcsOracle(o[k])}`).join(',')}}`
    }
    default:
      throw new TypeError('unsupported')
  }
}

const ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

export function b58encode(bytes: Uint8Array): string {
  const b = Buffer.from(bytes)
  let zeros = 0
  while (zeros < b.length && b[zeros] === 0) zeros++
  let n = BigInt(`0x0${b.toString('hex')}`)
  let out = ''
  while (n > 0n) {
    out = ALPHABET[Number(n % 58n)] + out
    n /= 58n
  }
  return '1'.repeat(zeros) + out
}

export const mbEncode = (bytes: Uint8Array): string => `z${b58encode(bytes)}`

const ED_PKCS8 = Buffer.from('302e020100300506032b657004220420', 'hex')
const sha256 = (b: Uint8Array | string) => createHash('sha256').update(b).digest()

export interface Key {
  type: 'ed25519' | 'p256' | 'mldsa44' | 'mldsa65'
  privateKey: KeyObject
  publicKey: KeyObject
  multibase: string
}

// suite, hash, multicodec header and public key length of each key type (VT-SIG-2, VT-SIG-10)
const ML_DSA = {
  mldsa44: { name: 'ml-dsa-44', suite: 'mldsa44-jcs-2024', hash: 'sha256', header: [0x90, 0x24], length: 1312 },
  mldsa65: { name: 'ml-dsa-65', suite: 'mldsa65-jcs-2024', hash: 'sha384', header: [0x91, 0x24], length: 1952 },
} as const

export const uEncode = (bytes: Uint8Array): string => `u${Buffer.from(bytes).toString('base64url')}`

export function createKey(type: Key['type'] = 'ed25519', seed: string | null = null): Key {
  if (type === 'ed25519') {
    let privateKey: KeyObject
    let publicKey: KeyObject
    if (seed !== null) {
      privateKey = createPrivateKey({
        key: Buffer.concat([ED_PKCS8, sha256(seed)]),
        format: 'der',
        type: 'pkcs8',
      })
      publicKey = createPublicKey(privateKey)
    } else ({ privateKey, publicKey } = generateKeyPairSync('ed25519'))
    const spki = publicKey.export({ format: 'der', type: 'spki' })
    return {
      type,
      privateKey,
      publicKey,
      multibase: mbEncode(Buffer.concat([Buffer.from([0xed, 0x01]), spki.subarray(spki.length - 32)])),
    }
  }
  if (type !== 'p256') {
    const { name, header, length } = ML_DSA[type]
    // the Node types do not name ML-DSA yet
    const { privateKey, publicKey } = generateKeyPairSync(name as 'ed25519')
    const spki = publicKey.export({ format: 'der', type: 'spki' })
    return {
      type,
      privateKey,
      publicKey,
      multibase: uEncode(Buffer.concat([Buffer.from(header), spki.subarray(spki.length - length)])),
    }
  }
  const { privateKey, publicKey } = generateKeyPairSync('ec', { namedCurve: 'P-256' })
  const jwk = publicKey.export({ format: 'jwk' })
  const x = Buffer.from(String(jwk.x), 'base64url')
  const y = Buffer.from(String(jwk.y), 'base64url')
  const compressed = Buffer.concat([Buffer.from([y[y.length - 1] & 1 ? 3 : 2]), x])
  return { type, privateKey, publicKey, multibase: mbEncode(Buffer.concat([Buffer.from([0x80, 0x24]), compressed])) }
}

export const VC_CONTEXT = 'https://www.w3.org/ns/credentials/v2'
const nowIso = () => new Date().toISOString().replace(/\.\d{3}Z$/, 'Z')

export interface SignOptions {
  key: Key
  verificationMethod: string
  purpose?: string
  created?: string
  // leave the context out of the proof, and so out of the hashed proof options
  proofContext?: boolean
  tamper?: { badSignature?: boolean; noProof?: boolean }
  // a proof of another cryptosuite name over the same hash (to test unsupported suites)
  cryptosuite?: string
}

export function signDocument(doc: Json, o: SignOptions): Json {
  const { proof: _drop, ...unsecured } = doc
  const mlDsa = o.key.type === 'mldsa44' || o.key.type === 'mldsa65' ? ML_DSA[o.key.type] : null
  const suite = mlDsa?.suite ?? (o.key.type === 'p256' ? 'ecdsa-jcs-2019' : 'eddsa-jcs-2022')
  const hash = (text: string) =>
    createHash(mlDsa?.hash ?? 'sha256')
      .update(text)
      .digest()
  const options: Json = {
    type: 'DataIntegrityProof',
    cryptosuite: o.cryptosuite ?? suite,
    verificationMethod: o.verificationMethod,
    created: o.created ?? nowIso(),
    proofPurpose: o.purpose ?? 'assertionMethod',
  }
  if (o.proofContext !== false && unsecured['@context'] !== undefined) options['@context'] = unsecured['@context']
  const data = Buffer.concat([hash(jcsOracle(options)), hash(jcsOracle(unsecured))])
  let sig =
    o.key.type === 'p256'
      ? nodeSign('sha256', data, { key: o.key.privateKey, dsaEncoding: 'ieee-p1363' })
      : nodeSign(null, data, o.key.privateKey)
  if (o.tamper?.badSignature) {
    sig = Buffer.from(sig)
    sig[0] ^= 1
  }
  if (o.tamper?.noProof) return unsecured
  const { '@context': ctx, ...rest } = options
  return {
    ...unsecured,
    proof: {
      ...(ctx !== undefined ? { '@context': ctx } : {}),
      ...rest,
      proofValue: mlDsa ? uEncode(sig) : mbEncode(sig),
    },
  }
}

export const digestOf = (credential: unknown, algorithm: 'sha384' | 'sha512'): string =>
  createHash(algorithm).update(jcsOracle(credential), 'utf8').digest('base64')

export interface DidKey {
  fragment: string
  key: Key
  format?: 'Multikey' | 'Ed25519VerificationKey2020' | 'JsonWebKey2020'
}

export function didDocument(o: {
  did: string
  keys: DidKey[]
  services?: { fragment: string; type?: string; endpoint: string | string[] | Json }[]
  extra?: Json
  authentication?: boolean
}): Json {
  const vms = o.keys.map((k) => ({
    id: `${o.did}#${k.fragment}`,
    type: k.format ?? 'Multikey',
    controller: o.did,
    ...(k.format === 'JsonWebKey2020'
      ? { publicKeyJwk: k.key.publicKey.export({ format: 'jwk' }) }
      : { publicKeyMultibase: k.key.multibase }),
  }))
  const ids = vms.map((v) => v.id)
  return {
    '@context': ['https://www.w3.org/ns/did/v1', 'https://w3id.org/security/multikey/v1'],
    id: o.did,
    verificationMethod: vms,
    authentication: o.authentication === false ? [] : ids,
    assertionMethod: ids,
    service: (o.services ?? []).map((s) => ({
      id: `${o.did}#${s.fragment}`,
      type: s.type ?? 'LinkedVerifiablePresentation',
      serviceEndpoint: typeof s.endpoint === 'string' ? [s.endpoint] : s.endpoint,
    })),
    ...(o.extra ?? {}),
  }
}

export function vtc(o: {
  id: string
  issuer: string
  subject?: string | null
  schemaUrl: string
  claims?: Json
  validFrom?: string
  validUntil?: string
  sign: SignOptions
  extra?: Json
  types?: string[]
}): Json {
  return signDocument(
    {
      '@context': [VC_CONTEXT],
      id: o.id,
      type: o.types ?? ['VerifiableCredential', 'VerifiableTrustCredential'],
      ...(o.validFrom ? { validFrom: o.validFrom } : {}),
      ...(o.validUntil ? { validUntil: o.validUntil } : {}),
      issuer: o.issuer,
      credentialSubject: {
        ...(o.subject === null ? {} : { id: o.subject ?? o.issuer }),
        ...(o.claims ?? { name: 'x' }),
      },
      credentialSchema: { id: o.schemaUrl, type: 'JsonSchemaCredential' },
      ...(o.extra ?? {}),
    },
    o.sign
  )
}

export function vp(o: { holder: string; credentials: unknown[]; sign: SignOptions; id?: string }): Json {
  return signDocument(
    {
      '@context': [VC_CONTEXT],
      ...(o.id ? { id: o.id } : {}),
      type: ['VerifiablePresentation'],
      holder: o.holder,
      verifiableCredential: o.credentials,
    },
    o.sign
  )
}

export function vtjsc(o: { id: string; issuer: string; vprRef: string; digestSri: string; sign: SignOptions }): Json {
  return signDocument(
    {
      '@context': [VC_CONTEXT],
      id: o.id,
      type: ['VerifiableCredential', 'JsonSchemaCredential', 'VerifiableTrustJsonSchemaCredential'],
      issuer: o.issuer,
      credentialSchema: {
        id: 'https://www.w3.org/ns/credentials/json-schema/v2.json',
        type: 'JsonSchema',
        digestSRI: 'sha384-S57yQDg1MTzF56Oi9DbSQ14u7jBy0RDdx0YbeV7shwhCS88G8SCXeFq82PafhCrW',
      },
      credentialSubject: { id: o.vprRef, type: 'JsonSchema', jsonSchema: { $ref: o.vprRef }, digestSRI: o.digestSri },
    },
    o.sign
  )
}
