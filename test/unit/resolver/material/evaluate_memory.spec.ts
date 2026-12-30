import { Buffer } from 'node:buffer'
import v8 from 'node:v8'
import vm from 'node:vm'
import { describe, expect, test } from '@jest/globals'
import { jcs, sha256Hex } from '../../../../src/resolver/material/canonical'
import { type DidEvaluation, evaluateDid, sameEvaluation } from '../../../../src/resolver/material/evaluate'
import type { FetchedCopy, InForce, ResourceKind, ResourceReader } from '../../../../src/resolver/material/types'
import { createKey, didDocument, vp, vtc } from '../../../helper/resolver/signer'

const MIB = 1024 * 1024
const DID = 'did:web:a.example'
const DOCUMENT = 'https://a.example/.well-known/did.json'
const SERVICE = 'vpr-schemas-service-vtc-vp'
const CREATED = '2026-01-01T00:00:00Z'
const key = createKey('ed25519', 'memory')
const other = createKey('ed25519', 'memory-other')
const sign = { key, verificationMethod: `${DID}#key-1`, created: CREATED }
const VTC = ['VerifiableCredential', 'VerifiableTrustCredential']
const endpoint = (i: number) => `https://a.example/vp/${i}`

v8.setFlagsFromString('--expose-gc')
const gc = vm.runInNewContext('gc') as () => void

const copy = (url: string, kind: ResourceKind, bytes: Buffer, height: number): FetchedCopy => ({
  ok: true,
  url,
  kind,
  height,
  finalUrl: url,
  contentType: null,
  bytes,
  sha256: sha256Hex(bytes),
})

const documentCopy = (count: number): FetchedCopy =>
  copy(
    DOCUMENT,
    'DID_DOCUMENT',
    Buffer.from(
      JSON.stringify(
        didDocument({
          did: DID,
          keys: [{ fragment: 'key-1', key }],
          services: [{ fragment: SERVICE, endpoint: Array.from({ length: count }, (_, i) => endpoint(i)) }],
        })
      )
    ),
    1
  )

// a year a block from 2024
const timeOf = (height: number): bigint => (1_704_067_200n + BigInt(height) * 31_536_000n) * 1_000_000_000n

const readerOf = (
  resources: Map<string, { copy: FetchedCopy | null; error: InForce['error'] }>,
  seen: () => void = () => undefined
): ResourceReader => ({
  inForce: async (url, kind) => {
    if (kind === 'LINKED_VP') seen()
    return resources.get(`${url}\0${kind}`) ?? { copy: null, error: null }
  },
  timeOfHeight: async (height) => timeOf(height),
})

const json = (v: unknown): Buffer => Buffer.from(JSON.stringify(v))
const fingerprint = (v: unknown): string =>
  sha256Hex(jcs(JSON.parse(JSON.stringify(v, (_k, x) => (typeof x === 'bigint' ? x.toString() : x))) as never))

describe('what the evaluation of a DID keeps while it reads its presentations', () => {
  test('150 signed presentations of 1 MB are read one at a time', async () => {
    const credential = { type: VTC, credentialSubject: { id: DID, blob: 'x'.repeat(MIB) } }
    const bytes = json(vp({ holder: DID, credentials: [credential], sign }))
    const resources = new Map<string, { copy: FetchedCopy | null; error: InForce['error'] }>()
    resources.set(`${DOCUMENT}\0DID_DOCUMENT`, { copy: documentCopy(150), error: null })
    for (let i = 0; i < 150; i++)
      resources.set(`${endpoint(i)}\0LINKED_VP`, { copy: copy(endpoint(i), 'LINKED_VP', bytes, 2), error: null })

    gc()
    const before = process.memoryUsage().heapUsed
    let peak = before
    const reader = readerOf(resources, () => {
      gc()
      peak = Math.max(peak, process.memoryUsage().heapUsed)
    })
    const { evaluation } = await evaluateDid(DID, reader)
    expect(peak - before).toBeLessThan(40 * MIB)

    expect(evaluation.presentations).toHaveLength(150)
    expect(evaluation.presentations.every((p) => p.signatureValid)).toBe(true)
    expect(evaluation.credentials).toHaveLength(1)
    expect(evaluation.credentials[0].presentations).toEqual(Array.from({ length: 150 }, (_, i) => i))
  }, 60_000)

  test('presentations of every kind give the evaluation they gave before they were read one at a time', async () => {
    const issued = (id: string, extra: Record<string, unknown> = {}) =>
      vtc({ id, issuer: DID, schemaUrl: 'https://e.example/jsc.json', sign, ...extra })
    const a = issued('urn:uuid:a', { claims: { n: 1 } })
    const early = issued('urn:uuid:early', { validFrom: '2999-01-01T00:00:00Z' })
    const late = issued('urn:uuid:late', { validFrom: '2026-06-01T00:00:00Z' })
    const d = issued('urn:uuid:d', { claims: { n: 4 } })
    const container = { type: ['Other'], id: 'urn:uuid:other' }
    const present = (i: number, credentials: unknown[], height: number, signWith = sign) =>
      copy(endpoint(i), 'LINKED_VP', json(vp({ holder: DID, credentials, sign: signWith })), height)
    const resources = new Map<string, { copy: FetchedCopy | null; error: InForce['error'] }>()
    resources.set(`${DOCUMENT}\0DID_DOCUMENT`, { copy: documentCopy(7), error: null })
    const set = (i: number, c: FetchedCopy | null, error: InForce['error'] = null) =>
      resources.set(`${endpoint(i)}\0LINKED_VP`, { copy: c, error })
    set(0, present(0, [a, early, 'opaque', container, late], 1))
    set(1, present(1, [a, d], 2))
    set(2, present(2, [d], 2, { ...sign, key: other }))
    set(3, copy(endpoint(3), 'LINKED_VP', Buffer.from('not json'), 2))
    set(4, null, 'TIMEOUT')
    set(5, present(5, [early], 3))
    set(6, present(6, [late, a], 5))
    const first = await evaluateDid(DID, readerOf(resources))
    const again = await evaluateDid(DID, readerOf(resources), first.evaluation)
    expect(first.evaluation.credentials.map((c) => c.id)).toEqual([
      'urn:uuid:a',
      null,
      'urn:uuid:other',
      'urn:uuid:late',
      'urn:uuid:d',
    ])
    expect(fingerprint(first)).toBe('9b97ca018364fd02153a0015a0be53d251939ef5a7ab1bdf559d1d2dd0dc4c08')
    expect(fingerprint(again)).toBe('b6f47fc9f0e4cfcd3496921c6aa55161bc856dee289d2453d3cb683a2afae144')
    expect(again.changed).toBe(false)
  })
})

describe('whether two evaluations are the same', () => {
  const evaluation = (credentials: number, size: number, tail = 'x'): DidEvaluation => {
    const blob = 'x'.repeat(size)
    return {
      did: DID,
      method: 'WEB',
      didDocument: { url: DOCUMENT, fetchedHeight: 1, sha256: null, error: null },
      services: [],
      presentations: [],
      credentials: Array.from({ length: credentials }, (_, i) => ({
        identity: `i${i}`,
        format: 'W3C_VTC' as const,
        id: null,
        issuerDid: null,
        subjectId: null,
        vtjscUrl: null,
        validFrom: null,
        validUntil: null,
        validFromNs: 5n,
        validUntilNs: null,
        validFromRest: false,
        validUntilRest: false,
        datesValid: true,
        claims: { blob },
        document: { blob, tail: i === credentials - 1 ? tail : 'x' },
        digestSri: 'sha384-',
        digestSha384: null,
        digestSha512: null,
        presentations: [0],
        proof: null,
        vtjscSchemaId: null,
        unlisted: null,
      })),
    }
  }

  test('credentials of 1 MB each are compared one at a time, however many there are', () => {
    expect(sameEvaluation(evaluation(300, MIB), evaluation(300, MIB))).toBe(true)
    expect(sameEvaluation(evaluation(300, MIB), evaluation(300, MIB, 'y'))).toBe(false)
    expect(sameEvaluation(evaluation(300, MIB), evaluation(299, MIB))).toBe(false)
  })
})
