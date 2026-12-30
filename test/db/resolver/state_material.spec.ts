import { Buffer } from 'node:buffer'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { DidMaterial, VtjscRow } from '../../../src/resolver/eval/types'
import { didKeysOf, SqlStateReader } from '../../../src/resolver/state'
import { sriOracle } from '../../helper/resolver/signer'
import { applyMigrations, openEmptyDb } from '../core/harness'

// The material the resolver stores, read back at a block: the version in force, keys from the stored DID Document,
// presentations with the credentials they carry, and the reads of one turn going to one statement

const DID = 'did:web:a.test'
const DOC_ONE = {
  id: DID,
  verificationMethod: [
    { id: `${DID}#k1`, type: 'Multikey', controller: DID, publicKeyMultibase: 'z6MkOne' },
    { id: '#k2', type: 'JsonWebKey2020', controller: DID, publicKeyJwk: { kty: 'OKP', crv: 'Ed25519', x: 'abc' } },
  ],
  assertionMethod: [
    `${DID}#k1`,
    { id: `${DID}#k3`, type: 'Multikey', controller: DID, publicKeyMultibase: 'z6MkThree' },
  ],
}
// what the re-evaluation fixed for a record that no `vtjscs` lists
const UNLISTED = {
  schemaId: '4',
  ecosystemId: '1',
  ecsKind: null,
  public: true,
  schema: { code: null, rule: null, unknown: false },
  conformance: { code: 'CREDENTIAL_NOT_CONFORMANT', rule: 'TR-3', unknown: false },
  vtjscSigner: { code: null, rule: null, unknown: false },
}
// the stored verification methods, with their dates, and the identity of a credential and of a disregarded one
const ISSUER_KEYS = [
  {
    verificationMethod: 'did:web:i.test#k',
    digestSri: 'sha384-issuer',
    expires: '2030-01-01T00:00:00Z',
    revoked: null,
  },
]
const VP_KEYS = [
  { verificationMethod: `${DID}#k1`, digestSri: 'sha384-vp', expires: null, revoked: '2030-01-01T00:00:00Z' },
]
const SRI_1 = `sha384-${'a'.repeat(64)}`
const SRI_2 = `sha384-${'b'.repeat(64)}`
const SRI_9 = `sha384-${'c'.repeat(64)}`
const DOC_TWO = { id: DID, verificationMethod: [{ id: `${DID}#k1`, type: 'Multikey', publicKeyMultibase: 'z6MkNew' }] }
const FOREIGN = {
  id: 'did:web:other.test',
  verificationMethod: [{ id: 'did:web:other.test#k', publicKeyMultibase: 'zX' }],
}

let t: Awaited<ReturnType<typeof openEmptyDb>>
const at = (height: number, head = false) => new SqlStateReader(t.db, { height, timeNs: BigInt(height), head })

async function blob(name: string, body: unknown, height: number): Promise<number> {
  const bytes = Buffer.from(JSON.stringify(body))
  const sha = `sha-${name}`
  await t.db('resolver_blob').insert({ sha256: sha, bytes, size: bytes.length })
  const [row] = await t
    .db('resolver_artifact')
    .insert({ url: `https://${name}`, kind: 'DID_DOCUMENT', fetched_height: String(height), blob_sha256: sha })
    .returning('id')
  return Number((row as { id: string }).id)
}

beforeAll(async () => {
  t = await openEmptyDb()
  await applyMigrations(t.db)
  const one = await blob('one', DOC_ONE, 10)
  const two = await blob('two', DOC_TWO, 20)
  const foreign = await blob('foreign', FOREIGN, 30)
  await t.db('did_evaluation_v').insert([
    {
      did: DID,
      valid_from: '10',
      valid_to: '20',
      did_document_fetched_height: '10',
      did_document_artifact_id: String(one),
      services: JSON.stringify([
        {
          id: `${DID}#svc`,
          type: 'did-communication',
          serviceEndpoint: 'https://a.test/didcomm',
          priority: 0,
          recipientKeys: [`${DID}#k1`],
          accept: ['didcomm/v2'],
        },
      ]),
    },
    {
      did: DID,
      valid_from: '20',
      valid_to: null,
      did_document_fetched_height: '20',
      did_document_artifact_id: String(two),
      did_document_error: 'TIMEOUT',
      services: '[]',
    },
    { did: 'did:web:gone.test', valid_from: '10', valid_to: null, did_document_error: 'UNREACHABLE', services: '[]' },
    {
      did: 'did:web:liar.test',
      valid_from: '10',
      valid_to: null,
      did_document_fetched_height: '10',
      did_document_artifact_id: String(foreign),
      services: '[]',
    },
  ])
  await t.db('did_linked_vp').insert([
    {
      did: DID,
      eval_from: '10',
      ord: 0,
      service_id: `${DID}#vpr-schemas-1-vtc-vp`,
      endpoint: 'https://a.test/vp1',
      fetched: true,
      signature_valid: true,
      detail: JSON.stringify({
        fetchedAtBlock: 10,
        fetchedAtTime: '1000',
        credentialIds: ['urn:c:1'],
        notYetValid: [{ id: 'urn:c:9', digestSri: SRI_9, validFromNs: '7', vtjscUrl: 'https://a.test/js9' }],
        proofKeys: VP_KEYS,
      }),
    },
    {
      did: DID,
      eval_from: '10',
      ord: 1,
      service_id: `${DID}#vpr-schemas-2-vtc-vp`,
      endpoint: 'https://a.test/vp2',
      fetched: false,
      error: 'TIMEOUT',
    },
    {
      did: DID,
      eval_from: '20',
      ord: 0,
      service_id: `${DID}#vpr-schemas-1-vtc-vp`,
      endpoint: 'https://a.test/vp1',
      fetched: true,
      signature_valid: false,
      detail: JSON.stringify({ credentialIds: ['urn:c:1'], proofKeys: null }),
    },
  ])
  await t.db('did_credential').insert([
    {
      did: DID,
      eval_from: '10',
      ord: 0,
      identity_sha256: 'id-1',
      credential_id: 'urn:c:1',
      format: 'W3C_VTC',
      issuer_did: 'did:web:i.test',
      subject_id: DID,
      vtjsc_url: 'https://i.test/s.json',
      valid_from_ns: '5',
      valid_until_ns: '9223372036854775807',
      vtjsc_schema_id: '4',
      unlisted: JSON.stringify(UNLISTED),
      detail: JSON.stringify({
        datesValid: true,
        digestSri: SRI_1,
        validFromNs: '5',
        validUntilNs: '317336745600000000000',
      }),
      claims: JSON.stringify({ name: 'A' }),
      digest_sha384: 'x384',
      digest_sha512: 'x512',
      linked_vp_ords: '{0,1}',
      proof_valid: true,
      proof_method: 'did:web:i.test#k',
      proof_key: 'sha384-issuer',
      proof_keys: JSON.stringify(ISSUER_KEYS),
    },
    {
      did: DID,
      eval_from: '10',
      ord: 1,
      identity_sha256: 'id-2',
      credential_id: null,
      format: 'OTHER',
      issuer_did: null,
      subject_id: null,
      vtjsc_url: null,
      claims: null,
      linked_vp_ords: '{1}',
      detail: JSON.stringify({ digestSri: SRI_2 }),
    },
    {
      did: DID,
      eval_from: '20',
      ord: 0,
      identity_sha256: 'id-1',
      format: 'W3C_VTC',
      issuer_did: 'did:web:i.test',
      claims: '{}',
      linked_vp_ords: '{0}',
      proof_valid: false,
      proof_error: 'DID_DOCUMENT_NOT_FETCHED',
      proof_method: null,
      proof_key: null,
    },
  ])
  await t.db('vtjsc_record_v').insert([
    {
      url: 'https://i.test/s.json',
      valid_from: '10',
      valid_to: '25',
      resolves: true,
      vpr_ref: 'vpr:verana:1:cs:4',
      vpr_schema_id: '4',
      listed_from: JSON.stringify({ '1': 12 }),
      digest_sri: 'sha384-a',
      signer_did: 'did:web:e.test',
      proof_valid: true,
      proof_method: 'did:web:e.test#k',
      proof_key: 'sha384-eco',
    },
    { url: 'https://i.test/s.json', valid_from: '25', valid_to: null, resolves: false },
  ])
}, 120_000)

afterAll(async () => {
  await t?.close()
})

describe('DID Documents', () => {
  test('keys are the verification methods listed under assertionMethod, with id and digest (L5959)', () => {
    expect(didKeysOf(JSON.stringify(DOC_ONE), DID)).toEqual([
      { id: `${DID}#k1`, digestSri: sriOracle(DOC_ONE.verificationMethod[0]), expires: null, revoked: null },
      { id: `${DID}#k3`, digestSri: sriOracle(DOC_ONE.assertionMethod[1]), expires: null, revoked: null },
    ])
  })

  test('bytes that are not a document of the DID list no keys', () => {
    expect(didKeysOf('not json', DID)).toBeNull()
    expect(didKeysOf(JSON.stringify(FOREIGN), DID)).toBeNull()
    expect(didKeysOf(Buffer.from([0xff, 0xfe]), DID)).toBeNull()
    expect(didKeysOf('[]', DID)).toBeNull()
  })
})

const material = async (did: string, h: number): Promise<DidMaterial | null> => at(h).material(did)

describe('own evaluations in force at a block', () => {
  test('nothing before the first version', async () => {
    expect(await material(DID, 9)).toBeNull()
    expect(await material('did:web:unknown.test', 100)).toBeNull()
  })

  test('the first version: document, services with every member, presentations and the credentials each carries', async () => {
    const m = (await material(DID, 19)) as DidMaterial
    expect(m.didDocumentFetchedAtBlock).toBe(10)
    expect(m.didDocumentError).toBeNull()
    expect(m.keys.map((k) => k.id)).toEqual([`${DID}#k1`, `${DID}#k3`])
    expect(m.services).toEqual([
      {
        id: `${DID}#svc`,
        type: 'did-communication',
        serviceEndpoint: 'https://a.test/didcomm',
        priority: 0,
        recipientKeys: [`${DID}#k1`],
        accept: ['didcomm/v2'],
      },
    ])
    expect(m.presentations).toEqual([
      {
        serviceId: `${DID}#vpr-schemas-1-vtc-vp`,
        endpoint: 'https://a.test/vp1',
        fetched: true,
        fetchedAtBlock: 10,
        fetchedAtTime: 1000n,
        signatureValid: true,
        error: null,
        credentialKeys: ['id-1'],
        credentialIds: ['urn:c:1'],
        notYetValid: [{ id: 'urn:c:9', digestSri: SRI_9, validFrom: 7n, vtjscUrl: 'https://a.test/js9' }],
        proofKeys: VP_KEYS,
      },
      {
        serviceId: `${DID}#vpr-schemas-2-vtc-vp`,
        endpoint: 'https://a.test/vp2',
        fetched: false,
        fetchedAtBlock: null,
        fetchedAtTime: null,
        signatureValid: null,
        error: 'TIMEOUT',
        credentialKeys: ['id-1', 'id-2'],
        credentialIds: [],
        notYetValid: [],
        proofKeys: null,
      },
    ])
    expect(m.credentials).toEqual([
      {
        key: 'id-1',
        digestSri: SRI_1,
        id: 'urn:c:1',
        container: 'W3C_VTC',
        issuerDid: 'did:web:i.test',
        subjectId: DID,
        vtjscUrl: 'https://i.test/s.json',
        validFrom: BigInt(5),
        validUntil: BigInt('317336745600000000000'),
        datesValid: true,
        validUntilRest: false,
        claims: { name: 'A' },
        digests: { sha384: 'x384', sha512: 'x512' },
        document: null,
        proof: {
          ok: true,
          error: null,
          verificationMethod: 'did:web:i.test#k',
          digestSri: 'sha384-issuer',
          keys: ISSUER_KEYS,
        },
        vtjscSchemaId: '4',
        unlisted: UNLISTED,
      },
      {
        key: 'id-2',
        digestSri: SRI_2,
        id: null,
        container: 'OTHER',
        issuerDid: null,
        subjectId: null,
        vtjscUrl: null,
        validFrom: null,
        validUntil: null,
        datesValid: true,
        validUntilRest: false,
        claims: {},
        digests: null,
        document: null,
        proof: { ok: null, error: null, verificationMethod: null, digestSri: null },
        vtjscSchemaId: null,
        unlisted: null,
      },
    ])
  })

  test('the block a version starts at reads it, the block before reads the one it replaced', async () => {
    expect(((await material(DID, 19)) as DidMaterial).didDocumentFetchedAtBlock).toBe(10)
    const m = (await material(DID, 20)) as DidMaterial
    expect(m.didDocumentFetchedAtBlock).toBe(20)
    expect(m.didDocumentError).toBe('TIMEOUT')
    expect(m.keys).toEqual([])
    expect(m.presentations.map((p) => [p.signatureValid, p.credentialKeys, p.credentialIds, p.proofKeys])).toEqual([
      [false, ['id-1'], ['urn:c:1'], null],
    ])
    expect(m.credentials[0].proof).toMatchObject({ ok: false, error: 'DID_DOCUMENT_NOT_FETCHED' })
    expect(await material(DID, 500)).toEqual(m)
  })

  test('the current-version shortcut of the head gives the same answer as the range', async () => {
    expect(await at(500, true).material(DID)).toEqual(await material(DID, 500))
  })

  test('a document that was never fetched, and a stored document of another DID', async () => {
    const gone = (await material('did:web:gone.test', 50)) as DidMaterial
    expect(gone.didDocumentFetchedAtBlock).toBeNull()
    expect(gone.didDocumentError).toBe('UNREACHABLE')
    expect(gone.keys).toEqual([])
    expect(((await material('did:web:liar.test', 50)) as DidMaterial).keys).toEqual([])
  })

  test('VTJSC records: the record in force at the block', async () => {
    const want: VtjscRow = {
      url: 'https://i.test/s.json',
      resolves: true,
      vprRef: 'vpr:verana:1:cs:4',
      digestSri: 'sha384-a',
      signerDid: 'did:web:e.test',
      vprSchemaId: '4',
      listedFrom: { '1': 12 },
      proof: { ok: true, error: null, verificationMethod: 'did:web:e.test#k', digestSri: 'sha384-eco' },
    }
    expect(await at(9).vtjsc(want.url)).toBeNull()
    expect(await at(24).vtjsc(want.url)).toEqual(want)
    expect(await at(25).vtjsc(want.url)).toEqual({
      url: want.url,
      resolves: false,
      vprRef: null,
      digestSri: null,
      signerDid: null,
      vprSchemaId: null,
      listedFrom: {},
      proof: { ok: null, error: null, verificationMethod: null, digestSri: null },
    })
  })
})

describe('batching', () => {
  test('reads of one turn are one statement, each answered with its own row', async () => {
    const statements: string[] = []
    const listener = (q: { sql: string }) => statements.push(q.sql)
    t.db.on('query', listener)
    try {
      const reader = at(19)
      const dids = [DID, 'did:web:gone.test', 'did:web:liar.test', 'did:web:unknown.test']
      const out = await Promise.all([...dids, DID].map((d) => reader.material(d)))
      expect(out.map((m) => m?.did ?? null)).toEqual([DID, 'did:web:gone.test', 'did:web:liar.test', null, DID])
      const reads = statements.filter((s) => /did_evaluation_v|did_linked_vp|did_credential/.test(s))
      expect(reads).toHaveLength(3)
      statements.length = 0
      await Promise.all(['https://i.test/s.json', 'https://i.test/none'].map((u) => reader.vtjsc(u)))
      expect(statements.filter((s) => /vtjsc_record_v/.test(s))).toHaveLength(1)
    } finally {
      t.db.off('query', listener)
    }
  })
})
