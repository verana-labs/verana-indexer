import { Buffer } from 'node:buffer'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { sha256Hex } from '../../../src/resolver/material/canonical'
import { DbMaterialStore, STATEMENT_BYTES } from '../../../src/resolver/material/db_store'
import type { CredentialRecord, DidEvaluation, PresentationRecord } from '../../../src/resolver/material/evaluate'
import { blockFetcher, reevaluate, storeReader } from '../../../src/resolver/material/store'
import type { FetchRecord } from '../../../src/resolver/material/types'
import { party, sign } from '../../helper/resolver/party'
import { didDocument, vp } from '../../helper/resolver/signer'
import { World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

const SERVICE = 'vpr-schemas-service-vtc-vp'
const DID = 'did:web:a.example'

const credential = (i: number, over: Partial<CredentialRecord> = {}): CredentialRecord => ({
  identity: `identity-${i}`,
  format: 'W3C_VTC',
  id: null,
  issuerDid: null,
  subjectId: null,
  vtjscUrl: null,
  validFrom: null,
  validUntil: null,
  validFromNs: null,
  validUntilNs: null,
  validFromRest: false,
  validUntilRest: false,
  datesValid: true,
  claims: null,
  document: null,
  digestSri: `sha384-${i}`,
  digestSha384: null,
  digestSha512: null,
  presentations: [],
  proof: null,
  vtjscSchemaId: null,
  unlisted: null,
  ...over,
})

const presentation = (): PresentationRecord => ({
  ord: 0,
  serviceId: `${DID}#${SERVICE}`,
  endpoint: 'https://a.example/vp.json',
  fetched: true,
  error: null,
  signatureValid: true,
  signature: null,
  proofKeys: null,
  artifact: null,
  fetchedAtBlock: 1,
  fetchedAtTime: 1n,
  credentialIds: [],
  credentialIdentities: [],
  notYetValid: [],
})

const evaluation = (credentials: CredentialRecord[], presentations: PresentationRecord[] = []): DidEvaluation => ({
  did: DID,
  method: 'WEB',
  didDocument: { url: 'https://a.example/.well-known/did.json', fetchedHeight: null, sha256: null, error: null },
  services: [],
  presentations,
  credentials,
})

const many = (n: number, make: (i: number) => Partial<CredentialRecord>): CredentialRecord[] =>
  Array.from({ length: n }, (_, i) => credential(i, make(i)))

describe('a statement of the material store stays within the bind parameters PostgreSQL allows', () => {
  let t: Awaited<ReturnType<typeof openTestDb>>
  let world: World
  beforeEach(async () => {
    t = await openTestDb()
    world = await World.start()
  })
  afterEach(async () => {
    await closeServers()
    await t.close()
  })

  const count = async (table: string): Promise<number> =>
    Number((await t.db(table).where({ did: DID }).count('* as n').first())?.n)

  test('a DID Document that repeats one endpoint 6,554 times is stored with every entry', async () => {
    const a = party(world, 'a.example')
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: Array.from({ length: 6554 }, () => 'x') }],
      })
    )
    const store = new DbMaterialStore(t.db)
    const f = blockFetcher(store, 3, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(a.did)
    await store.saveFetches(f.records())
    await reevaluate(store, storeReader(store, 3), a.did, 3)
    expect(await t.db('did_linked_vp').where({ did: a.did }).count('* as n').first()).toMatchObject({ n: '6554' })
    expect((await store.evaluationAt(a.did, 3))?.presentations).toHaveLength(6554)
  })

  test('8,192 distinct credentials in one signed presentation are stored with their digests', async () => {
    const a = party(world, 'a.example')
    const credentials = Array.from({ length: 8192 }, (_, n) => ({
      type: ['VerifiableCredential', 'VerifiableTrustCredential'],
      n,
    }))
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp.json') }],
      })
    )
    world.set('a.example', '/vp.json', vp({ holder: a.did, credentials, sign: sign(a) }))
    const store = new DbMaterialStore(t.db)
    const f = blockFetcher(store, 3, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(a.did)
    await store.saveFetches(f.records())
    await reevaluate(store, storeReader(store, 3), a.did, 3)
    const n = async (table: string) => Number((await t.db(table).where({ did: a.did }).count('* as n').first())?.n)
    expect(await n('did_credential')).toBe(8192)
    expect(await n('resolver_digest_did')).toBe(16384)
  })

  test('digests of 16,400 credentials are indexed', async () => {
    const store = new DbMaterialStore(t.db)
    await store.saveEvaluation(1, evaluation(many(16400, (i) => ({ digestSha384: `d${i}` }))))
    expect(await count('resolver_digest_did')).toBe(16400)
  })

  test('21,900 VTJSC URLs are indexed', async () => {
    const store = new DbMaterialStore(t.db)
    await store.saveEvaluation(1, evaluation(many(21900, (i) => ({ vtjscUrl: `https://s.example/${i}` }))))
    expect(await count('resolver_vtjsc_did')).toBe(21900)
  })

  test('21,900 issuers are indexed', async () => {
    const store = new DbMaterialStore(t.db)
    await store.saveEvaluation(1, evaluation(many(21900, (i) => ({ issuerDid: `did:web:i${i}.example` }))))
    expect(await count('resolver_issuer_did')).toBe(21900)
  })

  test('16,400 presented credentials are indexed', async () => {
    const store = new DbMaterialStore(t.db)
    const credentials = many(16400, (i) => ({ vtjscUrl: `https://s.example/${i}`, presentations: [0] }))
    await store.saveEvaluation(1, evaluation(credentials, [presentation()]))
    expect(await count('resolver_presented_vtjsc')).toBe(16400)
  })

  test('600 fetches of 1 MiB are stored with no statement carrying more than the byte chunk', async () => {
    const MIB = 1024 * 1024
    // each body is a window of one zero-filled buffer with a marker, so that they differ and take little memory
    const base = Buffer.alloc(MIB + 600)
    base[1000] = 1
    const records = Array.from({ length: 600 }, (_, i): FetchRecord => {
      const bytes = base.subarray(i, i + MIB)
      return {
        ok: true,
        url: `https://a.example/vp/${i}`,
        kind: 'LINKED_VP',
        height: 3,
        finalUrl: `https://a.example/vp/${i}`,
        contentType: null,
        bytes,
        sha256: sha256Hex(bytes),
      }
    })
    const largest = { bytes: 0, statements: 0 }
    t.db.on('query', (q: { sql: string; bindings?: unknown[] }) => {
      if (!/insert into "resolver_blob"/.test(q.sql)) return
      largest.statements++
      largest.bytes = Math.max(
        largest.bytes,
        (q.bindings ?? []).reduce<number>((n, b) => n + (Buffer.isBuffer(b) ? b.length : 0), 0)
      )
    })
    await new DbMaterialStore(t.db).saveFetches(records, true)
    expect(largest.statements).toBeGreaterThan(1)
    expect(largest.bytes).toBeLessThanOrEqual(STATEMENT_BYTES)
    expect(Number((await t.db('resolver_artifact').count('* as n').first())?.n)).toBe(600)
    expect(Number((await t.db('resolver_blob').count('* as n').first())?.n)).toBe(600)
    const stored = await new DbMaterialStore(t.db).resourceStateAt('https://a.example/vp/599', 'LINKED_VP', 3)
    expect(stored.copy?.bytes.equals(base.subarray(599, 599 + MIB))).toBe(true)
  })
})
