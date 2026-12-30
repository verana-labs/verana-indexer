import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { DbMaterialStore } from '../../../src/resolver/material/db_store'
import { evaluateDid, reverseIndexRows } from '../../../src/resolver/material/evaluate'
import { blockFetcher, storeReader } from '../../../src/resolver/material/store'
import { party, publishParty, publishVtjsc, selfVtc } from '../../helper/resolver/party'
import { sriOracle } from '../../helper/resolver/signer'
import { storeContract } from '../../helper/resolver/store_contract'
import { World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

storeContract('database', async () => {
  const t = await openTestDb()
  return { store: new DbMaterialStore(t.db), close: () => t.close() }
})

describe('material store: reverse indexes', () => {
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

  async function stored(height: number) {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const vtc = selfVtc(world, a, { schemaUrl: jsc })
    const doc = publishParty(world, a, [
      { fragment: 'vpr-schemas-service-vtc-vp', path: '/vp.json', credentials: [vtc] },
    ]) as { verificationMethod: unknown[] }
    const store = new DbMaterialStore(t.db)
    const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(a.did)
    await store.saveFetches(f.records())
    const { evaluation } = await evaluateDid(a.did, storeReader(store, height))
    await store.saveEvaluation(height, evaluation)
    return { store, a, jsc, evaluation, doc }
  }

  test('digests, VTJSC URLs and issuers of an evaluation are indexed by its version', async () => {
    const { a, jsc, evaluation } = await stored(4)
    const want = reverseIndexRows(evaluation)
    const digests = await t.db('resolver_digest_did').where({ did: a.did, eval_from: '4' }).orderBy('algorithm')
    expect(digests.map((r) => [r.algorithm, r.digest])).toEqual(
      want.digests.map((d) => [d.algorithm, d.digest]).sort((x, y) => (x[0] < y[0] ? -1 : 1))
    )
    expect(digests[0].digest).toMatch(/^[A-Za-z0-9+/]+={0,2}$/)
    expect((await t.db('resolver_vtjsc_did').where({ did: a.did })).map((r) => r.url)).toEqual([jsc])
    expect((await t.db('resolver_issuer_did').where({ did: a.did })).map((r) => r.issuer_did)).toEqual([a.did])
  })

  test('the credentials a DID presents itself are indexed by their VTJSC URL, rewritten with the version', async () => {
    const { store, a, jsc, evaluation } = await stored(4)
    const rows = () => t.db('resolver_presented_vtjsc').where({ did: a.did }).select('url', 'eval_from')
    expect(await rows()).toEqual([{ url: jsc, eval_from: '4' }])
    await store.saveEvaluation(4, evaluation)
    expect(await rows()).toEqual([{ url: jsc, eval_from: '4' }])
    const elsewhere = {
      ...evaluation,
      presentations: evaluation.presentations.map((p) => ({ ...p, serviceId: `${a.did}#other-vtc-vp` })),
    }
    await store.saveEvaluation(5, elsewhere)
    expect(await rows()).toEqual([{ url: jsc, eval_from: '4' }])
  })

  test('the columns of a stored credential and presentation carry what the readers query', async () => {
    const { a, doc } = await stored(4)
    const [cred] = await t.db('did_credential').where({ did: a.did })
    expect(cred).toMatchObject({
      eval_from: '4',
      ord: 0,
      format: 'W3C_VTC',
      issuer_did: a.did,
      subject_id: a.did,
      proof_valid: true,
      proof_error: null,
      proof_method: `${a.did}#key-1`,
      linked_vp_ords: [0],
    })
    expect(cred.proof_key).toBe(sriOracle(doc.verificationMethod[0]))
    const [vp] = await t.db('did_linked_vp').where({ did: a.did })
    expect(vp).toMatchObject({ fetched: true, signature_valid: true, error: null })
    expect(vp.artifact_id).not.toBeNull()
    const [version] = await t.db('did_evaluation_v').where({ did: a.did })
    expect(version).toMatchObject({ valid_from: '4', valid_to: null, did_document_fetched_height: '4' })
    expect(version.did_document_artifact_id).not.toBeNull()
  })

  test('what the evaluation stores beyond the material reads back: the fetch of a presentation, the dates, the schema, the unlisted outcome', async () => {
    const { store, a, evaluation } = await stored(4)
    const outcome = {
      schemaId: '7',
      ecosystemId: '3',
      ecsKind: 'SERVICE',
      public: true,
      schema: { code: null, rule: null, unknown: false },
      conformance: { code: 'CREDENTIAL_NOT_CONFORMANT', rule: 'TR-3', unknown: false },
      vtjscSigner: { code: null, rule: null, unknown: false },
      vtjscKeys: [{ verificationMethod: 'did:web:a#k', digestSri: 'sha384-k', expires: null, revoked: null }],
    }
    const keys = [
      { verificationMethod: 'did:web:a#k', digestSri: 'sha384-k', expires: '2030-01-01T00:00:00Z', revoked: null },
    ]
    const changed = {
      ...evaluation,
      presentations: evaluation.presentations.map((p) => ({
        ...p,
        proofKeys: keys,
        notYetValid: [{ id: null, digestSri: 'sha384-late', validFromNs: 7n, vtjscUrl: 'https://a.test/late.json' }],
      })),
      credentials: evaluation.credentials.map((c) => ({
        ...c,
        digestSri: 'sha384-held',
        datesValid: false,
        validFromNs: null,
        validUntilNs: 317336745600n * 1_000_000_000n,
        vtjscSchemaId: 7,
        unlisted: outcome,
      })),
    }
    await store.saveEvaluation(8, changed)
    const back = await store.evaluationAt(a.did, 8)
    expect(back?.presentations.map((p) => [p.fetchedAtBlock, p.fetchedAtTime])).toEqual(
      evaluation.presentations.map((p) => [p.fetchedAtBlock, p.fetchedAtTime])
    )
    expect(back?.presentations[0].fetchedAtBlock).toBe(4)
    expect(typeof back?.presentations[0].fetchedAtTime).not.toBe('undefined')
    expect(back?.credentials[0]).toMatchObject({
      datesValid: false,
      validUntilNs: 317336745600n * 1_000_000_000n,
      vtjscSchemaId: 7,
      digestSri: 'sha384-held',
      unlisted: outcome,
    })
    expect(back?.presentations[0]).toMatchObject({
      proofKeys: keys,
      notYetValid: [{ id: null, digestSri: 'sha384-late', validFromNs: 7n, vtjscUrl: 'https://a.test/late.json' }],
    })
    const [vp] = await t.db('did_linked_vp').where({ did: a.did, eval_from: '8', ord: 0 })
    expect(vp.detail.proofKeys).toEqual(keys)
    const [row] = await t.db('did_credential').where({ did: a.did, eval_from: '8' })
    // the column is clamped to int8, the detail holds the exact value
    expect(row).toMatchObject({ vtjsc_schema_id: '7', unlisted: outcome, valid_until_ns: '9223372036854775807' })
    await store.saveEvaluation(9, evaluation)
    expect((await store.evaluationAt(a.did, 9))?.credentials[0]).toMatchObject({
      datesValid: true,
      vtjscSchemaId: null,
      unlisted: null,
    })
  })

  test('a date before the year 1678 does not overflow the column: it is clamped, the detail holds the exact value', async () => {
    const { store, a, evaluation } = await stored(4)
    // 0000-01-01T00:00:00Z, a valid date-time that is below int8 in nanoseconds
    const exact = -62167219200n * 1_000_000_000n
    await store.saveEvaluation(8, {
      ...evaluation,
      credentials: evaluation.credentials.map((c) => ({ ...c, validFromNs: exact })),
    })
    expect((await store.evaluationAt(a.did, 8))?.credentials[0]).toMatchObject({ validFromNs: exact })
    const [row] = await t.db('did_credential').where({ did: a.did, eval_from: '8' })
    expect(row).toMatchObject({ valid_from_ns: '-9223372036854775808' })
  })

  test('a VTJSC record keeps the block it was listed from, per ecosystem', async () => {
    const store = new DbMaterialStore(t.db)
    const record = {
      url: 'https://v/x.json',
      fetchedHeight: null,
      sha256: null,
      error: null,
      resolves: false,
      signerDid: null,
      vprRef: null,
      vprSchemaId: null,
      listedFrom: { '3': 12, '5': 20 },
      digestSri: null,
      proof: null,
    }
    await store.saveVtjscRecord(20, record)
    expect((await store.vtjscRecordAt(record.url, 25))?.listedFrom).toEqual({ '3': 12, '5': 20 })
    expect((await store.vtjscRecordAt(record.url, 19))?.listedFrom).toBeUndefined()
  })

  test('a version closes at the block of the next one; saving a block again replaces its version', async () => {
    const { store, a, evaluation } = await stored(4)
    await store.saveEvaluation(9, { ...evaluation, services: [] })
    await store.saveEvaluation(9, { ...evaluation, services: [{ id: `${a.did}#x`, type: 'T', serviceEndpoint: 'u' }] })
    const rows = await t.db('did_evaluation_v').where({ did: a.did }).orderBy('valid_from')
    expect(rows.map((r) => [r.valid_from, r.valid_to])).toEqual([
      ['4', '9'],
      ['9', null],
    ])
    expect((await store.evaluationAt(a.did, 9))?.services).toHaveLength(1)
    expect(await t.db('did_credential').where({ did: a.did, eval_from: '9' })).toHaveLength(1)
  })
})
