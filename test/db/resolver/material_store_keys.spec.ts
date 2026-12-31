import { randomBytes } from 'node:crypto'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { DbMaterialStore } from '../../../src/resolver/material/db_store'
import { blockFetcher, reevaluate, storeReader } from '../../../src/resolver/material/store'
import { party, sign } from '../../helper/resolver/party'
import { didDocument, vp } from '../../helper/resolver/signer'
import { World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

const SERVICE = 'vpr-schemas-service-vtc-vp'

// text that does not compress, so that a key made of it is too large for an index row
const random = (n: number): string => randomBytes(n).toString('base64url').slice(0, n)

describe('fetched text of any length is stored and read back whole', () => {
  let t: Awaited<ReturnType<typeof openTestDb>>
  let world: World
  let store: DbMaterialStore
  beforeEach(async () => {
    t = await openTestDb()
    world = await World.start()
    store = new DbMaterialStore(t.db)
  })
  afterEach(async () => {
    await closeServers()
    await t.close()
  })

  async function apply(did: string, height: number) {
    const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(did)
    await store.saveFetches(f.records())
    return reevaluate(store, storeReader(store, height), did, height)
  }

  const withPresentation = (credentials: unknown[]) => {
    const a = party(world, 'a.example')
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: world.url('a.example', '/vp.json') }],
      })
    )
    world.set('a.example', '/vp.json', vp({ holder: a.did, credentials, sign: sign(a) }))
    return a
  }

  const withEndpoint = (url: string) => {
    const a = party(world, 'a.example')
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'key-1', key: a.key }],
        services: [{ fragment: SERVICE, endpoint: url }],
      })
    )
    return a
  }

  test('a presentation endpoint of 3,000 characters that answers 200', async () => {
    const path = `/${random(2970)}`
    const url = world.url('a.example', path)
    world.set('a.example', path, { a: 1 })
    const a = withEndpoint(url)
    await apply(a.did, 5)
    expect((await store.evaluationAt(a.did, 5))?.presentations[0]).toMatchObject({ endpoint: url, fetched: true })
    expect((await store.resourceStateAt(url, 'LINKED_VP', 5)).copy?.url).toBe(url)
  })

  test('a presentation endpoint of 3,000 characters that answers 404', async () => {
    const url = world.url('a.example', `/${random(2970)}`)
    const a = withEndpoint(url)
    await apply(a.did, 5)
    expect((await store.evaluationAt(a.did, 5))?.presentations[0]).toMatchObject({ endpoint: url, fetched: false })
    expect(await store.resourceStateAt(url, 'LINKED_VP', 5)).toMatchObject({ failuresSince: 1 })
  })

  test('a credential schema URL of 3,000 characters', async () => {
    const schema = world.url('e.example', `/${random(2970)}`)
    const a = withPresentation([
      {
        type: ['VerifiableCredential', 'VerifiableTrustCredential'],
        credentialSchema: { id: schema, type: 'JsonSchemaCredential' },
      },
    ])
    await apply(a.did, 5)
    expect((await store.evaluationAt(a.did, 5))?.credentials[0].vtjscUrl).toBe(schema)
    expect((await t.db('resolver_vtjsc_did').where({ did: a.did }).first())?.url).toBe(schema)
    expect((await t.db('resolver_presented_vtjsc').where({ did: a.did }).first())?.url).toBe(schema)
    expect((await t.db('resolver_artifact').where({ url: schema }).first())?.kind).toBe('VTJSC')
  })

  test('an issuer DID of 3,000 characters', async () => {
    const issuer = `did:web:${random(2990)}`
    const a = withPresentation([{ type: ['VerifiableCredential', 'VerifiableTrustCredential'], issuer }])
    await apply(a.did, 5)
    expect((await store.evaluationAt(a.did, 5))?.credentials[0].issuerDid).toBe(issuer)
    expect((await t.db('resolver_issuer_did').where({ did: a.did }).first())?.issuer_did).toBe(issuer)
  })

  describe('a row with a key of 3,000 characters', () => {
    const key = () => `https://x.example/${random(2980)}`

    test('a fetch of a URL', async () => {
      const url = key()
      await t.db('resolver_artifact').insert({ url, kind: 'VTJSC', fetched_height: '1', error: 'UNREACHABLE' })
      expect(await store.resourceStateAt(url, 'VTJSC', 1)).toMatchObject({ failuresSince: 1 })
    })

    test('a VTJSC record', async () => {
      const url = key()
      await t.db('vtjsc_record_v').insert({ url, valid_from: '1', resolves: false })
      expect((await store.vtjscRecordAt(url, 1))?.url).toBe(url)
    })

    test('a VTJSC URL of a DID', async () => {
      const url = key()
      await t.db('resolver_vtjsc_did').insert({ url, did: 'did:web:a.example', eval_from: '1' })
      expect((await t.db('resolver_vtjsc_did').where({ url }).first())?.url).toBe(url)
    })

    test('an issuer of a DID', async () => {
      const issuer = `did:web:${random(2990)}`
      await t.db('resolver_issuer_did').insert({ issuer_did: issuer, did: 'did:web:a.example', eval_from: '1' })
      expect((await t.db('resolver_issuer_did').where({ issuer_did: issuer }).first())?.issuer_did).toBe(issuer)
    })

    test('a presented credential', async () => {
      const url = key()
      await t.db('resolver_presented_vtjsc').insert({ url, did: 'did:web:a.example', eval_from: '1', schema_id: null })
      expect((await t.db('resolver_presented_vtjsc').where({ url }).first())?.url).toBe(url)
    })
  })
})
