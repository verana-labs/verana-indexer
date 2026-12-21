import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { DbMaterialStore } from '../../../src/resolver/material/db_store'
import { evaluateDid } from '../../../src/resolver/material/evaluate'
import { blockFetcher, storeReader } from '../../../src/resolver/material/store'
import { SqlStateReader } from '../../../src/resolver/state'
import { party, publishVtjsc, selfVtc } from '../../helper/resolver/party'
import { createKey, didDocument, vp } from '../../helper/resolver/signer'
import { World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

// A DID whose only key is a JSON Web Key signs its credential; the reader lists that key under the text the proof stored

describe('state reader: a JWK-keyed DID', () => {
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

  test('the key a proof verified with is still listed in the DID Document read back', async () => {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const key = createKey('p256')
    const vm = `${a.did}#jwk`
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const credential = selfVtc(world, { ...a, key, vm }, { schemaUrl: jsc })
    world.set(
      'a.example',
      '/vp.json',
      vp({ holder: a.did, credentials: [credential], sign: { key, verificationMethod: vm } })
    )
    world.setDid(
      'a.example',
      didDocument({
        did: a.did,
        keys: [{ fragment: 'jwk', key, format: 'JsonWebKey2020' }],
        services: [{ fragment: 'vpr-schemas-service-vtc-vp', endpoint: world.url('a.example', '/vp.json') }],
      })
    )
    const store = new DbMaterialStore(t.db)
    const f = blockFetcher(store, 4, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
    await f.fetchDid(a.did)
    await store.saveFetches(f.records())
    const { evaluation } = await evaluateDid(a.did, storeReader(store, 4))
    await store.saveEvaluation(4, evaluation)
    expect(evaluation.credentials[0].proof?.valid).toBe(true)

    const material = await new SqlStateReader(t.db, { height: 4, timeNs: 4n, head: true }).material(a.did)
    if (!material) throw new Error('no material')
    expect(material.keys).toEqual([{ id: vm, digestSri: expect.stringMatching(/^sha384-[A-Za-z0-9+/]{64}$/) }])
    const proof = material.credentials[0].proof
    expect(proof).toMatchObject({ ok: true, verificationMethod: vm })
    expect(material.keys.some((k) => k.id === proof?.verificationMethod && k.digestSri === proof?.digestSri)).toBe(true)
  })
})
