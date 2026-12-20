import { Buffer } from 'node:buffer'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { sha256Hex } from '../../../src/resolver/material/canonical'
import { vtjscRecord } from '../../../src/resolver/material/evaluate'
import { blockFetcher, type MaterialStore, reevaluate, storeReader } from '../../../src/resolver/material/store'
import type { FetchRecord } from '../../../src/resolver/material/types'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { party, publishParty, publishVtjsc, selfVtc } from './party'
import { didDocument } from './signer'
import { World } from './world'

const SERVICE = 'vpr-schemas-service-vtc-vp'

// The behaviour every MaterialStore has, whatever it keeps the rows in
export function storeContract(name: string, open: () => Promise<{ store: MaterialStore; close(): Promise<void> }>) {
  describe(`material store: ${name}`, () => {
    let world: World
    let store: MaterialStore
    let close: () => Promise<void>
    beforeEach(async () => {
      world = await World.start()
      ;({ store, close } = await open())
    })
    afterEach(async () => {
      await closeServers()
      await close()
    })

    const ok = (url: string, height: number, body: string): FetchRecord => ({
      ok: true,
      url,
      kind: 'LINKED_VP',
      height,
      finalUrl: url,
      contentType: 'application/json',
      bytes: Buffer.from(body),
      sha256: sha256Hex(Buffer.from(body)),
    })
    const fail = (url: string, height: number): FetchRecord => ({
      ok: false,
      url,
      kind: 'LINKED_VP',
      height,
      error: 'UNREACHABLE',
    })

    async function block(height: number, dids: string[], urls: string[] = []) {
      const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
      await Promise.all(dids.map((d) => f.fetchDid(d)))
      if (urls.length > 0) await f.fetchVtjscs(urls)
      await store.saveFetches(f.records())
      const reader = storeReader(store, height)
      const out = []
      for (const did of dids) out.push(await reevaluate(store, reader, did, height))
      return out
    }

    function scenario(validUntil = '2030-01-01T00:00:00Z') {
      const eco = party(world, 'e.example')
      const a = party(world, 'a.example')
      const jsc = publishVtjsc(world, eco, '/jsc.json')
      world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
      const service = selfVtc(world, a, { id: 'urn:uuid:service', schemaUrl: jsc, claims: { name: 'A' }, validUntil })
      publishParty(world, a, [{ fragment: SERVICE, path: '/vp.json', credentials: [service] }], {
        services: [{ fragment: 'chat', type: 'DIDCommMessaging', endpoint: 'https://a.example/chat' }],
      })
      return { eco, a, jsc }
    }

    test('the state of a URL: the latest copy, failures since it, nothing before the first fetch', async () => {
      const url = 'https://a.example/x.json'
      await store.saveFetches([ok(url, 2, '{"v":1}'), fail(url, 4), fail(url, 6), ok(url, 9, '{"v":2}')])
      expect(await store.resourceStateAt(url, 1)).toEqual({ copy: null, failuresSince: 0, lastError: null })
      expect((await store.resourceStateAt(url, 2)).copy?.bytes.toString()).toBe('{"v":1}')
      expect(await store.resourceStateAt(url, 3)).toMatchObject({ failuresSince: 0 })
      expect(await store.resourceStateAt(url, 4)).toMatchObject({ failuresSince: 1, lastError: 'UNREACHABLE' })
      const two = await store.resourceStateAt(url, 8)
      expect(two).toMatchObject({ failuresSince: 2, lastError: 'UNREACHABLE' })
      expect(two.copy).toMatchObject({ height: 2, kind: 'LINKED_VP', contentType: 'application/json', finalUrl: url })
      const last = await store.resourceStateAt(url, 99)
      expect(last).toMatchObject({ failuresSince: 0, lastError: null })
      expect(last.copy).toMatchObject({ height: 9, sha256: sha256Hex(Buffer.from('{"v":2}')) })
    })

    test('the same bytes at two blocks are two fetches; a second fetch of a URL at a block is refused', async () => {
      const url = 'https://a.example/y.json'
      await store.saveFetches([ok(url, 1, 'same'), ok(url, 5, 'same')])
      expect((await store.resourceStateAt(url, 5)).copy?.height).toBe(5)
      await expect(store.saveFetches([fail(url, 5)])).rejects.toThrow()
    })

    test('an evaluation reads back as it was saved, at the blocks it is in force', async () => {
      const { a } = scenario()
      const [first] = await block(7, [a.did])
      expect(first.changed).toBe(true)
      expect(await store.evaluationAt(a.did, 6)).toBeNull()
      expect(await store.evaluationAt(a.did, 7)).toEqual(first.evaluation)
      expect(await store.evaluationAt(a.did, 50)).toEqual(first.evaluation)
      expect(first.evaluation.credentials[0].validUntilNs).toBe(1893456000000000000n)
      expect(first.evaluation.credentials[0].proof?.used).toHaveLength(1)
    })

    test('an unchanged evaluation is not written again; a changed one is a new version in force from its block', async () => {
      const { a } = scenario()
      const [first] = await block(3, [a.did])
      const same = await reevaluate(store, storeReader(store, 4), a.did, 4)
      expect(same.changed).toBe(false)
      expect(await store.evaluationAt(a.did, 4)).toEqual(first.evaluation)
      world.setDid('a.example', didDocument({ did: a.did, keys: [{ fragment: 'key-1', key: a.key }], services: [] }))
      const [next] = await block(8, [a.did])
      expect(next.changed).toBe(true)
      expect(await store.evaluationAt(a.did, 7)).toEqual(first.evaluation)
      expect(await store.evaluationAt(a.did, 8)).toEqual(next.evaluation)
      expect((await store.evaluationAt(a.did, 8))?.presentations).toEqual([])
    })

    test('a credential valid until a time beyond int8 nanoseconds is kept exactly', async () => {
      const { a } = scenario('9999-12-31T23:59:59Z')
      await block(2, [a.did])
      const ev = await store.evaluationAt(a.did, 2)
      expect(ev?.credentials[0].validUntilNs).toBe(253402300799000000000n)
      expect(ev?.credentials[0].validUntil).toBe('9999-12-31T23:59:59Z')
    })

    test('an evaluation with no document in force, and one of another method', async () => {
      const [gone] = await block(1, [world.did('b.example')])
      expect(gone.evaluation.didDocument.error).toBe('UNREACHABLE')
      expect(await store.evaluationAt(world.did('b.example'), 1)).toEqual(gone.evaluation)
      const [other] = await block(1, ['did:example:123'])
      expect(await store.evaluationAt('did:example:123', 1)).toEqual(other.evaluation)
      expect(other.evaluation.method).toBe('UNSUPPORTED')
    })

    test('a VTJSC record is a version in force from the block of its fetch', async () => {
      const { eco, jsc } = scenario()
      await block(5, [eco.did], [jsc])
      const rec = await vtjscRecord(jsc, storeReader(store, 5), 'vna-test')
      expect(rec.resolves).toBe(true)
      expect(await store.vtjscRecordAt(jsc, 4)).toBeNull()
      await store.saveVtjscRecord(5, rec)
      expect(await store.vtjscRecordAt(jsc, 5)).toEqual(rec)
      const later = { ...rec, vprRef: 'vpr:verana:vna-test:cs:9', vprSchemaId: 9 }
      await store.saveVtjscRecord(8, later)
      expect(await store.vtjscRecordAt(jsc, 7)).toEqual(rec)
      expect(await store.vtjscRecordAt(jsc, 8)).toEqual(later)
    })
  })
}
