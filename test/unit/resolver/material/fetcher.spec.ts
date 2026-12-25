import { Buffer } from 'node:buffer'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { FetchResult } from '../../../../src/resolver/fetch/transport'
import { type FetchFn, MaterialFetcher } from '../../../../src/resolver/material/fetcher'
import { Scheduler } from '../../../../src/resolver/material/scheduler'
import { blockFetcher, storeReader } from '../../../../src/resolver/material/store'
import { EMPTY_STATE, type FetchRecord } from '../../../../src/resolver/material/types'
import { MemoryStore } from '../../../helper/resolver/memory_store'
import { party, publishParty, publishVtjsc, selfVtc } from '../../../helper/resolver/party'
import { World } from '../../../helper/resolver/world'
import { closeServers } from '../fetch/helpers'

let world: World
beforeEach(async () => {
  world = await World.start()
})
afterEach(closeServers)

const settings = (fetch: FetchFn, extra: { concurrency?: number; perHost?: number } = {}) => ({
  fetch,
  concurrency: extra.concurrency ?? 8,
  perHost: extra.perHost ?? 4,
})
const plain = (fetch: FetchFn, o: { concurrency?: number; perHost?: number } = {}) =>
  new MaterialFetcher({ height: 10, state: async () => EMPTY_STATE, ...settings(fetch, o) })
// the smallest body a VTJSC fetch accepts
const jsc = (extra: Record<string, unknown>) => ({ type: ['VerifiableCredential', 'JsonSchemaCredential'], ...extra })
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

// two services whose presentations carry credentials of one VTJSC
function twoServices() {
  const eco = party(world, 'e.example')
  const a = party(world, 'a.example')
  const b = party(world, 'b.example')
  const jsc = publishVtjsc(world, eco, '/jsc.json')
  world.setDid('e.example', { id: eco.did })
  publishParty(
    world,
    a,
    [
      {
        fragment: 'vpr-schemas-service-vtc-vp',
        path: '/vp-service.json',
        credentials: [selfVtc(world, a, { schemaUrl: jsc })],
      },
      {
        fragment: 'vpr-schemas-org-vtc-vp',
        path: '/vp-org.json',
        credentials: [selfVtc(world, a, { id: 'urn:uuid:org', schemaUrl: jsc })],
      },
      { fragment: 'vpr-schemas-x-vtjsc-vp', path: '/vtjsc-vp.json', credentials: [] },
    ],
    { services: [{ fragment: 'chat', type: 'DIDCommMessaging', endpoint: world.url('a.example', '/chat') }] }
  )
  publishParty(world, b, [
    {
      fragment: 'vpr-schemas-service-vtc-vp',
      path: '/vp-service.json',
      credentials: [selfVtc(world, b, { schemaUrl: jsc })],
    },
  ])
  return { eco, a, b, jsc }
}

describe('what one DID fetches', () => {
  test('its document, the presentations it names for credentials, the VTJSCs they reference, nothing else', async () => {
    const { a, jsc } = twoServices()
    const f = plain(world.fetchFn())
    const out = await f.fetchDid(a.did)
    expect(out.status).toBe('FETCHED')
    expect(out.documentUrl).toBe(world.url('a.example', '/.well-known/did.json'))
    expect(out.presentationUrls).toEqual([
      world.url('a.example', '/vp-service.json'),
      world.url('a.example', '/vp-org.json'),
    ])
    expect(out.vtjscUrls).toEqual([jsc])
    expect(world.hitsOf('a.example', '/.well-known/did.json')).toBe(1)
    expect(world.hitsOf('a.example', '/vp-service.json')).toBe(1)
    expect(world.hitsOf('a.example', '/vp-org.json')).toBe(1)
    expect(world.hitsOf('a.example', '/vtjsc-vp.json')).toBe(0)
    expect(world.hitsOf('a.example', '/chat')).toBe(0)
    expect(world.hitsOf('e.example', '/jsc.json')).toBe(1)
    expect(world.totalHits).toBe(4)
    const records = f.records()
    expect(records.map((r) => [r.kind, r.ok])).toEqual(
      expect.arrayContaining([
        ['DID_DOCUMENT', true],
        ['LINKED_VP', true],
        ['VTJSC', true],
      ])
    )
    expect(records).toHaveLength(4)
    expect(records.map((r) => r.url)).toEqual([...records.map((r) => r.url)].sort())
    for (const r of records) expect(r.height).toBe(10)
  })

  test('the VTJSCs of a presentation the controller did not sign are not fetched', async () => {
    const eco = party(world, 'e.example')
    const a = party(world, 'a.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    publishParty(world, a, [
      {
        fragment: 'vpr-schemas-service-vtc-vp',
        path: '/vp.json',
        credentials: [selfVtc(world, a, { schemaUrl: jsc })],
        signer: eco,
      },
    ])
    const out = await plain(world.fetchFn()).fetchDid(a.did)
    expect(out.presentationUrls).toHaveLength(1)
    expect(out.vtjscUrls).toEqual([])
    expect(world.hitsOf('e.example', '/jsc.json')).toBe(0)
  })

  test('the same URL is fetched once per block, whichever DID needs it', async () => {
    const { a, b, jsc } = twoServices()
    const f = plain(world.fetchFn())
    await Promise.all([f.fetchDid(a.did), f.fetchDid(b.did), f.fetchVtjscs([jsc, jsc])])
    expect(world.hitsOf('e.example', '/jsc.json')).toBe(1)
    expect(world.hitsOf('a.example', '/vp-service.json')).toBe(1)
    expect(world.hitsOf('b.example', '/vp-service.json')).toBe(1)
    expect(f.records()).toHaveLength(6)
    await f.fetchDid(a.did)
    expect(world.hitsOf('a.example', '/.well-known/did.json')).toBe(1)
  })

  test('a URL needed as resources of two kinds is fetched once for each, and the outcomes are kept apart', async () => {
    const { a, b } = twoServices()
    const docUrl = world.url('b.example', '/.well-known/did.json')
    const f = plain(world.fetchFn())
    await f.fetchDid(b.did)
    // the same URL named as a schema
    await f.fetchVtjscs([docUrl, docUrl])
    await f.fetchDid(a.did)
    expect(world.hitsOf('b.example', '/.well-known/did.json')).toBe(2)
    expect(await f.inForce(docUrl, 'DID_DOCUMENT')).toMatchObject({ error: null })
    expect((await f.inForce(docUrl, 'DID_DOCUMENT')).copy).not.toBeNull()
    expect(await f.inForce(docUrl, 'VTJSC')).toEqual({ copy: null, error: 'UNREACHABLE' })
    expect(f.records().filter((r) => r.url === docUrl)).toEqual([
      expect.objectContaining({ ok: true, kind: 'DID_DOCUMENT' }),
      expect.objectContaining({ ok: false, kind: 'VTJSC', error: 'UNREACHABLE' }),
    ])
  })

  test('another method has no document and no network; a non-DID is none', async () => {
    const calls: string[] = []
    const f = plain(async (url) => {
      calls.push(url)
      return { ok: false, code: 'UNREACHABLE' }
    })
    expect((await f.fetchDid('did:example:abc')).status).toBe('UNSUPPORTED_METHOD')
    expect((await f.fetchDid('did:webvh:Qm:example.com')).status).toBe('UNSUPPORTED_METHOD')
    expect((await f.fetchDid('vpr:verana:x:cs:1')).status).toBe('NOT_A_DID')
    expect((await f.fetchDid('')).status).toBe('NOT_A_DID')
    expect((await f.fetchDid('did:web:example.com%2F..%2Fx')).documentUrl).toBeNull()
    expect(calls).toEqual([])
    expect(f.records()).toEqual([])
  })

  test('a DID of a private address fails as one, with no connection', async () => {
    const f = plain((url) => world.fetchFn()(url))
    const out = await f.fetchDid(`did:web:127.0.0.1%3A${world.port}`)
    expect(out.status).toBe('FETCHED')
    expect(f.records()).toEqual([
      expect.objectContaining({ ok: false, kind: 'DID_DOCUMENT', error: 'ADDRESS_NOT_ALLOWED' }),
    ])
    expect(world.totalHits).toBe(0)
  })

  test('a body that is not the expected document is an unreachable resource', async () => {
    const a = party(world, 'a.example')
    world.setDid('a.example', { id: 'other' })
    const f = plain(world.fetchFn())
    await f.fetchDid(a.did)
    expect(f.records()).toEqual([expect.objectContaining({ ok: false, error: 'UNREACHABLE' })])
    const b = party(world, 'b.example')
    world.set('b.example', '/.well-known/did.json', '<html>not json</html>')
    const g = plain(world.fetchFn())
    await g.fetchDid(b.did)
    expect(g.records()).toEqual([expect.objectContaining({ ok: false, error: 'UNREACHABLE' })])
    const c = party(world, 'c.example')
    world.set('c.example', '/.well-known/did.json', { status: 404, body: {} })
    const h = plain(world.fetchFn())
    await h.fetchDid(c.did)
    expect(h.records()).toEqual([expect.objectContaining({ ok: false, error: 'UNREACHABLE' })])
  })
})

describe('DIDs that map to one DID Document URL', () => {
  const docUrl = () => world.url('a.example', '/.well-known/did.json')
  const variant = () => `did:web:%61.example%3A${world.port}`
  const published = () => {
    const a = party(world, 'a.example')
    world.setDid('a.example', { id: a.did })
    return a
  }

  test('a DID Document of another DID is kept as the resource of the URL when none is in force', async () => {
    const a = published()
    const f = plain(world.fetchFn())
    await f.fetchDid(variant())
    expect(f.records()).toEqual([expect.objectContaining({ ok: true, kind: 'DID_DOCUMENT', url: docUrl() })])
    expect(await f.fetchDid(a.did)).toMatchObject({ status: 'FETCHED', presentationUrls: [] })
    expect(world.hitsOf('a.example', '/.well-known/did.json')).toBe(1)
  })

  test('it leaves the copy in force as it is unless the DID of the document is fetched at the block', async () => {
    const a = published()
    const store = new MemoryStore()
    const first = blockFetcher(store, 10, settings(world.fetchFn()))
    await first.fetchDid(a.did)
    await store.saveFetches(first.records())

    const other = blockFetcher(store, 11, settings(world.fetchFn()))
    await other.fetchDid(variant())
    expect(other.records()).toEqual([])

    const both = blockFetcher(store, 12, { ...settings(world.fetchFn()), dids: [variant(), a.did] })
    await both.fetchDid(variant())
    await both.fetchDid(a.did)
    expect(both.records()).toEqual([expect.objectContaining({ ok: true, height: 12 })])
    expect(world.hitsOf('a.example', '/.well-known/did.json')).toBe(3)
  })
})

describe('concurrency: waves, not drops', () => {
  test('the global cap', async () => {
    for (let i = 0; i < 12; i++) world.set('a.example', `/r${i}.json`, { body: jsc({ i }), delayMs: 30 })
    const f = plain(world.fetchFn(), { concurrency: 3, perHost: 3 })
    await f.fetchVtjscs(Array.from({ length: 12 }, (_, i) => world.url('a.example', `/r${i}.json`)))
    expect(world.maxInFlight).toBeLessThanOrEqual(3)
    expect(world.maxInFlight).toBeGreaterThan(1)
    expect(world.totalHits).toBe(12)
    expect(f.records().filter((r) => r.ok)).toHaveLength(12)
  })

  test('the per-host cap leaves room for other hosts', async () => {
    const urls: string[] = []
    for (const host of ['a.example', 'b.example', 'c.example']) {
      for (let i = 0; i < 4; i++) {
        world.set(host, `/r${i}.json`, { body: jsc({ host, i }), delayMs: 30 })
        urls.push(world.url(host, `/r${i}.json`))
      }
    }
    const f = plain(world.fetchFn(), { concurrency: 6, perHost: 2 })
    await f.fetchVtjscs(urls)
    for (const host of ['a.example', 'b.example', 'c.example'])
      expect(world.perHost.get(host)?.max).toBeLessThanOrEqual(2)
    expect(world.maxInFlight).toBeGreaterThan(2)
    expect(world.maxInFlight).toBeLessThanOrEqual(6)
    expect(f.records().filter((r) => r.ok)).toHaveLength(12)
  })

  test('one host in line does not hold back the others', async () => {
    const started: string[] = []
    const slow = new Scheduler(4, 1)
    const run = (host: string, ms: number) =>
      slow.run(host, async () => {
        started.push(`${host}:${ms}`)
        await sleep(ms)
      })
    await Promise.all([run('a', 40), run('a', 1), run('b', 1), run('c', 1)])
    expect(started.slice(0, 3)).toEqual(['a:40', 'b:1', 'c:1'])
    expect(started[3]).toBe('a:1')
  })

  test('the scheduler refuses caps that are not positive integers', () => {
    expect(() => new Scheduler(0, 1)).toThrow()
    expect(() => new Scheduler(1, 0)).toThrow()
    expect(() => new Scheduler(1.5, 1)).toThrow()
  })

  test('time in the queue does not count in the 10 seconds of a fetch', async () => {
    for (let i = 0; i < 4; i++) world.set('a.example', `/r${i}.json`, { body: jsc({ i }), delayMs: 150 })
    // each fetch may take 400 ms from its connection; the four together take 600 ms
    const f = plain(world.fetchFn(400), { concurrency: 1, perHost: 1 })
    const started = Date.now()
    await f.fetchVtjscs(Array.from({ length: 4 }, (_, i) => world.url('a.example', `/r${i}.json`)))
    expect(Date.now() - started).toBeGreaterThanOrEqual(580)
    expect(f.records().map((r) => r.ok)).toEqual([true, true, true, true])
  })

  test('a fetch that stalls times out from its connection', async () => {
    world.set('a.example', '/stall.json', { body: {}, stall: true })
    const f = plain(world.fetchFn(300))
    const started = Date.now()
    await f.fetchVtjscs([world.url('a.example', '/stall.json')])
    expect(Date.now() - started).toBeLessThan(2000)
    expect(f.records()).toEqual([expect.objectContaining({ ok: false, error: 'TIMEOUT' })])
  })
})

describe('the 30 seconds of one DID', () => {
  const body = (bytes: object) => Buffer.from(JSON.stringify(bytes))
  const result = (bytes: object): FetchResult => ({
    ok: true,
    bytes: body(bytes),
    finalUrl: 'x',
    contentType: 'application/json',
  })

  test('levels are skipped once the DID has used its time, and recorded as timeouts', async () => {
    const a = party(world, 'a.example')
    const did = a.did
    const urls: string[] = []
    let clock = 0
    const doc = {
      id: did,
      service: [
        {
          id: `${did}#vpr-schemas-service-vtc-vp`,
          type: 'LinkedVerifiablePresentation',
          serviceEndpoint: ['https://a.example/vp.json'],
        },
      ],
    }
    const f = new MaterialFetcher({
      height: 5,
      state: async () => EMPTY_STATE,
      concurrency: 4,
      perHost: 4,
      didBudgetMs: 30_000,
      now: () => clock,
      fetch: async (url) => {
        urls.push(url)
        clock += 31_000
        return result(doc)
      },
    })
    const out = await f.fetchDid(did)
    expect(urls).toEqual([expect.stringContaining('/.well-known/did.json')])
    expect(out.budgetExceeded).toBe(true)
    expect(out.presentationUrls).toEqual(['https://a.example/vp.json'])
    expect(
      f
        .records()
        .map((r) => (r.ok ? 'ok' : r.error))
        .sort()
    ).toEqual(['TIMEOUT', 'ok'])
  })

  test('three levels of 10 seconds are within it', async () => {
    const a = party(world, 'a.example')
    const doc = {
      id: a.did,
      service: [
        {
          id: `${a.did}#vpr-schemas-service-vtc-vp`,
          type: 'LinkedVerifiablePresentation',
          serviceEndpoint: ['https://a.example/vp.json'],
        },
      ],
    }
    let clock = 0
    const f = new MaterialFetcher({
      height: 5,
      state: async () => EMPTY_STATE,
      concurrency: 4,
      perHost: 4,
      now: () => clock,
      fetch: async (url) => {
        clock += 10_000
        return url.endsWith('did.json') ? result(doc) : result({ type: ['VerifiablePresentation'] })
      },
    })
    const out = await f.fetchDid(a.did)
    expect(out.budgetExceeded).toBe(false)
    expect(f.records().map((r) => r.ok)).toEqual([true, true])
  })
})

describe('a failed fetch (FETCH-8)', () => {
  const a = () => party(world, 'a.example')
  const publish = () => {
    const p = a()
    publishParty(world, p, [{ fragment: 'vpr-schemas-service-vtc-vp', path: '/vp.json', credentials: [] }])
    return p
  }
  const block = async (store: MemoryStore, height: number, did: string) => {
    const f = blockFetcher(store, height, settings(world.fetchFn()))
    await f.fetchDid(did)
    await store.saveFetches(f.records())
    return f
  }
  const docUrl = () => world.url('a.example', '/.well-known/did.json')

  test('the copy stays through one failure and goes with the second; a success restores', async () => {
    const p = publish()
    const store = new MemoryStore()
    await block(store, 1, p.did)
    const first = await storeReader(store, 1).inForce(docUrl(), 'DID_DOCUMENT')
    expect(first.copy?.height).toBe(1)
    expect(first.error).toBeNull()

    const saved = world.docs.get('a.example/.well-known/did.json')
    world.set('a.example', '/.well-known/did.json', { body: {}, status: 500 })
    await block(store, 2, p.did)
    const afterOne = await storeReader(store, 2).inForce(docUrl(), 'DID_DOCUMENT')
    expect(afterOne.copy?.height).toBe(1)
    expect(afterOne.error).toBe('UNREACHABLE')
    // the presentations of the copy in force are fetched again at that fetch
    expect(world.hitsOf('a.example', '/vp.json')).toBe(2)

    await block(store, 3, p.did)
    const afterTwo = await storeReader(store, 3).inForce(docUrl(), 'DID_DOCUMENT')
    expect(afterTwo.copy).toBeNull()
    expect(afterTwo.error).toBe('UNREACHABLE')
    // a dropped document names no presentation
    expect(world.hitsOf('a.example', '/vp.json')).toBe(2)

    // no fetch in between: the state of a block with no fetch is the state it inherits
    const between = await storeReader(store, 4).inForce(docUrl(), 'DID_DOCUMENT')
    expect(between.copy).toBeNull()

    if (saved) world.set('a.example', '/.well-known/did.json', saved)
    await block(store, 5, p.did)
    const restored = await storeReader(store, 5).inForce(docUrl(), 'DID_DOCUMENT')
    expect(restored.copy?.height).toBe(5)
    expect(restored.error).toBeNull()
  })

  test('the earlier state is read from before the block, a replayed block does the same', async () => {
    const p = publish()
    const store = new MemoryStore()
    await block(store, 1, p.did)
    const f = blockFetcher(store, 1, settings(world.fetchFn()))
    expect((await f.inForce(docUrl(), 'DID_DOCUMENT')).copy).toBeNull()
  })

  test('no copy and a failure: nothing is in force and the error is kept', async () => {
    world.set('a.example', '/.well-known/did.json', { body: {}, status: 503 })
    const store = new MemoryStore()
    const f = await block(store, 1, a().did)
    expect(await f.inForce(docUrl(), 'DID_DOCUMENT')).toEqual({ copy: null, error: 'UNREACHABLE' })
    const records: FetchRecord[] = f.records()
    expect(records).toEqual([expect.objectContaining({ ok: false, error: 'UNREACHABLE', height: 1 })])
  })

  test('a presentation fails alone and keeps its earlier copy', async () => {
    const p = publish()
    const store = new MemoryStore()
    await block(store, 1, p.did)
    world.set('a.example', '/vp.json', { body: {}, status: 500 })
    await block(store, 2, p.did)
    const state = await storeReader(store, 2).inForce(world.url('a.example', '/vp.json'), 'LINKED_VP')
    expect(state.copy?.height).toBe(1)
    expect(state.error).toBe('UNREACHABLE')
    const doc = await storeReader(store, 2).inForce(docUrl(), 'DID_DOCUMENT')
    expect(doc.copy?.height).toBe(2)
    expect(doc.error).toBeNull()
  })
})
