// biome-ignore-all lint/suspicious/noExplicitAny: hostile edits of log entries
import { Buffer } from 'node:buffer'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { deriveNextKeyHash } from 'didwebvh-ts'
import { documentUrl } from '../../../../src/resolver/material/did_web'
import { fetchWebvh } from '../../../../src/resolver/material/did_webvh'
import { blockFetcher, reevaluate, storeReader } from '../../../../src/resolver/material/store'
import { MemoryStore } from '../../../helper/resolver/memory_store'
import { createKey, vp, vtc } from '../../../helper/resolver/signer'
import {
  appendEntry,
  createWebvh,
  deactivate,
  genesisOfMethod,
  publishLog,
  publishWitness,
  update,
  type Webvh,
  witness,
  witnessFile,
} from '../../../helper/resolver/webvh'
import { World } from '../../../helper/resolver/world'
import { closeServers, MIB } from '../fetch/helpers'

let world: World
let globalFetches: number
const realFetch = globalThis.fetch

beforeEach(async () => {
  world = await World.start()
  globalFetches = 0
  // all network access goes through our transport
  globalThis.fetch = (async () => {
    globalFetches++
    throw new Error('global fetch')
  }) as typeof fetch
})
afterEach(async () => {
  globalThis.fetch = realFetch
  expect(globalFetches).toBe(0)
  await closeServers()
})

const LOG = '/.well-known/did.jsonl'
const WITNESS = '/.well-known/did-witness.json'
const urlOf = (w: Webvh): string => (documentUrl(w.did) as { url: string }).url

async function resolved(w: Webvh, maxBytes?: number) {
  const r = await fetchWebvh(urlOf(w), world.fetchFn(), { maxBytes })
  return r.ok ? { document: JSON.parse(r.bytes.toString()), finalUrl: r.finalUrl } : r.code
}

const publish = async (make: Promise<Webvh> | Webvh, host = 'a.example') => {
  const w = await make
  publishLog(world, host, w.log)
  return w
}

const made = (extra: Parameters<typeof createWebvh>[1]['extra'] = {}) =>
  createWebvh(world, { host: 'a.example', extra })

describe('the URL of the log', () => {
  const SCID = 'QmfGEUAcMpzo25kF2Rhn8L5FAXysfGnkzjwdKoNPi615XQ'
  test.each([
    [`did:webvh:${SCID}:example.com`, 'https://example.com/.well-known/did.jsonl'],
    [`did:webvh:${SCID}:example.com%3A3000`, 'https://example.com:3000/.well-known/did.jsonl'],
    [`did:webvh:${SCID}:example.com:dids:alice`, 'https://example.com/dids/alice/did.jsonl'],
  ])('%s', (did, url) => {
    expect(documentUrl(did)).toEqual({ status: 'URL', url })
  })

  test.each([
    'did:webvh:example.com',
    `did:webvh:${SCID}:127.0.0.1`,
    `did:webvh:${SCID}:example.com:..:x`,
    `did:webvh:${SCID}:example.com%3A99999`,
  ])('%s maps to no URL', (did) => {
    expect(documentUrl(did)).toEqual({ status: 'UNSUPPORTED' })
  })
})

describe('a verified log', () => {
  test('the document is the state of the last entry, without implicit services', async () => {
    const w = await publish(made())
    expect(((await resolved(w)) as any).document).toEqual(w.log[0].state)
  })

  test('any number of proofs and witnesses that fits the size limit', async () => {
    const ws = Array.from({ length: 40 }, () => witness())
    const w = await made({ witness: { threshold: 40, witnesses: ws.map(({ id }) => ({ id })) } })
    const entry = w.log[0] as any
    publishLog(world, 'a.example', [{ ...entry, proof: Array(100).fill(entry.proof[0]) }])
    publishWitness(world, 'a.example', witnessFile([{ versionId: entry.versionId, witnesses: ws }]))
    expect(await resolved(w)).toMatchObject({ document: { id: w.did } })
  })

  test('one entry: the resolved document, with the DID that was asked for', async () => {
    const w = await publish(made())
    const r = await resolved(w)
    expect(r).toMatchObject({ finalUrl: urlOf(w), document: { id: w.did } })
    expect((r as any).document.verificationMethod[0].publicKeyMultibase).toBe(w.key.multibase)
    expect(world.hitsOf('a.example', WITNESS)).toBe(0)
  })

  test('a rotated update key, and the document of the last entry', async () => {
    let w = await made()
    const next = createKey()
    w = await update(w, { updateKeys: [next.multibase] })
    w = await update({ ...w, updateKey: next }, { didDocument: { ...(w.log[1].state as any), alsoKnownAs: ['x:y'] } })
    await publish(w)
    expect(await resolved(w)).toMatchObject({ document: { id: w.did, alsoKnownAs: ['x:y'] } })
  })

  test('an entry signed with a key that was rotated away is not verified', async () => {
    let w = await made()
    const old = w.updateKey
    w = await update(w, { updateKeys: [createKey().multibase] })
    w = await appendEntry({ ...w, updateKey: old }, {})
    await publish(w)
    expect(await resolved(w)).toBe('UNREACHABLE')
  })

  test('pre-rotation: the next key must be the committed one', async () => {
    const next = createKey()
    let w = await made({ nextKeyHashes: [await deriveNextKeyHash(next.multibase)] })
    const rotated = await update(w, { signWith: next, updateKeys: [next.multibase], nextKeyHashes: [] })
    await publish(rotated)
    expect(await resolved(rotated)).toMatchObject({ document: { id: w.did } })
    const other = createKey()
    w = await appendEntry({ ...w, updateKey: other }, { updateKeys: [other.multibase] })
    await publish(w)
    expect(await resolved(w)).toBe('UNREACHABLE')
  })

  test('watchers are not fetched', async () => {
    const w = await publish(made({ watchers: [world.url('b.example', '/watch')] }))
    expect(await resolved(w)).toMatchObject({ document: { id: w.did } })
    expect(world.totalHits).toBe(1)
  })
})

describe('witnesses', () => {
  const witnessed = async (threshold: number) => {
    const ws = [witness(), witness()]
    const w = await publish(made({ witness: { threshold, witnesses: ws.map(({ id }) => ({ id })) } }))
    return { w, ws }
  }

  test('the threshold met', async () => {
    const { w, ws } = await witnessed(2)
    publishWitness(world, 'a.example', witnessFile([{ versionId: w.log[0].versionId, witnesses: ws }]))
    expect(await resolved(w)).toMatchObject({ document: { id: w.did } })
    expect(world.hitsOf('a.example', WITNESS)).toBe(1)
  })

  test('a later proof approves the earlier entries', async () => {
    const { w, ws } = await witnessed(2)
    const next = createKey()
    const two = await appendEntry(w, { updateKeys: [next.multibase] })
    publishLog(world, 'a.example', two.log)
    publishWitness(world, 'a.example', witnessFile([{ versionId: two.log[1].versionId, witnesses: ws }]))
    expect(await resolved(two)).toMatchObject({ document: { id: w.did } })
  })

  test('the file missing', async () => {
    const { w } = await witnessed(1)
    expect(await resolved(w)).toBe('UNREACHABLE')
    expect(world.hitsOf('a.example', WITNESS)).toBe(1)
  })

  test('below the threshold: one witness, one twice, a stranger, a bad signature', async () => {
    const { w, ws } = await witnessed(2)
    const versionId = w.log[0].versionId
    const [good] = witnessFile([{ versionId, witnesses: [ws[0]] }])
    const [second] = witnessFile([{ versionId, witnesses: [ws[1]] }])
    const bad = { ...(second.proof[0] as any), proofValue: (good.proof[0] as any).proofValue }
    for (const proof of [
      [good.proof[0]],
      [good.proof[0], good.proof[0]],
      [good.proof[0], witnessFile([{ versionId, witnesses: [witness()] }])[0].proof[0]],
      [good.proof[0], bad],
    ]) {
      publishWitness(world, 'a.example', [{ versionId, proof }])
      expect(await resolved(w)).toBe('UNREACHABLE')
    }
  })

  test('a file that is no list of proofs', async () => {
    const { w } = await witnessed(1)
    for (const file of ['{}', 'not json', [{ versionId: 1, proof: [] }]]) {
      world.set('a.example', WITNESS, typeof file === 'string' ? file : JSON.stringify(file))
      expect(await resolved(w)).toBe('UNREACHABLE')
    }
  })

  test('the file larger than the limit', async () => {
    const { w, ws } = await witnessed(1)
    const file = JSON.stringify(witnessFile([{ versionId: w.log[0].versionId, witnesses: ws }]))
    world.set('a.example', WITNESS, `${file}${' '.repeat(5000)}`)
    expect(await resolved(w, 5000)).toBe('TOO_LARGE')
    expect(await resolved(w, MIB)).toMatchObject({ document: { id: w.did } })
  })
})

describe('a log that gives no document', () => {
  test('a tampered entry', async () => {
    const w = await update(await made())
    const [first, second] = w.log as any[]
    publishLog(world, 'a.example', [first, { ...second, state: { ...second.state, alsoKnownAs: ['x:y'] } }])
    expect(await resolved(w)).toBe('UNREACHABLE')
  })

  test('a SCID that is not the hash of the first entry', async () => {
    const w = await made()
    const scid = w.log[0].parameters.scid as string
    const other = `${scid.slice(0, -1)}${scid.endsWith('a') ? 'b' : 'a'}`
    publishLog(world, 'a.example', JSON.parse(JSON.stringify(w.log).replaceAll(scid, other)))
    expect(await resolved(w)).toBe('UNREACHABLE')
  })

  test('a first entry of another method version', async () => {
    const good = await publish(genesisOfMethod(world, 'a.example', 'did:webvh:1.0'))
    expect(await resolved(good)).toMatchObject({ document: { id: good.did } })
    for (const method of ['did:webvh:0.5', 'did:webvh:1.1']) {
      const w = await publish(genesisOfMethod(world, 'a.example', method))
      expect(await resolved(w)).toBe('UNREACHABLE')
    }
  })

  test('a later entry of another method version', async () => {
    const w = await made()
    const same = await publish(appendEntry(w, { method: 'did:webvh:1.0' }))
    expect(await resolved(same)).toMatchObject({ document: { id: w.did } })
    const other = await publish(appendEntry(w, { method: 'did:webvh:1.1' }))
    expect(await resolved(other)).toBe('UNREACHABLE')
  })

  test('a deactivated DID', async () => {
    const w = await publish(deactivate(await made()))
    expect(await resolved(w)).toBe('UNREACHABLE')
  })

  test('not a log', async () => {
    const w = await made()
    for (const body of ['', '{}', 'not json', `${JSON.stringify(w.log[0])}\n\n{}`]) {
      world.set('a.example', LOG, body)
      expect(await resolved(w)).toBe('UNREACHABLE')
    }
  })
})

describe('the fetch limits of a did:webvh', () => {
  test('a log larger than the limit', async () => {
    const w = await publish(made())
    const size = Buffer.byteLength(JSON.stringify(w.log[0]))
    expect(await resolved(w, size)).toMatchObject({ document: { id: w.did } })
    expect(await resolved(w, size - 1)).toBe('TOO_LARGE')
  })

  test('a redirect is followed under the rules of every fetch', async () => {
    const w = await made()
    const to = (location: string) => ({ body: '', status: 302, headers: { location } })
    publishLog(world, 'b.example', w.log)
    world.set('a.example', LOG, to(world.url('b.example', LOG)))
    expect(await resolved(w)).toMatchObject({ finalUrl: world.url('b.example', LOG), document: { id: w.did } })
    world.set('a.example', LOG, to(`http://b.example${LOG}`))
    expect(await resolved(w)).toBe('SCHEME_NOT_ALLOWED')
    world.set('a.example', LOG, to(world.url('a.example', LOG)))
    expect(await resolved(w)).toBe('TOO_MANY_REDIRECTS')
  })

  test('the log and the witness file share one deadline', async () => {
    const ws = [witness()]
    const w = await made({ witness: { threshold: 1, witnesses: ws.map(({ id }) => ({ id })) } })
    const delayed = (body: string) => ({ body, delayMs: 1200 })
    world.set('a.example', LOG, delayed(JSON.stringify(w.log[0])))
    const file = JSON.stringify(witnessFile([{ versionId: w.log[0].versionId, witnesses: ws }]))
    world.set('a.example', WITNESS, delayed(file))
    const slow = async (timeout: number) => {
      const r = await fetchWebvh(urlOf(w), world.fetchFn(timeout))
      return r.ok ? 'ok' : r.code
    }
    expect(await slow(2000)).toBe('TIMEOUT')
    expect(await slow(6000)).toBe('ok')
  }, 20_000)
})

describe('a did:webvh in the material', () => {
  const SERVICE = 'vpr-schemas-service-vtc-vp'

  async function service(store: MemoryStore) {
    const endpoint = { fragment: SERVICE, path: '/vp.json' }
    const issuer = await publish(createWebvh(world, { host: 'b.example' }), 'b.example')
    const vs = await publish(createWebvh(world, { host: 'a.example', services: [endpoint] }))
    const credential = vtc({
      id: 'urn:uuid:service',
      issuer: issuer.did,
      subject: vs.did,
      schemaUrl: world.url('e.example', '/jsc.json'),
      sign: { key: issuer.key, verificationMethod: issuer.vm },
    })
    world.set(
      'a.example',
      '/vp.json',
      vp({ holder: vs.did, credentials: [credential], sign: { key: vs.key, verificationMethod: vs.vm } })
    )
    const block = async (height: number, dids: string[]) => {
      const f = blockFetcher(store, height, { fetch: world.fetchFn(), concurrency: 8, perHost: 4 })
      for (const did of dids) await f.fetchDid(did)
      await store.saveFetches(f.records())
      return (await reevaluate(store, storeReader(store, height), vs.did, height)).evaluation
    }
    return { vs, issuer, block }
  }

  test('a service and the issuer of its credential', async () => {
    const { vs, issuer, block } = await service(new MemoryStore())
    const ev = await block(1, [issuer.did, vs.did])
    expect(ev.didDocument).toMatchObject({ url: urlOf(vs), fetchedHeight: 1, error: null })
    expect(ev.method).toBe('WEB')
    expect(ev.presentations).toEqual([expect.objectContaining({ fetched: true, signatureValid: true })])
    expect(ev.presentations[0].proofKeys).toEqual([expect.objectContaining({ verificationMethod: vs.vm })])
    expect(ev.credentials.map((c) => [c.issuerDid, c.proof?.code])).toEqual([[issuer.did, 'OK']])
  })

  test('a log that turns bad keeps the earlier copy once, and drops it at the next failure', async () => {
    const { vs, issuer, block } = await service(new MemoryStore())
    await block(1, [issuer.did, vs.did])
    publishLog(world, 'a.example', [{ ...(vs.log[0] as any), versionTime: '2020-01-01T00:00:00Z' }])
    const kept = await block(2, [vs.did])
    expect(kept.didDocument).toMatchObject({ fetchedHeight: 1, error: 'UNREACHABLE' })
    expect(kept.credentials).toHaveLength(1)
    const dropped = await block(3, [vs.did])
    expect(dropped.didDocument).toMatchObject({ fetchedHeight: null, sha256: null, error: 'UNREACHABLE' })
    expect(dropped.credentials).toEqual([])
  })

  test('the log of another DID is a failed fetch of the one asked for', async () => {
    const { vs, block } = await service(new MemoryStore())
    const other = await genesisOfMethod(world, 'a.example', 'did:webvh:1.0')
    publishLog(world, 'a.example', other.log)
    const ev = await block(1, [vs.did])
    expect(ev.didDocument).toMatchObject({ fetchedHeight: null, error: 'UNREACHABLE' })
  })
})
