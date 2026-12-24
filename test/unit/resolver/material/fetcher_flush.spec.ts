import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import type { FetchResult } from '../../../../src/resolver/fetch/transport'
import { type FetchFn, MaterialFetcher } from '../../../../src/resolver/material/fetcher'
import { blockFetcher } from '../../../../src/resolver/material/store'
import type { FetchRecord, ResourceKind } from '../../../../src/resolver/material/types'
import { MemoryStore } from '../../../helper/resolver/memory_store'
import { createKey, didDocument } from '../../../helper/resolver/signer'

const MIB = 1024 * 1024
const DID = 'did:web:a.example'
const DOCUMENT = 'https://a.example/.well-known/did.json'
const endpoint = (i: number) => `https://a.example/vp/${i}`
const key = createKey('ed25519', 'flush')

// a JSON object of exactly `size` bytes that differs for each `n`
const body = (n: number, size = MIB): Buffer => {
  const bytes = Buffer.alloc(size, ' ')
  bytes.write(`{"n":${n}}`)
  return bytes
}

const documentOf = (count: number): Buffer =>
  Buffer.from(
    JSON.stringify(
      didDocument({
        did: DID,
        keys: [{ fragment: 'key-1', key }],
        services: [
          {
            fragment: 'vpr-schemas-service-vtc-vp',
            endpoint: Array.from({ length: count }, (_, i) => endpoint(i)),
          },
        ],
      })
    )
  )

const ok = (url: string, bytes: Buffer): FetchResult => ({ ok: true, bytes, finalUrl: url, contentType: null })

const transport =
  (count: number, size = MIB, seen: (url: string) => void = () => undefined): FetchFn =>
  async (url) => {
    seen(url)
    return url === DOCUMENT
      ? ok(url, documentOf(count))
      : ok(url, body(Number(url.slice(url.lastIndexOf('/') + 1)), size))
  }

type Held = { state: { copy: { bytes: Uint8Array } | null }; record?: { ok: boolean; bytes?: Uint8Array } }
const inside = (f: MaterialFetcher) => f as unknown as { book: Map<string, Held>; entries: Map<string, unknown> }

// the bytes of fetched bodies the fetcher keeps in memory
const held = (f: MaterialFetcher): number => {
  let total = 0
  for (const e of inside(f).book.values()) {
    const record = e.record?.ok ? (e.record.bytes?.length ?? 0) : 0
    const copy = e.state.copy && e.state.copy !== e.record ? e.state.copy.bytes.length : 0
    total += record + copy
  }
  return total
}

const everything = (store: MemoryStore, f: MaterialFetcher): FetchRecord[] =>
  [...[...store.fetches.values()].flat(), ...f.records()].sort((a, b) =>
    `${a.url}\0${a.kind}` < `${b.url}\0${b.kind}` ? -1 : 1
  )

async function run(count: number, flushBytes: number, flush: boolean) {
  const store = new MemoryStore()
  let peak = 0
  let flushes = 0
  const f: MaterialFetcher = blockFetcher(store, 10, {
    fetch: async (url) => {
      peak = Math.max(peak, held(f))
      return transport(count)(url)
    },
    concurrency: 8,
    perHost: 8,
    flushBytes,
    ...(flush
      ? {
          flush: async (records: FetchRecord[]) => {
            flushes++
            await store.saveFetches(records)
            peak = Math.max(peak, held(f))
          },
        }
      : {}),
  })
  const out = await f.fetchDid(DID)
  return { store, f, out, peak, flushes }
}

describe('the bodies a DID keeps in memory while its material is fetched', () => {
  test('300 endpoints of 1 MiB are stored whole and the fetcher never holds more than a few times the threshold', async () => {
    const threshold = 16 * MIB
    const small = await run(300, threshold, true)
    expect(small.flushes).toBeGreaterThan(0)
    expect(small.peak).toBeLessThanOrEqual(4 * threshold)

    const whole = await run(300, Number.MAX_SAFE_INTEGER, true)
    expect(whole.flushes).toBe(0)
    expect(whole.peak).toBeGreaterThan(250 * MIB)

    expect(small.out).toEqual(whole.out)
    const stored = everything(small.store, small.f)
    expect(stored).toHaveLength(301)
    const summary = (records: FetchRecord[]) =>
      records.map((r) =>
        r.ok ? { url: r.url, kind: r.kind, height: r.height, sha256: r.sha256, size: r.bytes.length } : r
      )
    expect(summary(stored)).toEqual(summary(everything(whole.store, whole.f)))
    for (const r of stored) {
      if (r.kind !== 'LINKED_VP') continue
      expect(r.ok && r.bytes.equals(body(Number(r.url.slice(r.url.lastIndexOf('/') + 1))))).toBe(true)
    }
  })

  test('a presentation read back to find its VTJSCs is not kept', async () => {
    const { f } = await run(12, 1, true)
    const kinds = (m: Map<string, unknown>) => [...m.keys()].map((k) => k.split('\0')[1] as ResourceKind)
    expect(kinds(inside(f).book)).not.toContain('LINKED_VP')
    expect(kinds(inside(f).entries)).not.toContain('LINKED_VP')
  })

  test('without a place to flush to every record stays for records()', async () => {
    const { f, flushes } = await run(5, 1, false)
    expect(flushes).toBe(0)
    expect(f.records()).toHaveLength(6)
  })
})
