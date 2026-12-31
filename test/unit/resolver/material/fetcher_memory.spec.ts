// What a fetcher holds while it fetches the material of DIDs that name many URLs
import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import type { FetchResult } from '../../../../src/resolver/fetch/transport'
import { type FetcherOptions, MaterialFetcher } from '../../../../src/resolver/material/fetcher'
import { OPEN_PER_SLOT } from '../../../../src/resolver/material/scheduler'
import { EMPTY_STATE, type FetchRecord } from '../../../../src/resolver/material/types'

const body = Buffer.from('{"type":["VerifiableCredential","JsonSchemaCredential"]}')
const ok = (url: string): FetchResult => ({ ok: true, bytes: body, finalUrl: url, contentType: null })
const inside = (f: MaterialFetcher) =>
  f as unknown as { fetches: Map<string, unknown>; book: Map<string, unknown>; entries: Map<string, unknown> }
const fetcher = (opts: Partial<FetcherOptions>) =>
  new MaterialFetcher({
    height: 10,
    state: async () => EMPTY_STATE,
    concurrency: 1,
    perHost: 1,
    fetch: async (url) => ok(url),
    ...opts,
  })
const urlsOf = (count: number, hosts = 1) =>
  Array.from({ length: count }, (_, i) => `https://h${i % hosts}.example/${i}`)

describe('the memory of a level', () => {
  test('a URL that waits costs no promise, and a fetch that ended leaves none', async () => {
    let calls = 0
    let peak = 0
    const f: MaterialFetcher = fetcher({
      fetch: async (url) => {
        calls++
        peak = Math.max(peak, inside(f).fetches.size)
        return ok(url)
      },
    })
    const urls = urlsOf(200, 100)
    await Promise.all([f.fetchVtjscs(urls), f.fetchVtjscs(urls)])
    expect(peak).toBeLessThanOrEqual(OPEN_PER_SLOT)
    expect(inside(f).fetches.size).toBe(0)
    await f.fetchVtjscs(urls)
    expect(calls).toBe(200)
    expect(f.records().map((r) => r.url)).toEqual([...urls].sort())
  })

  test('failed fetches are written ahead too, and not made again', async () => {
    const stored: FetchRecord[] = []
    let calls = 0
    const f = fetcher({
      concurrency: 8,
      perHost: 8,
      flushBytes: 10 * 1024,
      flush: async (records) => void stored.push(...records),
      fetch: async () => {
        calls++
        return { ok: false, code: 'UNREACHABLE' }
      },
    })
    const urls = urlsOf(200)
    await f.fetchVtjscs(urls)
    expect(inside(f).book.size).toBeLessThanOrEqual(11)
    expect(inside(f).entries.size).toBeLessThanOrEqual(11)
    await f.fetchVtjscs(urls)
    expect(calls).toBe(200)
    expect([...stored, ...f.records()].map((r) => r.url).sort()).toEqual([...urls].sort())
  })

  test('no fetch starts while the bytes held wait to be written', async () => {
    let calls = 0
    let write = (): void => undefined
    const f = fetcher({
      flushBytes: 1024,
      flush: () => new Promise<void>((r) => (write = r)),
      fetch: async (url) => {
        calls++
        return ok(url)
      },
    })
    const all = f.fetchVtjscs(urlsOf(100))
    await new Promise((r) => setTimeout(r, 3000))
    expect(calls).toBeLessThanOrEqual(OPEN_PER_SLOT + 1)
    const timer = setInterval(() => write(), 1)
    await all
    clearInterval(timer)
    expect(calls).toBe(100)
  }, 20_000)

  test('a write that fails ends the level, and no other fetch starts', async () => {
    let calls = 0
    const f = fetcher({
      flushBytes: 1024,
      flush: () => Promise.reject(new Error('no store')),
      fetch: async (url) => {
        calls++
        return ok(url)
      },
    })
    await expect(f.fetchVtjscs(urlsOf(1000))).rejects.toThrow('no store')
    const made = calls
    await new Promise((r) => setTimeout(r, 600))
    expect(calls).toBe(made)
    expect(made).toBeLessThan(20)
  })
})

describe('a URL that several DIDs name', () => {
  const wait = (ms: number) => new Promise((r) => setTimeout(r, ms))

  test('waiting for the fetch of another takes no slot', async () => {
    let free = (): void => undefined
    const slow = new Promise<void>((r) => (free = r))
    const f = fetcher({
      fetch: async (url) => {
        if (url.startsWith('https://slow')) await slow
        return ok(url)
      },
    })
    const shared = ['https://slow.example/0']
    const callers = Array.from({ length: 4 * OPEN_PER_SLOT }, () => f.fetchVtjscs(shared))
    const other = f.fetchVtjscs(urlsOf(5)).then(() => 'done')
    expect(await Promise.race([other, wait(1500).then(() => 'held up')])).toBe('done')
    free()
    await Promise.all(callers)
    expect(f.records()).toHaveLength(6)
  })

  test('a URL already fetched does not wait for its host', async () => {
    const f = fetcher({
      fetch: async (url) => {
        if (!url.endsWith('/first')) await wait(20)
        return ok(url)
      },
    })
    await f.fetchVtjscs(['https://h0.example/first'])
    const queue = f.fetchVtjscs(urlsOf(50)).then(() => 'queue')
    expect(await Promise.race([queue, f.fetchVtjscs(['https://h0.example/first']).then(() => 'fetched')])).toBe(
      'fetched'
    )
    await queue
  })

  test('a level ends only when the fetches it shares have ended', async () => {
    let ended = 0
    const f = fetcher({
      concurrency: 4,
      perHost: 2,
      fetch: async (url) => {
        await wait(30)
        ended++
        return ok(url)
      },
    })
    const urls = urlsOf(20, 4)
    const first = f.fetchVtjscs(urls)
    await wait(10)
    await f.fetchVtjscs([...urls].reverse())
    expect(ended).toBe(20)
    await first
  })
})
