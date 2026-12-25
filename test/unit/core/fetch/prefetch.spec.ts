import { HeightNotFound } from '../../../../src/core/fetch/errors'
import { BlockGuard } from '../../../../src/core/fetch/guard'
import { prefetchBlocks } from '../../../../src/core/fetch/prefetch'
import { collect, FakeSource } from './helpers'

const guard = () => new BlockGuard('test-1')

describe('prefetchBlocks', () => {
  it('yields every height in order', async () => {
    const out = await collect(
      prefetchBlocks(new FakeSource(), 5, 64, { guard: guard(), windowSize: 7, concurrency: 3 })
    )
    expect(out.map((b) => b.height)).toEqual(Array.from({ length: 60 }, (_, i) => 5 + i))
  })

  it('keeps height order when later windows finish first', async () => {
    const src = new FakeSource({ delay: (h) => (h <= 10 ? 15 : 0) })
    const out = await collect(prefetchBlocks(src, 1, 40, { guard: guard(), windowSize: 5, concurrency: 4 }))
    expect(out.map((b) => b.height)).toEqual(Array.from({ length: 40 }, (_, i) => 1 + i))
  })

  it('reads ahead of the consumer, bounded by the number of windows', async () => {
    const src = new FakeSource()
    const it = prefetchBlocks(src, 1, 1000, { guard: guard(), windowSize: 10, concurrency: 3, maxBytes: 1e12 })
    await it.next()
    await new Promise((r) => setTimeout(r, 20))
    expect(src.started.length).toBeGreaterThan(1)
    expect(src.started.length).toBeLessThanOrEqual(4)
    await it.return(undefined)
  })

  it('bounds bytes in flight and buffered', async () => {
    const src = new FakeSource({ pad: 10000, delay: () => 1 })
    const it = prefetchBlocks(src, 1, 1000, {
      guard: guard(),
      windowSize: 10,
      concurrency: 50,
      maxBytes: 250000,
      initialBlockBytes: 10000,
    })
    await it.next()
    await new Promise((r) => setTimeout(r, 50))
    // about 100 KB per window: 250 KB allows three windows, not fifty
    expect(src.started.length).toBeLessThanOrEqual(4)
    expect(src.started.length).toBeGreaterThanOrEqual(2)
    await it.return(undefined)
  })

  it('always keeps one window going when a window alone is above the byte bound', async () => {
    const src = new FakeSource({ pad: 5000 })
    const out = await collect(
      prefetchBlocks(src, 1, 30, { guard: guard(), windowSize: 10, concurrency: 4, maxBytes: 100 })
    )
    expect(out).toHaveLength(30)
  })

  it('releases the good prefix of a failing window, then throws', async () => {
    const src = new FakeSource({ fail: new Map([[13, new HeightNotFound(13, 'pruned')]]) })
    const seen: number[] = []
    const run = async () => {
      for await (const b of prefetchBlocks(src, 1, 40, { guard: guard(), windowSize: 5, concurrency: 4 }))
        seen.push(b.height)
    }
    await expect(run()).rejects.toThrow(HeightNotFound)
    expect(seen).toEqual(Array.from({ length: 12 }, (_, i) => 1 + i))
  })

  it('does not release a block above a missing height even when later windows were fetched', async () => {
    const src = new FakeSource({ fail: new Map([[6, new Error('boom')]]), delay: (h) => (h >= 11 ? 0 : 5) })
    const seen: number[] = []
    await expect(
      (async () => {
        for await (const b of prefetchBlocks(src, 1, 30, { guard: guard(), windowSize: 5, concurrency: 4 }))
          seen.push(b.height)
      })()
    ).rejects.toThrow('boom')
    expect(seen).toEqual([1, 2, 3, 4, 5])
  })

  it('throws ChainIdMismatch for a block of another chain', async () => {
    const src = new FakeSource({ chainId: 'other' })
    await expect(collect(prefetchBlocks(src, 1, 3, { guard: guard() }))).rejects.toThrow('chain id mismatch')
  })

  it('a guard refuses a height jump across two calls; a new segment gets a new guard', async () => {
    const g = guard()
    const first = await collect(prefetchBlocks(new FakeSource({ chainId: 'test-1' }), 1, 5, { guard: g }))
    await expect(collect(prefetchBlocks(new FakeSource(), 100, 103, { guard: g }))).rejects.toThrow('height gap')
    const second = await collect(
      prefetchBlocks(new FakeSource({ chainId: 'test-2' }), 100, 103, { guard: new BlockGuard('test-2', 100) })
    )
    expect([...first, ...second].map((b) => b.height)).toEqual([1, 2, 3, 4, 5, 100, 101, 102, 103])
  })

  it('stops launching windows when the consumer stops', async () => {
    const src = new FakeSource({ delay: () => 1 })
    const it = prefetchBlocks(src, 1, 100000, { guard: guard(), windowSize: 5, concurrency: 2 })
    await it.next()
    await it.return(undefined)
    const n = src.started.length
    await new Promise((r) => setTimeout(r, 30))
    expect(src.started.length).toBe(n)
  })

  it('yields nothing for an empty range', async () => {
    expect(await collect(prefetchBlocks(new FakeSource(), 5, 4, { guard: guard() }))).toEqual([])
  })
})
