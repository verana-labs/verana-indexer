import { ProxyClient, parseLowestHeight } from '../../../../src/core/proxy/client'
import { BASE, fakeTransport, json, segmentFor } from './helpers'

const make = (handler: Parameters<typeof fakeTransport>[0], extra: Record<string, unknown> = {}) => {
  const f = fakeTransport(handler)
  return {
    client: new ProxyClient({
      segmentFor,
      urls: { c1: BASE },
      processedHeight: () => 1000,
      transport: f.transport,
      ...extra,
    }),
    calls: f.calls,
  }
}

describe('earliestProxyHeight', () => {
  it('A8 returns the initial height when the probe succeeds', async () => {
    const { client, calls } = make(() => json({ params: {} }))
    expect(await client.earliestProxyHeight(7)).toBe(7)
    expect(calls).toEqual([{ url: `${BASE}/td/v1/params`, height: '7' }])
  })

  it('A8 returns N from a "lowest height is N" error', async () => {
    const { client } = make(() =>
      json({ code: 2, message: 'height 7 is not available, lowest height is 150: invalid request' }, 500)
    )
    expect(await client.earliestProxyHeight(7)).toBe(150)
  })

  it('A8 returns null for any other error', async () => {
    const a = make(() => json({ code: 2, message: 'internal' }, 500))
    expect(await a.client.earliestProxyHeight(7)).toBeNull()
    const b = make(() => {
      throw new Error('down')
    })
    expect(await b.client.earliestProxyHeight(7)).toBeNull()
    const c = make(() => json({ code: 5, message: 'not found' }, 404))
    expect(await c.client.earliestProxyHeight(7)).toBeNull()
  })

  it('A8 returns null without a node URL for the segment', async () => {
    const f = fakeTransport(() => json({}))
    const client = new ProxyClient({ segmentFor, urls: {}, processedHeight: () => 1000, transport: f.transport })
    expect(await client.earliestProxyHeight(7)).toBeNull()
    expect(f.calls).toHaveLength(0)
  })

  it('A8 caches the answer for 5 minutes, failures included', async () => {
    let t = 0
    let fail = true
    const { client, calls } = make(() => (fail ? json({ message: 'x' }, 500) : json({})), { now: () => t })
    expect(await client.earliestProxyHeight(7)).toBeNull()
    fail = false
    t = 299999
    expect(await client.earliestProxyHeight(7)).toBeNull()
    expect(calls).toHaveLength(1)
    t = 300000
    expect(await client.earliestProxyHeight(7)).toBe(7)
    expect(calls).toHaveLength(2)
  })

  it('A8 caches per initial height', async () => {
    const { client, calls } = make(() => json({}))
    await client.earliestProxyHeight(7)
    await client.earliestProxyHeight(9)
    expect(calls).toHaveLength(2)
  })

  it('A8 shares one probe between concurrent callers', async () => {
    const { client, calls } = make(() => json({}))
    await Promise.all([client.earliestProxyHeight(7), client.earliestProxyHeight(7)])
    expect(calls).toHaveLength(1)
  })

  it('parses the lowest height from a message', () => {
    expect(parseLowestHeight('height 1 is not available, lowest height is 42')).toBe(42)
    expect(parseLowestHeight('something else')).toBeNull()
  })
})

const PRUNED_MESSAGE =
  'codespace sdk code 38: not found: failed to load state at height 7; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 900)'

// a node that keeps the states from `from` on
const prunedBefore = (from: number) => (call: { height?: string }) =>
  Number(call.height) >= from ? json({ params: {} }) : json({ code: 2, message: PRUNED_MESSAGE }, 500)

describe('earliestProxyHeight on a pruned node (A8b)', () => {
  const latest = (n: number | null) => async () => n

  test.each([8, 9, 450, 899, 900])('finds the first retained height %i', async (from) => {
    const { client, calls } = make(prunedBefore(from))
    expect(await client.earliestProxyHeight(7, latest(900))).toBe(from)
    // the probe, the check of the latest height, then about log2 of the range
    expect(calls.length).toBeLessThanOrEqual(2 + Math.ceil(Math.log2(900 - 7)))
    expect(calls[0].height).toBe('7')
  })

  test('the search only asks for heights between the initial height and the latest', async () => {
    const { client, calls } = make(prunedBefore(300))
    await client.earliestProxyHeight(7, latest(900))
    for (const c of calls) expect(Number(c.height)).toBeGreaterThanOrEqual(7)
    for (const c of calls) expect(Number(c.height)).toBeLessThanOrEqual(900)
  })

  test('an archive node needs one probe and never asks for the latest height', async () => {
    let asked = 0
    const { client, calls } = make(() => json({ params: {} }))
    expect(
      await client.earliestProxyHeight(7, async () => {
        asked++
        return 900
      })
    ).toBe(7)
    expect(calls).toHaveLength(1)
    expect(asked).toBe(0)
  })

  test('null when the latest height is unknown or not above the initial height', async () => {
    const a = make(prunedBefore(300))
    expect(await a.client.earliestProxyHeight(7, latest(null))).toBeNull()
    expect(a.calls).toHaveLength(1)
    const b = make(prunedBefore(300))
    expect(await b.client.earliestProxyHeight(7, latest(7))).toBeNull()
  })

  test('null without a latest height source: the pruned answer has no lowest height', async () => {
    const { client } = make(prunedBefore(300))
    expect(await client.earliestProxyHeight(7)).toBeNull()
  })

  test('null when the node has no state at the latest height either', async () => {
    const { client } = make(prunedBefore(1000))
    expect(await client.earliestProxyHeight(7, latest(900))).toBeNull()
  })

  test('null when an answer in the search is not a verdict, and the search stops', async () => {
    let n = 0
    const { client, calls } = make((call) =>
      ++n === 4 ? json({ code: 2, message: 'internal' }, 500) : prunedBefore(300)(call)
    )
    expect(await client.earliestProxyHeight(7, latest(900))).toBeNull()
    expect(calls).toHaveLength(4)
  })

  test('a "lowest height is N" answer still wins and starts no search', async () => {
    let asked = 0
    const { client, calls } = make(() => json({ code: 2, message: 'lowest height is 150' }, 500))
    expect(
      await client.earliestProxyHeight(7, async () => {
        asked++
        return 900
      })
    ).toBe(150)
    expect(asked).toBe(0)
    expect(calls).toHaveLength(1)
  })

  test('the result is cached for 5 minutes, searches included', async () => {
    let t = 0
    const { client, calls } = make(prunedBefore(300), { now: () => t })
    expect(await client.earliestProxyHeight(7, latest(900))).toBe(300)
    const used = calls.length
    t = 299999
    expect(await client.earliestProxyHeight(7, latest(900))).toBe(300)
    expect(calls).toHaveLength(used)
    t = 300000
    expect(await client.earliestProxyHeight(7, latest(900))).toBe(300)
    expect(calls.length).toBeGreaterThan(used)
  })

  test('concurrent callers share one search', async () => {
    const { client, calls } = make(prunedBefore(300))
    const [a, b] = await Promise.all([
      client.earliestProxyHeight(7, latest(900)),
      client.earliestProxyHeight(7, latest(900)),
    ])
    expect([a, b]).toEqual([300, 300])
    const once = calls.length
    const solo = make(prunedBefore(300))
    await solo.client.earliestProxyHeight(7, latest(900))
    expect(once).toBe(solo.calls.length)
  })

  test('a pruned answer does not open the breaker', async () => {
    const { client } = make(prunedBefore(899), { breakerThreshold: 2 })
    expect(await client.earliestProxyHeight(7, latest(900))).toBe(899)
  })
})
