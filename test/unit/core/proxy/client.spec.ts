import { ProxyClient } from '../../../../src/core/proxy/client'
import { createDeadline } from '../../../../src/core/proxy/deadline'
import { BASE, fakeTransport, json, never, segmentFor } from './helpers'

const make = (handler: Parameters<typeof fakeTransport>[0], extra: Record<string, unknown> = {}, processed = 1000) => {
  const f = fakeTransport(handler)
  const client = new ProxyClient({
    segmentFor,
    urls: { c1: BASE },
    processedHeight: () => processed,
    transport: f.transport,
    ...extra,
  })
  return { client, calls: f.calls }
}

describe('ProxyClient get', () => {
  it('X1 sends GET with the height header to base plus route', async () => {
    const { client, calls } = make(() => json({ a: 1 }))
    expect(await client.get('/vs/v1/get?id=7', 42)).toEqual({ a: 1 })
    expect(calls).toEqual([{ url: `${BASE}/vs/v1/get?id=7`, height: '42' }])
  })

  it('X2 returns null for a non-2xx answer', async () => {
    const { client } = make(() => json({ code: 2, message: 'boom' }, 500))
    expect(await client.get('/x', 5)).toBeNull()
  })

  it('X2 returns null for invalid JSON', async () => {
    const { client } = make(() => ({ status: 200, body: '<html>' }))
    expect(await client.get('/x', 5)).toBeNull()
  })

  it('X2 returns null when the transport throws', async () => {
    const { client } = make(() => {
      throw new Error('ECONNREFUSED')
    })
    expect(await client.get('/x', 5)).toBeNull()
  })

  it('X8 returns null after the per call timeout', async () => {
    const { client } = make(() => never(), { timeoutMs: 20 })
    const t0 = Date.now()
    expect(await client.get('/x', 5)).toBeNull()
    expect(Date.now() - t0).toBeLessThan(500)
  })

  it('X8 aborts the transport signal on timeout', async () => {
    let aborted = false
    const { client } = make(
      (_c, signal) =>
        new Promise(() => {
          signal?.addEventListener('abort', () => {
            aborted = true
          })
        }),
      { timeoutMs: 20 }
    )
    await client.get('/x', 5)
    expect(aborted).toBe(true)
  })

  it('X2 returns null for a node that does not hold the block', async () => {
    const { client } = make(() =>
      json({ code: 2, message: 'codespace sdk code 26: invalid height: cannot query with height in the future' }, 500)
    )
    expect(await client.get('/x', 5000)).toBeNull()
  })

  it('X8 get returns the NotFound case as null', async () => {
    const { client } = make(() => json({ code: 5, message: 'not found', details: [] }, 404))
    expect(await client.get('/x', 5)).toBeNull()
  })
})

describe('ProxyClient getOrNotFound', () => {
  it('X2 returns notFound with the node message for HTTP 404', async () => {
    const { client } = make(() => json({ code: 5, message: 'no beneficiaries', details: [] }, 404))
    expect(await client.getOrNotFound('/ac/v1/beneficiaries', 5)).toEqual({
      notFound: true,
      message: 'no beneficiaries',
    })
  })

  it('X2 returns notFound for gRPC code 5 in a non-404 body', async () => {
    const { client } = make(() => json({ code: 5, message: 'gone' }, 500))
    expect(await client.getOrNotFound('/x', 5)).toEqual({ notFound: true, message: 'gone' })
  })

  it('X2 returns null for other failures and the value on success', async () => {
    const failing = make(() => json({ code: 2, message: 'x' }, 500))
    expect(await failing.client.getOrNotFound('/x', 5)).toBeNull()
    const ok = make(() => json({ v: 1 }))
    expect(await ok.client.getOrNotFound('/x', 5)).toEqual({ v: 1 })
  })

  it('does not cache a notFound answer', async () => {
    const { client, calls } = make(() => json({ code: 5, message: 'gone' }, 404))
    await client.getOrNotFound('/x', 5)
    await client.getOrNotFound('/x', 5)
    expect(calls).toHaveLength(2)
  })
})

describe('ProxyClient concurrency', () => {
  it('X8 keeps at most 32 calls in flight by default and serves the rest first in first out', async () => {
    let inFlight = 0
    let max = 0
    const order: string[] = []
    const { client } = make(async (call) => {
      inFlight++
      max = Math.max(max, inFlight)
      order.push(call.url)
      await new Promise((r) => setTimeout(r, 5))
      inFlight--
      return json({})
    })
    await Promise.all(Array.from({ length: 80 }, (_, i) => client.get(`/r${i}`, 5)))
    expect(max).toBe(32)
    expect(order).toEqual(Array.from({ length: 80 }, (_, i) => `${BASE}/r${i}`))
  })

  it('X8 honours a configured concurrency', async () => {
    let inFlight = 0
    let max = 0
    const { client } = make(
      async () => {
        inFlight++
        max = Math.max(max, inFlight)
        await new Promise((r) => setTimeout(r, 2))
        inFlight--
        return json({})
      },
      { concurrency: 3 }
    )
    await Promise.all(Array.from({ length: 12 }, (_, i) => client.get(`/r${i}`, 5)))
    expect(max).toBe(3)
  })

  it('X8 runs at least one call at a time', async () => {
    const { client } = make(() => json({ a: 1 }), { concurrency: 0 })
    expect(client.concurrency).toBe(1)
    expect(await client.get('/r', 5)).toEqual({ a: 1 })
  })

  it('X8 frees the slot after a timeout', async () => {
    const { client } = make(() => never(), { concurrency: 1, timeoutMs: 10 })
    expect(await Promise.all([client.get('/a', 5), client.get('/b', 5)])).toEqual([null, null])
  })
})

describe('ProxyClient cache', () => {
  it('X8 caches successes for heights below the processed height', async () => {
    const { client, calls } = make(() => json({ v: 1 }), {}, 100)
    await client.get('/x', 99)
    expect(await client.get('/x', 99)).toEqual({ v: 1 })
    expect(calls).toHaveLength(1)
  })

  it('X8 does not cache the processed height or above', async () => {
    const { client, calls } = make(() => json({ v: 1 }), {}, 100)
    await client.get('/x', 100)
    await client.get('/x', 100)
    await client.get('/x', 150)
    await client.get('/x', 150)
    expect(calls).toHaveLength(4)
  })

  it('X8 keys the cache by route and height', async () => {
    const { client, calls } = make((c) => json({ h: c.height }), {}, 100)
    expect(await client.get('/x', 10)).toEqual({ h: '10' })
    expect(await client.get('/x', 11)).toEqual({ h: '11' })
    expect(await client.get('/y', 10)).toEqual({ h: '10' })
    expect(calls).toHaveLength(3)
  })

  it('X8 follows a processed height that moves', async () => {
    let processed = 10
    const f = fakeTransport(() => json({ v: 1 }))
    const client = new ProxyClient({
      segmentFor,
      urls: { c1: BASE },
      processedHeight: () => processed,
      transport: f.transport,
    })
    await client.get('/x', 20)
    await client.get('/x', 20)
    expect(f.calls).toHaveLength(2)
    processed = 21
    await client.get('/x', 20)
    await client.get('/x', 20)
    expect(f.calls).toHaveLength(3)
  })

  it('X8 never caches failures', async () => {
    let fail = true
    const { client, calls } = make(() => (fail ? json({ message: 'x' }, 500) : json({ v: 1 })), {}, 100)
    expect(await client.get('/x', 10)).toBeNull()
    fail = false
    expect(await client.get('/x', 10)).toEqual({ v: 1 })
    expect(calls).toHaveLength(2)
  })

  it('X8 evicts the least recently used entry beyond the bound', async () => {
    const { client, calls } = make(() => json({}), { cacheSize: 2 }, 100)
    await client.get('/a', 1)
    await client.get('/b', 1)
    await client.get('/a', 1)
    await client.get('/c', 1)
    expect(calls).toHaveLength(3)
    await client.get('/a', 1)
    expect(calls).toHaveLength(3)
    await client.get('/b', 1)
    expect(calls).toHaveLength(4)
  })
})

describe('ProxyClient circuit breaker', () => {
  const failing = () => json({ code: 2, message: 'internal' }, 500)

  it('X8 opens after 5 consecutive failures and stops calling', async () => {
    const t = 0
    const { client, calls } = make(failing, { now: () => t })
    for (let i = 0; i < 5; i++) await client.get(`/x${i}`, 5)
    expect(calls).toHaveLength(5)
    expect(await client.get('/x', 5)).toBeNull()
    expect(calls).toHaveLength(5)
  })

  it('X8 a success resets the failure count', async () => {
    let ok = false
    const { client, calls } = make(() => (ok ? json({}) : failing()))
    for (let i = 0; i < 4; i++) await client.get(`/x${i}`, 5)
    ok = true
    await client.get('/ok', 5)
    ok = false
    for (let i = 0; i < 4; i++) await client.get(`/y${i}`, 5)
    await client.get('/z', 5)
    expect(calls).toHaveLength(10)
  })

  it('X8 lets one probe through after the cooldown and closes on success', async () => {
    let t = 0
    let ok = false
    const { client, calls } = make(() => (ok ? json({ v: 1 }) : failing()), { now: () => t })
    for (let i = 0; i < 5; i++) await client.get(`/x${i}`, 5)
    t = 9999
    expect(await client.get('/x', 5)).toBeNull()
    expect(calls).toHaveLength(5)
    t = 10000
    ok = true
    expect(await client.get('/probe', 5)).toEqual({ v: 1 })
    expect(calls).toHaveLength(6)
    expect(await client.get('/after', 5)).toEqual({ v: 1 })
    expect(calls).toHaveLength(7)
  })

  it('X8 re-opens when the probe fails', async () => {
    let t = 0
    const { client, calls } = make(failing, { now: () => t })
    for (let i = 0; i < 5; i++) await client.get(`/x${i}`, 5)
    t = 10000
    await client.get('/probe', 5)
    expect(calls).toHaveLength(6)
    await client.get('/x', 5)
    expect(calls).toHaveLength(6)
    t = 20000
    await client.get('/probe2', 5)
    expect(calls).toHaveLength(7)
  })

  it('X8 lets only one probe through while it is in flight', async () => {
    let t = 0
    let release: () => void = () => {}
    let slow = false
    const { client, calls } = make(() => (slow ? new Promise((r) => (release = () => r(json({ v: 1 })))) : failing()), {
      now: () => t,
    })
    for (let i = 0; i < 5; i++) await client.get(`/x${i}`, 5)
    t = 10000
    slow = true
    const probe = client.get('/probe', 5)
    expect(await client.get('/other', 5)).toBeNull()
    expect(calls).toHaveLength(6)
    release()
    expect(await probe).toEqual({ v: 1 })
  })

  it('X8 uses the configured threshold and cooldown', async () => {
    let t = 0
    const { client, calls } = make(failing, { now: () => t, breakerThreshold: 2, breakerCooldownMs: 50 })
    await client.get('/a', 5)
    await client.get('/b', 5)
    await client.get('/c', 5)
    expect(calls).toHaveLength(2)
    t = 50
    await client.get('/d', 5)
    expect(calls).toHaveLength(3)
  })

  it('X8 timeouts count as failures', async () => {
    const { client, calls } = make(() => never(), { timeoutMs: 5, breakerThreshold: 2 })
    await client.get('/a', 5)
    await client.get('/b', 5)
    await client.get('/c', 5)
    expect(calls).toHaveLength(2)
  })

  it('X2 height-unavailable answers and notFound do not open the breaker', async () => {
    const answers = [
      json({ code: 2, message: 'codespace sdk code 26: invalid height: cannot query with height in the future' }, 500),
      json({ code: 5, message: 'gone' }, 404),
    ]
    const { client, calls } = make((c) => answers[Number(c.url.length) % 2])
    for (let i = 0; i < 20; i++) await client.get(`/${'x'.repeat(i)}`, 5)
    expect(calls).toHaveLength(20)
  })

  it('X2 a height whose state the node never held does not open the breaker', async () => {
    const message = 'failed to load state at height 1609; no commit info found (latest height: 1700)'
    const { client, calls } = make(() => json({ code: 2, message }, 500), { breakerThreshold: 2 })
    for (let i = 0; i < 6; i++) expect(await client.get(`/x?i=${i}`, 5)).toBeNull()
    expect(calls.length).toBe(6)
  })

  it('X2 a missing entry answered with HTTP 500 collections not found does not open the breaker', async () => {
    const { client, calls } = make(() =>
      json({ code: 13, message: 'collections: not found: key \'("a", "b")\' of type Grant', details: [] }, 500)
    )
    for (let i = 0; i < 20; i++) await client.get(`/x${i}`, 5)
    expect(calls).toHaveLength(20)
  })

  it('X8 keeps a breaker per node', async () => {
    const f = fakeTransport((c) => (c.url.startsWith('http://bad') ? failing() : json({ v: 1 })))
    const client = new ProxyClient({
      segmentFor: (h) => (h >= 100 ? { chainId: 'c2', initialHeight: 100 } : { chainId: 'c1', initialHeight: 1 }),
      urls: { c1: 'http://bad', c2: 'http://good' },
      processedHeight: () => 1000,
      transport: f.transport,
    })
    for (let i = 0; i < 5; i++) await client.get(`/x${i}`, 5)
    expect(await client.get('/x', 5)).toBeNull()
    expect(await client.get('/x', 150)).toEqual({ v: 1 })
  })
})

describe('ProxyClient deadline', () => {
  it('X8 returns null at once for a passed deadline without calling', async () => {
    let t = 0
    const deadline = createDeadline(100, () => t)
    const { client, calls } = make(() => json({ v: 1 }))
    expect(await client.get('/a', 5, { deadline })).toEqual({ v: 1 })
    t = 100
    expect(await client.get('/b', 5, { deadline })).toBeNull()
    expect(calls).toHaveLength(1)
  })

  it('X8 serves nothing from the cache once the deadline has passed', async () => {
    const deadline = createDeadline(0)
    const { client } = make(() => json({ v: 1 }))
    await client.get('/a', 5)
    expect(await client.get('/a', 5, { deadline })).toBeNull()
  })

  it('X8 drops queued calls whose deadline passes while they wait', async () => {
    let t = 0
    const deadline = createDeadline(100, () => t)
    const { client, calls } = make(
      async () => {
        await new Promise((r) => setTimeout(r, 10))
        t = 100
        return json({ v: 1 })
      },
      { concurrency: 1 }
    )
    const results = await Promise.all([client.get('/a', 5, { deadline }), client.get('/b', 5, { deadline })])
    expect(results).toEqual([{ v: 1 }, null])
    expect(calls).toHaveLength(1)
  })

  it('X8 cuts the call timeout to the time left', async () => {
    const deadline = createDeadline(30)
    const { client } = make(() => never(), { timeoutMs: 5000 })
    const t0 = Date.now()
    expect(await client.get('/a', 5, { deadline })).toBeNull()
    expect(Date.now() - t0).toBeLessThan(1000)
  })

  it('X8 createDeadline reports remaining time', () => {
    let t = 10
    const d = createDeadline(50, () => t)
    expect(d.remainingMs()).toBe(50)
    t = 40
    expect(d.remainingMs()).toBe(20)
    expect(d.expired()).toBe(false)
    t = 70
    expect(d.remainingMs()).toBe(0)
    expect(d.expired()).toBe(true)
  })
})

describe('ProxyClient segments', () => {
  const seg = (h: number) => {
    if (h >= 100) return { chainId: 'c2', initialHeight: 100 }
    if (h >= 1) return { chainId: 'c1', initialHeight: 1 }
    return undefined
  }

  it('X7 sends a height to the node of its segment', async () => {
    const f = fakeTransport(() => json({}))
    const client = new ProxyClient({
      segmentFor: seg,
      urls: { c1: 'http://old', c2: 'http://new' },
      processedHeight: () => 1000,
      transport: f.transport,
    })
    await client.get('/x', 99)
    await client.get('/x', 100)
    expect(f.calls.map((c) => c.url)).toEqual(['http://old/x', 'http://new/x'])
  })

  it('X7 returns null without a call for a segment with no URL', async () => {
    const f = fakeTransport(() => json({}))
    const client = new ProxyClient({
      segmentFor: seg,
      urls: { c2: 'http://new' },
      processedHeight: () => 1000,
      transport: f.transport,
    })
    expect(await client.get('/x', 50)).toBeNull()
    expect(f.calls).toHaveLength(0)
  })

  it('X7 returns null without a call for a height outside every segment', async () => {
    const f = fakeTransport(() => json({}))
    const client = new ProxyClient({
      segmentFor: seg,
      urls: { c1: 'http://old' },
      processedHeight: () => 1000,
      transport: f.transport,
    })
    expect(await client.get('/x', 0)).toBeNull()
    expect(f.calls).toHaveLength(0)
  })
})

describe('ProxyClient concurrent callers', () => {
  const slow =
    (body: unknown, ms = 20) =>
    () =>
      new Promise<ReturnType<typeof json>>((r) => setTimeout(() => r(json(body)), ms))

  it('X8 shares one node call among concurrent callers of the same route and height, also at the processed height', async () => {
    const { client, calls } = make(slow({ v: 1 }), {}, 100)
    const got = await Promise.all(Array.from({ length: 10 }, () => client.get('/x', 100)))
    expect(got).toEqual(Array.from({ length: 10 }, () => ({ v: 1 })))
    expect(calls).toHaveLength(1)
    await client.get('/x', 100)
    expect(calls).toHaveLength(2)
  })

  it('X8 does not share across routes or heights', async () => {
    const { client, calls } = make(slow({ v: 1 }), {}, 100)
    await Promise.all([client.get('/x', 100), client.get('/y', 100), client.get('/x', 99)])
    expect(calls).toHaveLength(3)
  })

  it('X8 gives a caller whose leader failed its own attempt', async () => {
    let n = 0
    const { client, calls } = make(
      () => new Promise((r) => setTimeout(() => r(++n === 1 ? json({ message: 'x' }, 500) : json({ v: n })), 10))
    )
    const [a, b] = await Promise.all([client.get('/x', 100), client.get('/x', 100)])
    expect(a).toBeNull()
    expect(b).toEqual({ v: 2 })
    expect(calls).toHaveLength(2)
  })

  it('X8 returns null to a waiting caller whose deadline passes before the shared answer', async () => {
    const { client, calls } = make(slow({ v: 1 }, 100))
    const leader = client.get('/x', 100)
    expect(await client.get('/x', 100, { deadline: createDeadline(5) })).toBeNull()
    expect(await leader).toEqual({ v: 1 })
    expect(calls).toHaveLength(1)
  })
})
