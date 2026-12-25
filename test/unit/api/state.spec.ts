import { describe, expect, test } from '@jest/globals'
import { ApiError } from '../../../src/api/framework/errors'
import {
  type ApiState,
  gate,
  NO_HEARTBEAT,
  StateCache,
  statusHeaders,
  withHeartbeat,
} from '../../../src/api/framework/state'
import type { Db } from '../../../src/core/types'

const base = (over: Partial<ApiState> = {}): ApiState => ({
  isRunning: true,
  isCrawling: true,
  chainAppliedHeight: 10,
  processedHeight: 10,
  processedTimeNs: BigInt(1),
  processedAtNs: BigInt(1),
  heartbeatAtNs: null,
  nodeLatestHeight: null,
  historyComplete: true,
  vprId: 'v',
  stoppedAtNs: null,
  stoppedReason: null,
  lastError: null,
  materialFromHeight: null,
  segments: [
    {
      seq: 1,
      chainId: 'c',
      kind: 'FIRST',
      initialHeight: 1,
      genesisTimeNs: BigInt(0),
      genesisHash: null,
      lastHeight: null,
      vprId: 'v',
    },
  ],
  ...over,
})

const gateStatus = (state: ApiState, whenStopped = false): [number, number | null] | null => {
  try {
    gate(state, { whenStopped, retryAfterSeconds: 7 })
  } catch (e) {
    return [(e as ApiError).status, (e as ApiError).retryAfterSeconds]
  }
  return null
}

describe('503 rules', () => {
  test('B11 running with the initial height processed answers', () => {
    expect(gateStatus(base())).toBeNull()
  })

  test('A1 not running: 503 with Retry-After, except for a route that answers when stopped', () => {
    expect(gateStatus(base({ isRunning: false }))).toEqual([503, 7])
    expect(gateStatus(base({ isRunning: false }), true)).toBeNull()
  })

  test('B11 the initial height not processed: 503, also for the status route', () => {
    expect(gateStatus(base({ processedHeight: 0, chainAppliedHeight: 0 }))).toEqual([503, 7])
    expect(gateStatus(base({ processedHeight: 0, chainAppliedHeight: 0 }), true)).toEqual([503, 7])
    expect(gateStatus(base({ segments: [] }))).toEqual([503, 7])
    const later = base({ processedHeight: 100, segments: [{ ...base().segments[0], initialHeight: 101 }] })
    expect(gateStatus(later)).toEqual([503, 7])
  })

  test('crawling stopped still answers', () => {
    expect(gateStatus(base({ isCrawling: false, stoppedReason: 'fail-stop' }))).toBeNull()
  })
})

describe('status headers', () => {
  test('A7 running and crawling: two headers', () => {
    expect(statusHeaders(base())).toEqual({ 'X-Indexer-Status': 'running', 'X-Crawling-Status': 'active' })
  })

  test('B14 stopped: reason, error and stop time, one printable line each', () => {
    const headers = statusHeaders(
      base({
        isCrawling: false,
        stoppedReason: 'fail-stop',
        stoppedAtNs: BigInt(Date.UTC(2026, 11, 1, 16, 40, 0, 250)) * BigInt(1_000_000),
        lastError: { message: 'bad\nline é', timestamp: 't', service: 'apply' },
      })
    )
    expect(headers).toEqual({
      'X-Indexer-Status': 'running',
      'X-Crawling-Status': 'stopped',
      'X-Crawling-Reason': 'fail-stop',
      'X-Crawling-Error': 'bad line ?',
      'X-Crawling-Stopped-At': '2026-12-01T16:40:00.250Z',
    })
  })

  test('a stale last_error is not shown while crawling', () => {
    const headers = statusHeaders(base({ lastError: { message: 'old', timestamp: 't', service: 's' } }))
    expect(headers['X-Crawling-Error']).toBeUndefined()
  })

  test('not running', () => {
    expect(statusHeaders(base({ isRunning: false, isCrawling: false }))).toMatchObject({
      'X-Indexer-Status': 'stopped',
      'X-Crawling-Status': 'stopped',
    })
  })
})

// A db whose raw() returns the given state row each time and counts the reads
function fakeDb(rows: () => Record<string, unknown>) {
  const calls = { n: 0 }
  const db = {
    raw: async () => {
      calls.n++
      const row = rows()
      if (row.fail) throw Object.assign(new Error('down'), { code: 'ECONNREFUSED' })
      return { rows: [row] }
    },
  } as unknown as Db
  return { db, calls }
}

const row = (over: Record<string, unknown> = {}) => ({
  chain_applied_height: '5',
  processed_height: '5',
  processed_time_ns: '1',
  processed_at_ns: '1',
  history_complete: true,
  vpr_id: null,
  is_running: true,
  is_crawling: true,
  stopped_at: null,
  stopped_reason: null,
  last_error: null,
  material_from_height: null,
  segments: [
    {
      seq: 1,
      chain_id: 'c',
      kind: 'FIRST',
      initial_height: '1',
      genesis_time_ns: '1700000000000000000',
      genesis_hash: null,
      last_height: null,
      vpr_id: null,
    },
  ],
  ...over,
})

describe('state cache', () => {
  test('A of 1 s: one read serves the requests inside the window', async () => {
    let now = 1_000
    const { db, calls } = fakeDb(() => row())
    const cache = new StateCache(db, () => new Date(now), 1000, 5)
    const [a, b] = await Promise.all([cache.get(), cache.get()])
    expect(a).toBe(b)
    expect(calls.n).toBe(1)
    now += 999
    await cache.get()
    expect(calls.n).toBe(1)
    now += 2
    await cache.get()
    expect(calls.n).toBe(2)
  })

  test('maps the row: int8 as numbers and bigints', async () => {
    const { db } = fakeDb(() => row())
    const state = await new StateCache(db, () => new Date(0), 1000, 5).get()
    expect(state).toMatchObject({ processedHeight: 5, processedTimeNs: BigInt(1), isRunning: true })
    expect(state.segments[0]).toMatchObject({
      initialHeight: 1,
      genesisTimeNs: BigInt('1700000000000000000'),
      lastHeight: null,
    })
  })

  test('a notification clears it', async () => {
    const { db, calls } = fakeDb(() => row())
    const cache = new StateCache(db, () => new Date(0), 1000, 5)
    await cache.get()
    cache.invalidate()
    await cache.get()
    expect(calls.n).toBe(2)
  })

  test('a read in flight at the notification is not kept', async () => {
    let release: () => void = () => undefined
    const gateOpen = new Promise<void>((resolve) => {
      release = resolve
    })
    let calls = 0
    const db = {
      raw: async () => {
        calls++
        if (calls === 1) await gateOpen
        return { rows: [row({ processed_height: String(calls) })] }
      },
    } as unknown as Db
    const cache = new StateCache(db, () => new Date(0), 1000, 5)
    const first = cache.get()
    cache.invalidate()
    release()
    await first
    const second = await cache.get()
    expect(calls).toBe(2)
    expect(second.processedHeight).toBe(2)
  })

  test('B11 a failed read is a 503 and is not cached', async () => {
    let failing = true
    const { db, calls } = fakeDb(() => (failing ? { fail: true } : row()))
    const cache = new StateCache(db, () => new Date(0), 1000, 5)
    await expect(cache.get()).rejects.toMatchObject({ status: 503, retryAfterSeconds: 5 })
    failing = false
    expect((await cache.get()).processedHeight).toBe(5)
    expect(calls.n).toBe(2)
  })
})

describe('heartbeat of the applier', () => {
  const beatAt = (ms: number) => BigInt(ms) * BigInt(1_000_000)
  const at = (ms: number, interval = 1000) => ({ nowMs: ms, blockIntervalMs: interval })

  test('a beat inside max(3 intervals, 30 s) keeps crawling, the limit itself too', () => {
    const state = base({ heartbeatAtNs: beatAt(100_000) })
    expect(withHeartbeat(state, at(100_000))).toBe(state)
    expect(withHeartbeat(state, at(130_000))).toBe(state)
  })

  test('older than 30 s with a 1 s interval: not crawling, stopped at the last beat, reason no heartbeat', () => {
    const state = withHeartbeat(base({ heartbeatAtNs: beatAt(100_000) }), at(130_001))
    expect(state).toMatchObject({
      isCrawling: false,
      isRunning: true,
      stoppedAtNs: beatAt(100_000),
      stoppedReason: NO_HEARTBEAT,
    })
    expect(statusHeaders(state)).toEqual({
      'X-Indexer-Status': 'running',
      'X-Crawling-Status': 'stopped',
      'X-Crawling-Reason': 'no heartbeat',
      'X-Crawling-Stopped-At': '1970-01-01T00:01:40Z',
    })
  })

  test('the limit is three intervals when that is longer than 30 s', () => {
    const state = base({ heartbeatAtNs: beatAt(0) })
    expect(withHeartbeat(state, at(60_000, 20_000))).toBe(state)
    expect(withHeartbeat(state, at(60_001, 20_000)).isCrawling).toBe(false)
  })

  test('no beat ever written, or crawling already stopped: unchanged', () => {
    const none = base({ heartbeatAtNs: null })
    expect(withHeartbeat(none, at(10 ** 12))).toBe(none)
    const stopped = base({ isCrawling: false, stoppedReason: 'fail-stop', heartbeatAtNs: beatAt(0) })
    expect(withHeartbeat(stopped, at(10 ** 12))).toBe(stopped)
  })

  test('the cache applies it with its clock and interval', async () => {
    let now = 100_000
    const { db } = fakeDb(() => row({ heartbeat_at_ns: String(beatAt(100_000)) }))
    const cache = new StateCache(db, () => new Date(now), 1000, 5, 1000)
    expect((await cache.get()).isCrawling).toBe(true)
    now = 140_000
    const state = await cache.get()
    expect([state.isCrawling, state.stoppedReason]).toEqual([false, 'no heartbeat'])
  })
})
