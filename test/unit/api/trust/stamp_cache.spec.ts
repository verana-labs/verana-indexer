// The cache keeps the last few stamps side by side: a head and pinned blocks share their values and evaluations
import { describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../../src/api/framework'
import { derivedOf } from '../../../../src/api/trust'
import { envelopeCache, MAX_STAMPS, presentedMemo, selectionCache, stampOf } from '../../../../src/api/trust/cache'
import { overrideOpenResolver } from '../../../helper/trust_open'

jest.mock('../../../../src/resolver/whitelist', () => ({
  ecsWhitelistAt: async (db: { whitelist: number }) => ({ fromHeight: db.whitelist }),
}))

interface At {
  height: number
  current?: boolean
  segment?: number
  whitelist?: number
}

const ctxAt = (config: object, at: At, signal = new AbortController().signal): RouteCtx =>
  ({
    config,
    signal,
    height: at.height,
    view: { current: at.current ?? false, segment: { seq: at.segment ?? 0 } },
    db: { whitelist: at.whitelist ?? 0 },
  }) as unknown as RouteCtx

// every evaluation is recorded as `height:whitelist:id`, and the verdict says where it was made
function evaluator(log: string[], gate: Promise<void> = Promise.resolve()): void {
  overrideOpenResolver(async (ctx) => {
    const at = `${ctx.height}:${(ctx.db as unknown as { whitelist: number }).whitelist}`
    return {
      cx: { entry: async (id: string) => ({ currentVid: `did:web:${id}.test` }) },
      trustedOf: async (id: string) => {
        log.push(`${at}:${id}`)
        await gate
        return at === '11:0'
      },
      namesOf: async () => null,
    } as never
  })
}

describe('stamp cache', () => {
  test('a pinned block and the head keep their values side by side', async () => {
    const config = {}
    const log: string[] = []
    evaluator(log)
    try {
      await derivedOf(ctxAt(config, { height: 10 }), ['1', '2'])
      await derivedOf(ctxAt(config, { height: 11, current: true }), ['1'])
      expect(log).toEqual(['10:0:1', '10:0:2', '11:0:1'])
      expect((await derivedOf(ctxAt(config, { height: 10 }), ['1', '2'])).get('2')?.trusted).toBe(false)
      expect((await derivedOf(ctxAt(config, { height: 11, current: true }), ['1'])).get('1')?.trusted).toBe(true)
      expect(log).toHaveLength(3)
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('requests at one pinned block behind the head share an evaluation under way', async () => {
    const config = {}
    const log: string[] = []
    let release: () => void = () => undefined
    evaluator(
      log,
      new Promise<void>((resolve) => {
        release = resolve
      })
    )
    try {
      const a = derivedOf(ctxAt(config, { height: 5 }), ['1', '2'])
      const b = derivedOf(ctxAt(config, { height: 5 }), ['2', '3'])
      await new Promise((resolve) => setTimeout(resolve, 5))
      release()
      await Promise.all([a, b])
      expect([...log].sort()).toEqual(['5:0:1', '5:0:2', '5:0:3'])
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('a passed deadline starts no further batch', async () => {
    const config = { retryAfterSeconds: 7 }
    const log: string[] = []
    const stop = new AbortController()
    let release: () => void = () => undefined
    evaluator(
      log,
      new Promise<void>((resolve) => {
        release = resolve
      })
    )
    try {
      const ids = Array.from({ length: 1025 }, (_, i) => String(i + 1))
      const run = derivedOf(ctxAt(config, { height: 5 }, stop.signal), ids)
      const failed = expect(run).rejects.toMatchObject({ status: 503 })
      await new Promise((resolve) => setTimeout(resolve, 20))
      stop.abort()
      release()
      await failed
      expect(log).toHaveLength(512)
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('a value is never served for another segment, height or whitelist version', async () => {
    const config = {}
    const log: string[] = []
    evaluator(log)
    try {
      await derivedOf(ctxAt(config, { height: 10 }), ['1'])
      await derivedOf(ctxAt(config, { height: 11 }), ['1'])
      await derivedOf(ctxAt(config, { height: 10, whitelist: 3 }), ['1'])
      await derivedOf(ctxAt(config, { height: 10, segment: 1 }), ['1'])
      expect(log).toEqual(['10:0:1', '11:0:1', '10:3:1', '10:0:1'])
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('the least recently used stamp is dropped first', async () => {
    const config = {}
    const log: string[] = []
    evaluator(log)
    try {
      for (let h = 1; h <= MAX_STAMPS; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      await derivedOf(ctxAt(config, { height: 1 }), ['1'])
      await derivedOf(ctxAt(config, { height: MAX_STAMPS + 1 }), ['1'])
      expect(log).toHaveLength(MAX_STAMPS + 1)
      log.length = 0
      for (let h = 3; h <= MAX_STAMPS + 1; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      await derivedOf(ctxAt(config, { height: 1 }), ['1'])
      expect(log).toEqual([])
      await derivedOf(ctxAt(config, { height: 2 }), ['1'])
      expect(log).toEqual(['2:0:1'])
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('a client cycling through past blocks leaves the values of the head in place', async () => {
    const config = {}
    const log: string[] = []
    evaluator(log)
    try {
      await derivedOf(ctxAt(config, { height: 100, current: true }), ['1'])
      for (let h = 1; h <= 10; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      log.length = 0
      await derivedOf(ctxAt(config, { height: 100, current: true }), ['1'])
      for (let h = 10 - (MAX_STAMPS - 2); h <= 10; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      expect(log).toEqual([])
      await derivedOf(ctxAt(config, { height: 10 - (MAX_STAMPS - 1) }), ['1'])
      expect(log).toHaveLength(1)
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('when the head moves, the stamp of the old head can be dropped', async () => {
    const config = {}
    const log: string[] = []
    evaluator(log)
    try {
      await derivedOf(ctxAt(config, { height: 100, current: true }), ['1'])
      await derivedOf(ctxAt(config, { height: 101, current: true }), ['1'])
      for (let h = 1; h <= MAX_STAMPS; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      log.length = 0
      await derivedOf(ctxAt(config, { height: 101, current: true }), ['1'])
      expect(log).toEqual([])
      await derivedOf(ctxAt(config, { height: 100 }), ['1'])
      expect(log).toEqual(['100:0:1'])
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('a write under a stamp that was dropped is not served later', async () => {
    const config = {}
    const log: string[] = []
    let release: () => void = () => undefined
    evaluator(
      log,
      new Promise<void>((resolve) => {
        release = resolve
      })
    )
    try {
      const slow = derivedOf(ctxAt(config, { height: 1 }), ['1'])
      await new Promise((resolve) => setTimeout(resolve, 5))
      release()
      for (let h = 2; h <= MAX_STAMPS + 1; h++) await derivedOf(ctxAt(config, { height: h }), ['1'])
      await slow
      log.length = 0
      await derivedOf(ctxAt(config, { height: 1 }), ['1'])
      expect(log).toEqual(['1:0:1'])
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('envelopes, selections and presented results follow the same stamps', async () => {
    const config = {}
    const at = async (height: number) => {
      const ctx = ctxAt(config, { height })
      const stamp = await stampOf(ctx)
      return {
        envelopes: envelopeCache(ctx, stamp),
        selections: selectionCache(ctx, stamp),
        memo: presentedMemo(ctx, stamp),
      }
    }
    const first = await at(1)
    first.envelopes.put('k', { a: 1 })
    first.selections.put('k', '{1}')
    let runs = 0
    const work = async (): Promise<number> => ++runs
    await first.memo('k', work)
    const second = await at(2)
    expect(second.envelopes.get('k')).toBeUndefined()
    expect(second.selections.get('k')).toBeUndefined()
    expect(await second.memo('k', work)).toBe(2)
    const again = await at(1)
    expect(again.envelopes.get('k')).toEqual({ a: 1 })
    expect(again.selections.get('k')).toBe('{1}')
    expect(await again.memo('k', work)).toBe(1)
    for (let h = 3; h <= MAX_STAMPS + 2; h++) await at(h)
    first.envelopes.put('late', { a: 2 })
    first.selections.put('late', null)
    expect(await first.memo('late', work)).toBe(3)
    const back = await at(1)
    expect(back.envelopes.get('k')).toBeUndefined()
    expect(back.envelopes.get('late')).toBeUndefined()
    expect(back.selections.get('late')).toBeUndefined()
    expect(await back.memo('late', work)).toBe(4)
  })
})
