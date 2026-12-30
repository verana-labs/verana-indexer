// Requests at one head share the evaluation of an entry that is under way
import { describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../../src/api/framework'
import { derivedOf } from '../../../../src/api/trust'
import { overrideOpenResolver } from '../../../helper/trust_open'

jest.mock('../../../../src/resolver/whitelist', () => ({ ecsWhitelistAt: async () => null }))

const ctxAt = (config: object, height: number): RouteCtx =>
  ({
    config,
    height,
    view: { current: true, segment: { seq: 0 } },
    db: {},
    signal: new AbortController().signal,
  }) as unknown as RouteCtx

describe('head cache', () => {
  test('two requests evaluate an entry once, and a later one reads it', async () => {
    const config = {}
    const evaluated: string[] = []
    let release: () => void = () => undefined
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    overrideOpenResolver(async () => {
      return {
        cx: { entry: async (id: string) => ({ currentVid: `did:web:${id}.test` }) },
        trustedOf: async (id: string) => {
          evaluated.push(id)
          await gate
          return true
        },
        namesOf: async () => null,
      } as never
    })
    try {
      const a = derivedOf(ctxAt(config, 20), ['1', '2'])
      const b = derivedOf(ctxAt(config, 20), ['2', '3'])
      await new Promise((resolve) => setTimeout(resolve, 5))
      release()
      const [ra, rb] = await Promise.all([a, b])
      expect(ra.get('2')?.trusted).toBe(true)
      expect(rb.get('2')?.trusted).toBe(true)
      expect(rb.get('3')?.vid).toBe('did:web:3.test')
      expect([...evaluated].sort()).toEqual(['1', '2', '3'])
      await derivedOf(ctxAt(config, 20), ['1', '2', '3'])
      expect(evaluated).toHaveLength(3)
    } finally {
      overrideOpenResolver(null)
    }
  })

  test('a request that fails leaves the others to evaluate for themselves', async () => {
    const config = {}
    let first = true
    overrideOpenResolver(async () => {
      return {
        cx: { entry: async () => ({ currentVid: 'did:web:a.test' }) },
        trustedOf: async () => {
          if (first) {
            first = false
            await new Promise((resolve) => setTimeout(resolve, 5))
            throw new Error('the request ended')
          }
          return true
        },
        namesOf: async () => null,
      } as never
    })
    try {
      const a = derivedOf(ctxAt(config, 30), ['9']).catch((e) => e)
      const b = derivedOf(ctxAt(config, 30), ['9'])
      expect(await a).toBeInstanceOf(Error)
      expect((await b).get('9')?.trusted).toBe(true)
    } finally {
      overrideOpenResolver(null)
    }
  })
})
