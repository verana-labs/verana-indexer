// A request still evaluating at one head must not leave its values in the cache of the next head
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
  test('a value derived for block 10 is not served at block 11', async () => {
    const config = {}
    let release: () => void = () => undefined
    const slow = new Promise<void>((resolve) => {
      release = resolve
    })
    overrideOpenResolver(async (ctx) => {
      const at = ctx.height
      return {
        cx: { entry: async () => ({ currentVid: 'did:web:a.test' }) },
        trustedOf: async () => {
          if (at === 10) await slow
          return at === 11
        },
        namesOf: async () => null,
      } as never
    })
    try {
      const first = derivedOf(ctxAt(config, 10), ['7'])
      await new Promise((resolve) => setTimeout(resolve, 5))
      expect((await derivedOf(ctxAt(config, 11), ['8'])).get('8')?.trusted).toBe(true)
      release()
      await first
      expect((await derivedOf(ctxAt(config, 11), ['7'])).get('7')?.trusted).toBe(true)
    } finally {
      overrideOpenResolver(null)
    }
  })
})
