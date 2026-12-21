// List Presented Credentials keeps the result of an entry for the head: one evaluation per stamp
import { describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../../src/api/framework'
import { headStamp, presentedMemo } from '../../../../src/api/trust/cache'

jest.mock('../../../../src/resolver/whitelist', () => ({ ecsWhitelistAt: async () => null }))

const ctxAt = (config: object, height: number, current = true): RouteCtx =>
  ({ config, height, view: { current, segment: { seq: 0 } }, db: {} }) as unknown as RouteCtx

const memoAt = async (config: object, height: number) => {
  const ctx = ctxAt(config, height)
  return presentedMemo(ctx, await headStamp(ctx))
}

describe('presented memo', () => {
  test('requests at one stamp share one evaluation per key, and a new stamp starts again', async () => {
    const config = {}
    let runs = 0
    const work = async (): Promise<number> => {
      runs++
      await new Promise((resolve) => setTimeout(resolve, 2))
      return runs
    }
    const a = await memoAt(config, 10)
    const b = await memoAt(config, 10)
    const [x, y] = await Promise.all([a?.('k\0', work), b?.('k\0', work)])
    expect(runs).toBe(1)
    expect(x).toBe(y)
    await a?.('other', work)
    expect(runs).toBe(2)
    expect(await b?.('k\0', work)).toBe(x)
    const next = await memoAt(config, 11)
    expect(await next?.('k\0', work)).toBe(3)
  })

  test('a failure is not kept', async () => {
    const config = {}
    const memo = await memoAt(config, 20)
    await expect(memo?.('k', async () => Promise.reject(new Error('stopped')))).rejects.toThrow('stopped')
    expect(await memo?.('k', async () => 7)).toBe(7)
  })

  test('a request older than the cached stamp, and a past block, evaluate for themselves', async () => {
    const config = {}
    await memoAt(config, 40)
    expect(await memoAt(config, 39)).toBeUndefined()
    const past = ctxAt(config, 40, false)
    expect(presentedMemo(past, await headStamp(past))).toBeUndefined()
  })
})
