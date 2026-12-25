// List Presented Credentials keeps the result of an entry for the head: one evaluation per stamp
import { describe, expect, jest, test } from '@jest/globals'
import type { RouteCtx } from '../../../../src/api/framework'
import { presentedMemo, stampOf } from '../../../../src/api/trust/cache'

jest.mock('../../../../src/resolver/whitelist', () => ({ ecsWhitelistAt: async () => null }))

const ctxAt = (config: object, height: number, current = true): RouteCtx =>
  ({ config, height, view: { current, segment: { seq: 0 } }, db: {} }) as unknown as RouteCtx

const memoAt = async (config: object, height: number) => {
  const ctx = ctxAt(config, height)
  return presentedMemo(ctx, await stampOf(ctx))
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

  test('a request that waits for work that failed runs its own', async () => {
    const config = {}
    const a = await memoAt(config, 50)
    const b = await memoAt(config, 50)
    const first = a?.('k', async () => {
      await new Promise((resolve) => setTimeout(resolve, 2))
      throw new Error('stopped')
    })
    const second = b?.('k', async () => 9)
    await expect(first).rejects.toThrow('stopped')
    expect(await second).toBe(9)
  })

  test('a block behind the head keeps its own results next to the head', async () => {
    const config = {}
    const head = await memoAt(config, 40)
    expect(await head('k', async () => 1)).toBe(1)
    const past = ctxAt(config, 39, false)
    const behind = presentedMemo(past, await stampOf(past))
    expect(await behind('k', async () => 2)).toBe(2)
    expect(await behind('k', async () => 3)).toBe(2)
    expect(await head('k', async () => 4)).toBe(1)
  })
})
