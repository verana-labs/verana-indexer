import { EventEmitter } from 'node:events'
import { afterEach, beforeEach, describe, expect, it, jest } from '@jest/globals'
import { clearConformanceCache, conformanceStats, conforms } from '../../../../src/resolver/eval/conformance'
import { conformsApart } from '../../../../src/resolver/eval/conformance_thread'

jest.setTimeout(60_000)

const D2020 = 'https://json-schema.org/draft/2020-12/schema'
const schema = JSON.stringify({
  $schema: D2020,
  properties: { a: { allOf: Array.from({ length: 200 }, (_, i) => ({ pattern: `a.{${999 - i}}b` })) } },
})
const long = 'a'.repeat(40_000)
const passes = { a: `${long}b` }
const fails = { a: long }

const ticksDuring = async <T>(work: Promise<T>): Promise<[T, number]> => {
  let ticks = 0
  const timer = setInterval(() => ticks++, 5)
  try {
    return [await work, ticks]
  } finally {
    clearInterval(timer)
  }
}

describe('a check that can take long', () => {
  beforeEach(clearConformanceCache)
  afterEach(() => {
    jest.restoreAllMocks()
  })

  it('leaves the process free and has the same result', async () => {
    const [result, ticks] = await ticksDuring(conformsApart(schema, passes, 'passes'))
    expect(result).toEqual({ ok: true })
    expect(ticks).toBeGreaterThan(20)
    expect(await conformsApart(schema, fails, 'fails')).toEqual({ ok: false })
    expect(conformanceStats.compiled).toBe(0)
    expect([conforms(schema, passes).ok, conforms(schema, fails).ok]).toEqual([true, false])
  })

  it('runs once for all who ask for the same at the same time', async () => {
    const one = conformsApart(schema, passes, 'passes')
    const start = performance.now()
    await one
    const alone = performance.now() - start
    const again = performance.now()
    expect(await Promise.all(Array.from({ length: 8 }, () => conformsApart(schema, passes, 'passes')))).toEqual(
      Array(8).fill({ ok: true })
    )
    expect(performance.now() - again).toBeLessThan(alone * 3)
  })

  it('holds the process only while it runs', async () => {
    const ports = () => process.getActiveResourcesInfo().filter((name) => name === 'MessagePort').length
    const idle = ports()
    const check = conformsApart(schema, passes, 'passes')
    expect(ports()).toBe(idle + 1)
    await check
    expect(ports()).toBe(idle)
  })

  it('a small one runs in place', async () => {
    const small = JSON.stringify({ $schema: D2020, required: ['a'] })
    expect(await conformsApart(small, { a: 1 }, 'small')).toEqual({ ok: true })
    expect(await conformsApart(small, { b: 1 }, 'other')).toEqual({ ok: false })
    expect(conformanceStats.compiled).toBe(1)
  })
})

describe('a thread that ends', () => {
  it('decides nothing, and the next check starts another', async () => {
    clearConformanceCache()
    await jest.isolateModulesAsync(async () => {
      const { conformsApart: apart } = await import('../../../../src/resolver/eval/conformance_thread')
      const cwd = jest.spyOn(process, 'cwd').mockReturnValue('/nowhere')
      await expect(apart(schema, passes, 'passes')).rejects.toThrow()
      cwd.mockRestore()
      expect(await apart(schema, passes, 'passes')).toEqual({ ok: true })
    })
  })

  class FakeThread extends EventEmitter {
    readonly posted: { id: number; credential: string }[] = []
    postMessage(message: { id: number; credential: string }): void {
      this.posted.push(message)
    }
    ref(): void {}
    unref(): void {}
  }

  // the module with threads that answer nothing by themselves
  async function withFakes(
    run: (apart: typeof conformsApart, threads: FakeThread[]) => Promise<void>,
    most = Number.POSITIVE_INFINITY
  ): Promise<void> {
    const threads: FakeThread[] = []
    await jest.isolateModulesAsync(async () => {
      jest.doMock('node:worker_threads', () => ({
        Worker: class extends FakeThread {
          constructor() {
            super()
            if (threads.length === most) throw new Error('no thread left')
            threads.push(this)
          }
        },
      }))
      const { conformsApart: apart } = await import('../../../../src/resolver/eval/conformance_thread')
      await run(apart, threads)
    })
    jest.dontMock('node:worker_threads')
  }

  it('fails the check it ran, and the others go to another one', async () => {
    await withFakes(async (apart, threads) => {
      const checks = Promise.allSettled([
        apart(schema, fails, 'a'),
        apart(schema, passes, 'b'),
        apart(schema, fails, 'c'),
      ])
      threads[0].emit('error', new Error('out of memory'))
      threads[0].emit('exit', 1)
      expect(threads[1].posted.map((check) => JSON.parse(check.credential))).toEqual([passes, fails])
      for (const { id, credential } of threads[1].posted) {
        threads[1].emit('message', { id, ok: credential === JSON.stringify(passes) })
      }
      expect(await checks).toMatchObject([
        { status: 'rejected', reason: { message: 'out of memory' } },
        { status: 'fulfilled', value: { ok: true } },
        { status: 'fulfilled', value: { ok: false } },
      ])
      expect(threads).toHaveLength(2)
    })
  })

  it('fails every check when no other one starts', async () => {
    await withFakes(async (apart, threads) => {
      const checks = Promise.allSettled([
        apart(schema, fails, 'a'),
        apart(schema, passes, 'b'),
        apart(schema, fails, 'c'),
      ])
      threads[0].emit('error', new Error('out of memory'))
      expect((await checks).map((check) => (check as PromiseRejectedResult).reason?.message)).toEqual([
        'out of memory',
        'no thread left',
        'no thread left',
      ])
    }, 1)
  })

  it('tells what it could not decide', async () => {
    await withFakes(async (apart, threads) => {
      const check = apart(schema, passes, 'a')
      threads[0].emit('message', { id: threads[0].posted[0].id, ok: false, undecided: true })
      expect(await check).toEqual({ ok: false, undecided: true })
    })
  })
})
