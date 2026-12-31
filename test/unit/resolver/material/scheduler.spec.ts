// The turns of the hosts under the two caps
import { describe, expect, test } from '@jest/globals'
import { OPEN_PER_SLOT, Scheduler } from '../../../../src/resolver/material/scheduler'

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

describe('the scheduler', () => {
  test('the caps hold, and every task runs', async () => {
    const s = new Scheduler(5, 2)
    const active = new Map<string, number>()
    let most = 0
    let mostOfHost = 0
    const one = (host: string) =>
      s.run(host, async () => {
        active.set(host, (active.get(host) ?? 0) + 1)
        mostOfHost = Math.max(mostOfHost, active.get(host) as number)
        most = Math.max(
          most,
          [...active.values()].reduce((a, b) => a + b, 0)
        )
        await sleep(1)
        active.set(host, (active.get(host) as number) - 1)
        return host
      })
    const hosts = Array.from({ length: 60 }, (_, i) => `h${i % 4}`)
    expect(await Promise.all(hosts.map(one))).toEqual(hosts)
    expect(most).toBe(5)
    expect(mostOfHost).toBe(2)
  })

  test('hosts take turns: a long line does not hold back another host', async () => {
    const s = new Scheduler(1, 1)
    const order: string[] = []
    const one = (host: string) => s.run(host, async () => void order.push(host))
    await Promise.all([...Array.from({ length: 5 }, () => one('a')), one('b'), one('c')])
    expect(order.slice(0, 4).sort()).toEqual(['a', 'a', 'b', 'c'])
    expect(order).toHaveLength(7)
  })

  test('a failed task gives its place back', async () => {
    const s = new Scheduler(1, 1)
    const failed = s.run('a', () => Promise.reject(new Error('no')))
    const next = s.run('a', async () => 'yes')
    await expect(failed).rejects.toThrow('no')
    expect(await next).toBe('yes')
  })

  test('a task that takes long gives its slot to the next, up to the number that may run at once', async () => {
    const s = new Scheduler(1, 1, 10)
    let running = 0
    let most = 0
    const one = () =>
      s.run('a', async () => {
        most = Math.max(most, ++running)
        await sleep(300)
        running--
      })
    await Promise.all(Array.from({ length: 12 }, one))
    expect(most).toBe(OPEN_PER_SLOT)
  })

  test('a very long line of many hosts is served in time', async () => {
    const s = new Scheduler(8, 1)
    const started = performance.now()
    await Promise.all(Array.from({ length: 50_000 }, (_, i) => s.run(`h${i % 5000}`, async () => {})))
    expect(performance.now() - started).toBeLessThan(5000)
  })

  test('each runs a task for every item, the hosts taking turns with the tasks of other callers', async () => {
    const s = new Scheduler(1, 1)
    const order: string[] = []
    const task = async (item: string) => void order.push(item)
    const host = (item: string) => item[0]
    await Promise.all([
      s.each(['a1', 'a2', 'a3', 'b1'], host, task),
      s.run('a', () => task('a4')),
      s.each(['c1', 'a5'], host, task),
      s.each([], host, task),
    ])
    expect(order.filter((o) => o[0] === 'a')).toEqual(['a1', 'a2', 'a3', 'a4', 'a5'])
    expect(order.slice(0, 4).sort()).toEqual(['a1', 'a2', 'b1', 'c1'])
    expect(order).toHaveLength(7)
  })

  test('each makes the task of an item only when it starts, and none once one has failed', async () => {
    const s = new Scheduler(2, 2)
    let made = 0
    const failed = s.each(
      Array.from({ length: 1000 }, (_, i) => `${i}`),
      () => 'a',
      async () => {
        if (++made === 5) throw new Error('no')
        await sleep(1)
      }
    )
    expect(made).toBe(2)
    await expect(failed).rejects.toThrow('no')
    await sleep(20)
    expect(made).toBeLessThan(10)
    expect(await s.run('a', async () => 'yes')).toBe('yes')
  })
})
