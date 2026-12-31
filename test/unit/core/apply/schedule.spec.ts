import { describe, expect, test } from '@jest/globals'
import { TickSchedule } from '../../../../src/core/apply/schedule'
import type { TickSource, Trx } from '../../../../src/core/types'

const source = (name: string, due: bigint | null, expiry = false): TickSource => ({
  name,
  expiry,
  nextDue: async () => due,
  run: async () => undefined,
})
const trx = {} as Trx
const n = (v: number) => BigInt(v)

describe('TickSchedule', () => {
  test('nothing is due before the min of the next due times, equal time is due', async () => {
    const s = new TickSchedule([source('a', n(10)), source('b', n(20)), source('c', null)])
    await s.reload(trx)
    expect(s.min()).toBe(n(10))
    expect(s.dueAt(n(9))).toEqual([])
    expect(s.dueAt(n(10)).map((x) => x.name)).toEqual(['a'])
    expect(s.dueAt(n(25)).map((x) => x.name)).toEqual(['a', 'b'])
  })

  test('expiry sources come first, then the others in registration order', async () => {
    const s = new TickSchedule([source('x', n(1)), source('y', n(1), true), source('z', n(1))])
    await s.reload(trx)
    expect(s.dueAt(n(5)).map((x) => x.name)).toEqual(['y', 'x', 'z'])
  })

  test('no sources, or no due time: min is null', async () => {
    const s = new TickSchedule([source('a', null)])
    expect(s.isLoaded()).toBe(false)
    await s.reload(trx)
    expect(s.isLoaded()).toBe(true)
    expect(s.min()).toBeNull()
    s.invalidate()
    expect(s.isLoaded()).toBe(false)
  })
})
