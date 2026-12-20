import { describe, expect, test } from '@jest/globals'
import { Loader } from '../../../../src/resolver/state/loader'

describe('Loader', () => {
  test('reads of one turn make one load, repeated keys included, absent keys get the fallback', async () => {
    const calls: string[][] = []
    const loader = new Loader<number>(
      async (keys) => {
        calls.push(keys)
        return new Map(keys.filter((k) => k !== 'c').map((k) => [k, k.length]))
      },
      () => -1
    )
    const out = await Promise.all([loader.get('a'), loader.get('bb'), loader.get('a'), loader.get('c')])
    expect(out).toEqual([1, 2, 1, -1])
    expect(calls).toEqual([['a', 'bb', 'c']])
  })

  test('a later turn is a new load', async () => {
    const calls: string[][] = []
    const loader = new Loader<string>(
      async (keys) => {
        calls.push(keys)
        return new Map(keys.map((k) => [k, k]))
      },
      () => ''
    )
    expect(await loader.get('a')).toBe('a')
    expect(await loader.get('b')).toBe('b')
    expect(calls).toEqual([['a'], ['b']])
  })

  test('a failed load rejects every reader of the batch and the next batch is not poisoned', async () => {
    let fail = true
    const loader = new Loader<string>(
      async (keys) => {
        if (fail) throw new Error('storage')
        return new Map(keys.map((k) => [k, k]))
      },
      () => ''
    )
    const settled = await Promise.allSettled([loader.get('a'), loader.get('b')])
    expect(settled.map((s) => s.status)).toEqual(['rejected', 'rejected'])
    fail = false
    expect(await loader.get('a')).toBe('a')
  })
})
