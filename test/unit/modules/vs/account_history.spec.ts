import { describe, expect, test } from '@jest/globals'
import { type AccountWindow, matchesAt } from '../../../../src/modules/vs/account_history'

const w = (from: number, until: number | null): AccountWindow => ({ entry: 1, account: 'verana1a', from, until })

describe('matchesAt', () => {
  test('from the first block held to one block after the last', () => {
    expect(matchesAt(w(10, 19), 9)).toBe(false)
    expect(matchesAt(w(10, 19), 10)).toBe(true)
    expect(matchesAt(w(10, 19), 19)).toBe(true)
    expect(matchesAt(w(10, 19), 20)).toBe(true)
    expect(matchesAt(w(10, 19), 21)).toBe(false)
  })

  test('a window still open has no end', () => {
    expect(matchesAt(w(10, null), 10)).toBe(true)
    expect(matchesAt(w(10, null), 1_000_000)).toBe(true)
    expect(matchesAt(w(10, null), 9)).toBe(false)
  })
})
