import { describe, expect, test } from '@jest/globals'
import { storedNs, timeOf, timeText } from '../../../../src/modules/_values'
import { versionRowOf } from '../../../../src/modules/gf/check_acceptance'

const SEC = 1000000000n
const T = 1764597200n * SEC

describe('time values shared by the gf readers', () => {
  test('a stored time is nanoseconds, null stays null', () => {
    expect(storedNs(T.toString())).toBe(T)
    expect(storedNs(T)).toBe(T)
    expect(storedNs(null)).toBeNull()
    expect(storedNs(undefined)).toBeNull()
  })

  test('a stored time or nanoseconds are written in whole seconds', () => {
    expect(timeText(T.toString())).toBe('2025-12-01T13:53:20Z')
    expect(timeText(T + 999999999n)).toBe('2025-12-01T13:53:20Z')
    expect(timeText(null)).toBeNull()
  })

  test('an exported time is nanoseconds and the year 1 is unset', () => {
    expect(timeOf('2025-12-01T13:53:20Z')).toBe(T)
    expect(timeOf('0001-01-01T00:00:00Z')).toBeNull()
    expect(timeOf(null)).toBeNull()
  })

  test('a version row reads a stored row and the fields of a version alike', () => {
    const row = { version: 2, active_since: T.toString(), acceptance_deadline: null }
    expect(versionRowOf('8', row)).toEqual({ gfvId: 8, version: 2, activeSince: T, acceptanceDeadline: null })
    expect(versionRowOf(8, { ...row, active_since: T, acceptance_deadline: T + SEC })).toEqual({
      gfvId: 8,
      version: 2,
      activeSince: T,
      acceptanceDeadline: T + SEC,
    })
  })
})
