import { describe, expect, test } from '@jest/globals'
import {
  compositeKey,
  emptyRouting,
  eventKey,
  networkRouting,
  splitEventKey,
  splitKey,
  toNs,
  toRowNumber,
} from '../../../src/core/types'

describe('core type helpers', () => {
  test('event keys round-trip and reject malformed input', () => {
    expect(eventKey('co', 'create_corporation')).toBe('co/create_corporation')
    expect(splitEventKey('co/create_corporation')).toEqual({ module: 'co', type: 'create_corporation' })
    expect(splitEventKey('cosmos.group.v1.EventExec')).toBeNull()
    expect(splitEventKey('/x')).toBeNull()
    expect(splitEventKey('x/')).toBeNull()
  })

  test('composite keys join with a slash', () => {
    expect(compositeKey(3, 'abc', 7n)).toBe('3/abc/7')
    expect(splitKey('3/abc/7')).toEqual(['3', 'abc', '7'])
  })

  test('routing helpers return fresh objects', () => {
    expect(networkRouting().network).toBe(true)
    expect(emptyRouting().network).toBe(false)
    expect(emptyRouting().vsIds).not.toBe(emptyRouting().vsIds)
  })

  test('toRowNumber accepts int8 strings in the safe range only', () => {
    expect(toRowNumber('9007199254740991')).toBe(9007199254740991)
    expect(toRowNumber(12)).toBe(12)
    expect(() => toRowNumber('9007199254740992')).toThrow(/safe range/)
    expect(() => toRowNumber('1.5')).toThrow(/safe range/)
  })

  test('toNs keeps full nanosecond precision', () => {
    expect(toNs('1700000000123456789')).toBe(1700000000123456789n)
    expect(toNs(5)).toBe(5n)
  })
})
