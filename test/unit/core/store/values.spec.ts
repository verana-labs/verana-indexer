import { describe, expect, test } from '@jest/globals'
import { entityTableSql } from '../../../../src/core/store/entity_table'
import { fromDb, normalize, toDb } from '../../../../src/core/store/values'
import type { EntityDef } from '../../../../src/core/types'
import { SINGLETON_ENTITY } from '../../../fixtures/entities'

const SEC = 1_000_000_000n
const LARGEST = 253_402_300_799n * SEC + 999_999_999n
const FIRST = -62_135_596_800n * SEC

describe('time values', () => {
  test('the largest and the smallest time are bound as decimal strings and read back as the same bigint', () => {
    for (const ns of [LARGEST, FIRST, 0n, 1_764_597_200n * SEC]) {
      expect(toDb('time', ns)).toBe(ns.toString())
      expect(fromDb('time', ns.toString())).toBe(ns)
      expect(normalize('time', ns)).toBe(ns)
    }
  })

  test('a time reads back from the string a numeric column returns', () => {
    expect(fromDb('time', '253402300799999999999')).toBe(LARGEST)
    expect(fromDb('time', null)).toBeNull()
    expect(toDb('time', null)).toBeNull()
  })

  test('an unsafe number is refused', () => {
    expect(() => toDb('time', 2 ** 60)).toThrow(RangeError)
  })

  test('the column holds year 9999 at nanosecond precision', () => {
    const def: EntityDef = {
      ...SINGLETON_ENTITY,
      table: 'x',
      fields: [{ ...SINGLETON_ENTITY.fields[0], name: 'at', sql: 'time' }],
    }
    expect(entityTableSql(def)[0]).toContain('"at" numeric(21,0)')
  })
})
