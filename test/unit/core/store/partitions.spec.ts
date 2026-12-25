import { describe, expect, test } from '@jest/globals'
import { partitionBounds, partitionName } from '../../../../src/core/store/partitions'

describe('partition bounds', () => {
  test('a height falls in the step-aligned range that holds it', () => {
    expect(partitionBounds(0, 1000)).toEqual({ from: 0, to: 1000 })
    expect(partitionBounds(999, 1000)).toEqual({ from: 0, to: 1000 })
    expect(partitionBounds(1000, 1000)).toEqual({ from: 1000, to: 2000 })
    expect(partitionBounds(2500001, 1000000)).toEqual({ from: 2000000, to: 3000000 })
  })

  test('invalid input is refused', () => {
    expect(() => partitionBounds(-1, 10)).toThrow()
    expect(() => partitionBounds(1, 0)).toThrow()
  })

  test('names carry the lower bound', () => {
    expect(partitionName('blocks', 2000000)).toBe('blocks_p2000000')
  })
})
