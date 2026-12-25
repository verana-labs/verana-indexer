import { describe, expect, test } from '@jest/globals'
import { bucketStartNs, nextBucketNs, tileRange } from '../../../src/modules/stats/buckets'

const NS = BigInt(1_000_000)
const at = (iso: string): bigint => BigInt(Date.parse(iso)) * NS
const yearOne = (iso: string): bigint => {
  const d = new Date(0)
  const [y, m, day] = iso.split('-').map(Number)
  d.setUTCFullYear(y, m - 1, day)
  return BigInt(d.getTime()) * NS
}

describe('RV-5: bucket starts of times before 1970 and in years 0 to 99', () => {
  test('a time before 1970 floors to the start of its hour, not up to 1970', () => {
    expect(bucketStartNs(at('1969-12-31T23:30:00Z'), 'HOUR')).toBe(at('1969-12-31T23:00:00Z'))
    expect(bucketStartNs(at('1969-12-31T23:30:00Z'), 'DAY')).toBe(at('1969-12-31T00:00:00Z'))
  })

  test('a month in the years 0 to 99 is that month, not the same month of 1900 plus the year', () => {
    const start = yearOne('0050-06-01')
    expect(bucketStartNs(yearOne('0050-06-15'), 'MONTH')).toBe(start)
    expect(nextBucketNs(start, 'MONTH')).toBe(yearOne('0050-07-01'))
  })

  test('a walk over two whole months in year 50 tiles them as months', () => {
    const tiles = tileRange(yearOne('0050-06-01'), yearOne('0050-08-01'))
    expect(tiles.map((t) => t.granularity)).toEqual(['MONTH', 'MONTH'])
  })
})
