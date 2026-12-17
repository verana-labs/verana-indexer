import { describe, expect, test } from '@jest/globals'
import {
  ApiError,
  badRequest,
  DeadlineError,
  isStorageError,
  notFound,
  problemOf,
  quote,
  shortText,
  toApiError,
  unavailable,
} from '../../../src/api/framework/errors'

describe('problem bodies', () => {
  test('L815 type about:blank, title the reason phrase, status a number, detail', () => {
    expect(problemOf(400, 'bad')).toEqual({ type: 'about:blank', title: 'Bad Request', status: 400, detail: 'bad' })
    expect(problemOf(404, 'x').title).toBe('Not Found')
    expect(problemOf(503, 'x').title).toBe('Service Unavailable')
    expect(problemOf(500, 'x').title).toBe('Internal Server Error')
    expect(problemOf(405, 'x').title).toBe('Method Not Allowed')
  })

  test('details are one short line', () => {
    expect(shortText('a\nb\tc')).toBe('a b c')
    expect(shortText('x'.repeat(1000)).length).toBeLessThanOrEqual(240)
    expect(quote('y'.repeat(100)).length).toBeLessThan(60)
    expect(badRequest('a\nb').detail).toBe('a b')
  })
})

describe('mapping thrown values', () => {
  test('an ApiError keeps its status and retry hint', () => {
    expect(toApiError(notFound('n'), 5).status).toBe(404)
    const e = toApiError(unavailable('u', 7), 5)
    expect([e.status, e.retryAfterSeconds]).toEqual([503, 7])
  })

  test('an unknown error is a 500 whose detail leaks nothing', () => {
    const error = new Error('select * from secrets where password = $1\n    at stack.js:1')
    const mapped = toApiError(error, 5)
    expect(mapped.status).toBe(500)
    expect(mapped.detail).toBe('internal server error')
    expect(JSON.stringify(problemOf(mapped.status, mapped.detail))).not.toMatch(/select|stack|password/)
  })

  test('B11 storage errors are 503 with a retry hint', () => {
    for (const code of ['ECONNREFUSED', 'ECONNRESET', '08006', '57P01', '53300', '40001']) {
      const error = Object.assign(new Error('x'), { code })
      expect(isStorageError(error)).toBe(true)
      const mapped = toApiError(error, 9)
      expect([mapped.status, mapped.retryAfterSeconds]).toEqual([503, 9])
      expect(mapped.detail).toBe('storage is unavailable')
    }
    expect(toApiError(new Error('Knex: Timeout acquiring a connection. The pool is probably full.'), 5).status).toBe(
      503
    )
  })

  test('a cancelled statement is a deadline, not a storage failure', () => {
    const mapped = toApiError(
      Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' }),
      3
    )
    expect([mapped.status, mapped.detail, mapped.retryAfterSeconds]).toEqual([
      503,
      'the request did not finish in time',
      3,
    ])
  })

  test('a programming error of the query is a 500, not a 503', () => {
    const error = Object.assign(new Error('syntax error at or near "selec"'), { code: '42601' })
    expect(isStorageError(error)).toBe(false)
    expect(toApiError(error, 5).status).toBe(500)
  })

  test('the deadline error is a 503 with Retry-After', () => {
    const e = new DeadlineError(4)
    expect(e).toBeInstanceOf(ApiError)
    expect([e.status, e.retryAfterSeconds]).toEqual([503, 4])
  })
})
