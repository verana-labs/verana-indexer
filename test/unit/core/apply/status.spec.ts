import { describe, expect, test } from '@jest/globals'
import {
  backoffMs,
  isStorageFailure,
  isTransient,
  publicMessage,
  toPublicError,
} from '../../../../src/core/apply/status'
import { HeightNotFound, RpcError } from '../../../../src/core/fetch/errors'

describe('public error', () => {
  test('R12 L5096 no stack trace and no internal address', () => {
    const e = new Error('connect ECONNREFUSED 10.0.0.7:26657 at http://node.internal:26657/block\n    at stack')
    const m = publicMessage(e)
    expect(m).toBe('connect ECONNREFUSED [address] at [address]')
    expect(m).not.toMatch(/stack|10\.0|internal/)
  })

  test('host:port and localhost are hidden, long messages are cut', () => {
    expect(publicMessage(new Error('failed rpc.example.org:443'))).toBe('failed [address]')
    expect(publicMessage(new Error('x localhost:5432'))).toBe('x [address]')
    expect(publicMessage(new Error('y'.repeat(500))).length).toBe(240)
  })

  test('shape {message, timestamp, service}', () => {
    expect(toPublicError(new Error('boom'), new Date('2026-01-02T03:04:05.000Z'))).toEqual({
      message: 'boom',
      timestamp: '2026-01-02T03:04:05.000Z',
      service: 'apply',
    })
  })
})

describe('recovery classification', () => {
  test('network, timeout and 5xx failures are transient', () => {
    expect(isTransient(new RpcError('HTTP 502', 502, true))).toBe(true)
    expect(isTransient(Object.assign(new Error('x'), { code: 'ECONNRESET' }))).toBe(true)
    expect(isTransient(Object.assign(new TypeError('fetch failed'), { cause: { code: 'ECONNREFUSED' } }))).toBe(true)
    expect(isTransient(Object.assign(new Error('t'), { name: 'TimeoutError' }))).toBe(true)
    expect(isTransient(new HeightNotFound(5, 'ahead'))).toBe(true)
    expect(isTransient(new HeightNotFound(5, 'results'))).toBe(true)
  })

  test('everything else fail-stops', () => {
    expect(isTransient(new Error('unknown event vs/x'))).toBe(false)
    expect(isTransient(new RpcError('HTTP 400', 400, false))).toBe(false)
    expect(isTransient(new HeightNotFound(5, 'pruned'))).toBe(false)
  })

  test('a lost or refused database connection is a storage failure, not a node failure', () => {
    const sqlState = (code: string) =>
      Object.assign(new Error('terminating connection due to administrator command'), { code })
    expect(isStorageFailure(sqlState('57P01'))).toBe(true)
    expect(isStorageFailure(sqlState('08006'))).toBe(true)
    expect(isStorageFailure(new Error('Connection terminated unexpectedly'))).toBe(true)
    expect(isStorageFailure(new Error('Knex: Timeout acquiring a connection. The pool is probably full.'))).toBe(true)
    expect(isStorageFailure(new Error('COMMIT; - Connection terminated unexpectedly'))).toBe(true)
    expect(isStorageFailure(Object.assign(new Error('block 7: x'), { cause: sqlState('57P01') }))).toBe(true)
    expect(isTransient(sqlState('57P01'))).toBe(false)
  })

  test('a cancelled statement and an error of the handlers are not storage failures', () => {
    expect(
      isStorageFailure(Object.assign(new Error('canceling statement due to statement timeout'), { code: '57014' }))
    ).toBe(false)
    expect(isStorageFailure(new Error('unknown event vs/x'))).toBe(false)
    expect(isStorageFailure(new Error('bad block data'))).toBe(false)
  })

  test('backoff 10 s, x1.5, at most 300 s', () => {
    expect([0, 1, 2, 3].map(backoffMs)).toEqual([10000, 15000, 22500, 33750])
    expect(backoffMs(30)).toBe(300000)
  })
})

describe('results of a stored block (tip race)', () => {
  test('missing results within 5 blocks of the latest height are transient, older ones are not', () => {
    expect(isTransient(new HeightNotFound(100, 'results', undefined, 100))).toBe(true)
    expect(isTransient(new HeightNotFound(95, 'results', undefined, 100))).toBe(true)
    expect(isTransient(new HeightNotFound(94, 'results', undefined, 100))).toBe(false)
    expect(isTransient(new HeightNotFound(5, 'results'))).toBe(true)
  })
})

describe('database errors are not public', () => {
  test('a pg error shows its SQLSTATE only', () => {
    const e = Object.assign(new Error('insert into "txs" ("fee") values ($1) - invalid input syntax'), {
      code: '22P02',
      severity: 'ERROR',
      routine: 'json_ereport_error',
    })
    expect(publicMessage(e)).toBe('database error (22P02)')
    expect(toPublicError(e).message).not.toMatch(/insert|txs|values/)
  })

  test('SQL text without a driver code shows a generic message', () => {
    expect(publicMessage(new Error('select "id" from "activity_items" where "x" = $1 - boom'))).toBe('database error')
  })

  test('a network code is not mistaken for a SQLSTATE', () => {
    const e = Object.assign(new Error('write EPIPE'), { code: 'EPIPE' })
    expect(publicMessage(e)).toBe('write EPIPE')
  })
})
