import { afterAll, beforeAll, describe, expect, it } from '@jest/globals'
import type { ApiState } from '../../../src/api/framework/state'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { toNs } from '../../../src/core/types'
import { dbReader } from '../../../src/trqp/db_reader'
import { selectPoint } from '../../../src/trqp/time'
import { openTestDb, type TestDb } from '../core/harness'

// Blocks 1..5 and 20..22; the head is 30, ahead of the last block read
const T = (h: number): bigint => 1_800_000_000_000_000_000n + BigInt(h) * 1_000_000_000n

let t: TestDb
beforeAll(async () => {
  t = await openTestDb()
  await t.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1_000_000))
  const heights = [1, 2, 3, 4, 5, 20, 21, 22]
  await t
    .db('blocks')
    .insert(heights.map((h) => ({ height: String(h), time_ns: String(T(h)), hash: `H${h}`, tx_count: 0, segment: 1 })))
})
afterAll(async () => {
  await t?.close()
})

const state = (processedHeight: number, processedTimeNs: bigint | null): ApiState =>
  ({
    processedHeight,
    processedTimeNs,
    vprId: 'vpr-1',
    segments: [{ seq: 1, chainId: 'c-1', initialHeight: 1, genesisTimeNs: T(0), lastHeight: null, vprId: 'vpr-1' }],
  }) as unknown as ApiState

describe('TRQP evaluated block time', () => {
  it('a head ahead of the blocks read takes the time of the state row', async () => {
    const blocks = dbReader(t.db, state(30, T(30))).blocks
    expect((await selectPoint(blocks, null, undefined)).timeNs).toBe(T(30))
  })

  it('a height in a gap takes the time of the last block before it', async () => {
    const blocks = dbReader(t.db, state(30, T(30))).blocks
    expect(await selectPoint(blocks, null, ['10'])).toEqual({ height: 10, timeNs: T(5) })
    expect(await selectPoint(blocks, null, ['25'])).toEqual({ height: 25, timeNs: T(22) })
  })

  it('a height with a block takes its time', async () => {
    const blocks = dbReader(t.db, state(30, T(30))).blocks
    expect(await selectPoint(blocks, null, ['21'])).toEqual({ height: 21, timeNs: T(21) })
  })

  it('a head with no time in the state row is read from the blocks', async () => {
    const blocks = dbReader(t.db, state(22, null)).blocks
    expect((await selectPoint(blocks, null, undefined)).timeNs).toBe(toNs(String(T(22))))
  })
})
