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

describe('TRQP last block at or before a time', () => {
  // blocks 1..10 with no gap, the search needs them
  let own: TestDb
  const last = 10

  beforeAll(async () => {
    own = await openTestDb()
    await own.db.transaction((trx) => ensureBlockPartitions(trx, 1, 1_000_000))
    const heights = Array.from({ length: last }, (_, i) => i + 1)
    await own
      .db('blocks')
      .insert(
        heights.map((h) => ({ height: String(h), time_ns: String(T(h)), hash: `H${h}`, tx_count: 0, segment: 1 }))
      )
  })
  afterAll(async () => {
    await own?.close()
  })

  const countQueries = async <R>(run: () => Promise<R>): Promise<{ result: R; queries: number }> => {
    let queries = 0
    const count = (): void => {
      queries++
    }
    own.db.on('query', count)
    try {
      return { result: await run(), queries }
    } finally {
      own.db.removeListener('query', count)
    }
  }

  it.each([
    ['after the last block', T(last) + 3_600_000_000_000n, last],
    ['at the time of the last block', T(last), last],
    ['one nanosecond before the last block', T(last) - 1n, last - 1],
    ['between two blocks', T(4) + 1n, 4],
    ['at the first block', T(1), 1],
    ['before the first block', T(1) - 1n, null],
  ])('%s', async (_name, time, height) => {
    expect(await dbReader(own.db, state(last, T(last))).blocks.atOrBefore(time)).toBe(height)
  })

  it('a time at or after the last processed block sends no query', async () => {
    const blocks = dbReader(own.db, state(last, T(last))).blocks
    const { result, queries } = await countQueries(() => blocks.atOrBefore(T(last) + 1_000_000_000n))
    expect(result).toBe(last)
    expect(queries).toBe(0)
  })

  it('a time before the last processed block searches with one query', async () => {
    const blocks = dbReader(own.db, state(last, T(last))).blocks
    const { queries } = await countQueries(() => blocks.atOrBefore(T(last) - 1n))
    expect(queries).toBe(1)
  })
})

describe('TRQP last block at or before a time, against a scan of random block tables', () => {
  const segment = (seq: number, initialHeight: number, lastHeight: number | null) => ({
    seq,
    chainId: `c-${seq}`,
    initialHeight,
    genesisTimeNs: 0n,
    lastHeight,
    vprId: 'vpr-1',
  })

  // heights with gaps and times that repeat, so two segments can meet at an equal time
  it('answers as the scan does, with gaps, two segments, equal times and times before the first block', async () => {
    let seed = 20261229
    const next = (n: number): number => {
      seed = (seed * 48271) % 2147483647
      return seed % n
    }
    const own = await openTestDb()
    try {
      await own.db.transaction((trx) => ensureBlockPartitions(trx, 1, 2_500_000))
      for (let run = 0; run < 40; run++) {
        await own.db('blocks').delete()
        const blocks: { height: number; time: bigint; segment: number }[] = []
        let height = 1 + next(5) + (run % 2 === 0 ? 0 : 999_990)
        let time = 1_000n
        const first = height
        const size = 1 + next(30)
        const cut = next(size)
        for (let i = 0; i < size; i++) {
          time += BigInt(next(3))
          blocks.push({ height, time, segment: i < cut ? 1 : 2 })
          height += next(4) === 0 ? 2 + next(20) : 1
        }
        await own.db('blocks').insert(
          blocks.map((b) => ({
            height: String(b.height),
            time_ns: String(b.time),
            hash: `H${b.height}`,
            tx_count: 0,
            segment: b.segment,
          }))
        )
        const split = blocks[cut].height
        const segments = cut === 0 ? [segment(1, first, null)] : [segment(1, first, split - 1), segment(2, split, null)]
        const processed = blocks[blocks.length - 1].height - (next(3) === 0 ? next(5) : 0)
        const reader = dbReader(own.db, {
          processedHeight: processed,
          processedTimeNs: null,
          vprId: 'vpr-1',
          segments,
        } as unknown as ApiState)
        for (let t = 998n; t <= time + 2n; t++) {
          const known = blocks.filter((b) => b.height <= processed && b.time <= t)
          const want = known.length === 0 ? null : known[known.length - 1].height
          expect({ run, t, got: await reader.blocks.atOrBefore(t) }).toEqual({ run, t, got: want })
        }
      }
    } finally {
      await own.close()
    }
  }, 120000)
})
