import { describe, expect, test } from '@jest/globals'
import { pegAtHeight } from '../../../../src/api/trust-deposit/ledger'
import type { Db } from '../../../../src/core/types'

const STATE = {
  height: '1',
  time_ns: '0',
  kind: 'GENESIS',
  peg: '100',
  gas: '0.25',
  epoch_origin: '0',
  last_closed_epoch: null,
  peg_epoch: null,
  peg_height: '1',
  peg_time_ns: '0',
}

// A db whose first read fails, as a statement timeout or a dropped connection does
function flakyDb(): Db {
  let reads = 0
  const chain: Record<string, unknown> = {}
  for (const m of ['where', 'orderBy', 'whereNull', 'orWhere']) chain[m] = () => chain
  chain.first = async () => {
    reads += 1
    if (reads === 1) throw new Error('canceling statement due to statement timeout')
    return STATE
  }
  return ((_table: string) => chain) as unknown as Db
}

describe('pegAtHeight cache', () => {
  test('a failed read is not kept for the next request at the same height', async () => {
    const db = flakyDb()
    await expect(pegAtHeight(db, 7)).rejects.toThrow('statement timeout')
    await expect(pegAtHeight(db, 7)).resolves.toBe('100.000000000000000000')
  })
})
