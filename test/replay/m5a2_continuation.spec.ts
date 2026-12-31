import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { decimalOf, scaledOf } from '../../src/modules/td/decimal'
import { syncRecording } from '../helper/api_harness'
import { M5A2_DIR, M5A2_SYNTHETIC_DIR } from '../helper/recordings'

const SEG = M5A2_DIR
const SYNTHETIC = M5A2_SYNTHETIC_DIR

// Scenario databases carry the prefix the global teardown drops
const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5a2_cont_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

async function state(name: string) {
  const db = databaseOf(name)
  try {
    const row = await db('indexer_state').where('id', 1).first()
    const segments = await db('segments').orderBy('seq').select('seq', 'chain_id', 'initial_height')
    return { processed: String(row.processed_height), segments, stopped: row.stopped_reason as string | null }
  } finally {
    await db.destroy()
  }
}

const LAST_OF_SEG1 = '1431'

describe('the M5a2 kit continuations on the recording that ends at block 1431', () => {
  const synced = async (tag: string) => {
    const name = nameOf(tag)
    await syncRecording(name, path.join(SEG, 'seg1.jsonl.gz'))
    expect((await state(name)).processed).toBe(LAST_OF_SEG1)
    return name
  }

  test('blocks-mint-zero is the single block 1432 with a group proposal of its own, and the chain goes on in one segment', async () => {
    const name = await synced('mint_zero')
    await syncRecording(name, path.join(SYNTHETIC, 'blocks-mint-zero.jsonl.gz'))
    const after = await state(name)
    expect(after.processed).toBe('1432')
    expect(after.segments).toHaveLength(1)
    expect(after.stopped).toBeNull()
    const db = databaseOf(name)
    try {
      const proposals = await db('group_proposal_v').where('entry_id', 240).count('* as n').first()
      expect(Number((proposals as { n: string }).n)).toBe(1)
      const before = await db('group_proposal_v').where('entry_id', 226).count('* as n').first()
      expect(Number((before as { n: string }).n)).toBeGreaterThan(0)
    } finally {
      await db.destroy()
    }
  }, 600000)

  test('blocks-close-errors holds the closes of epochs 28 and 29 in blocks 1432 and 1433: the applied rate lands in the parameters', async () => {
    const name = await synced('close_errors')
    await syncRecording(name, path.join(SYNTHETIC, 'blocks-close-errors.jsonl.gz'))
    const after = await state(name)
    expect(after.processed).toBe('1433')
    expect(after.segments).toHaveLength(1)
    expect(after.stopped).toBeNull()
    const db = databaseOf(name)
    try {
      const params = await db('module_params_td_v')
        .whereNull('valid_to')
        .first('tu_decay_rate', 'pending_tu_decay_rate')
      expect(decimalOf(scaledOf(params.tu_decay_rate))).toBe('0.002000000000000000')
      expect(params.pending_tu_decay_rate).toBeNull()
    } finally {
      await db.destroy()
    }
  }, 600000)
})
