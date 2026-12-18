import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { syncRecording } from '../helper/api_harness'
import { differences, expectedCounters, loggedCounters } from '../helper/m5b_counters'
import { M5B_DIR } from '../helper/recordings'

const DIR = M5B_DIR
const suite = describe

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5b_u2_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

// The heights to check: every block that wrote a counter, and the one before it
async function heightsOf(db: Knex): Promise<number[]> {
  const rows = (await db('entity_metric_changes')
    .where((q) =>
      q
        .where('metric', 'like', 'accreditations%')
        .orWhere('metric', 'like', 'participations%')
        .orWhere('metric', 'like', 'children%')
    )
    .distinct('height')) as { height: string }[]
  const first = (await db('blocks').min('height as h').first()) as { h: string }
  const set = new Set<number>()
  for (const r of rows) {
    set.add(Number(r.height))
    if (Number(r.height) > Number(first.h)) set.add(Number(r.height) - 1)
  }
  return [...set].sort((a, b) => a - b)
}

async function checkAll(name: string): Promise<{ heights: number; keys: number }> {
  const db = databaseOf(name)
  try {
    const heights = await heightsOf(db)
    const last = (await db('blocks').max('height as h').first()) as { h: string }
    const sample = [...new Set([...heights, Number(last.h)])]
    let keys = 0
    for (const h of sample) {
      const want = await expectedCounters(db, h)
      keys += want.size
      expect({ h, diff: differences(want, await loggedCounters(db, h)) }).toEqual({ h, diff: [] })
    }
    return { heights: sample.length, keys }
  } finally {
    await db.destroy()
  }
}

suite('the counters over the m5b recording', () => {
  const seg = (f: string) => path.join(DIR, f)
  const synthetic = (f: string) => path.join(DIR, 'synthetic', f)

  test('the first segment: accreditations, participations and children equal the rules at every block that changed them', async () => {
    const name = nameOf('seg1')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    const seen = await checkAll(name)
    expect(seen.heights).toBeGreaterThan(10)
    expect(seen.keys).toBeGreaterThan(50)
  }, 900000)

  test('the restart segment keeps the same, entries the export drops included', async () => {
    const name = nameOf('seg1_seg2')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await syncRecording(name, seg('seg2.jsonl.gz'))
    await checkAll(name)
  }, 900000)

  test('the synthetic genesis with holders, verifier grantors and barred participations', async () => {
    const name = nameOf('roles_barred')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await syncRecording(name, synthetic('run-roles-barred.jsonl.gz'))
    const seen = await checkAll(name)
    expect(seen.keys).toBeGreaterThan(0)
    const db = databaseOf(name)
    try {
      const held = await db('entity_metric_current')
        .where({ kind: 'GLOBAL', id: 0 })
        .whereIn('metric', ['accreditations_holder', 'accreditations_verifier_grantor'])
      expect(held.length).toBeGreaterThan(0)
    } finally {
      await db.destroy()
    }
  }, 900000)
})
