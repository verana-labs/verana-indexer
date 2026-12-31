import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { CORPORATION_TU_TABLE, corporationTuFromRows } from '../../src/modules/co/tu'
import { syncRecording } from '../helper/api_harness'
import { M7_DIR } from '../helper/recordings'

jest.setTimeout(300000)

const kept = async (db: Knex): Promise<Map<number, string>> =>
  new Map(
    ((await db(CORPORATION_TU_TABLE).select('entry_id', 'tu')) as { entry_id: string; tu: string }[]).map((r) => [
      Number(r.entry_id),
      String(r.tu),
    ])
  )

describe('the kept corporation tu over a recording', () => {
  const name = `${(getConfigForEnv('test').connection as { database: string }).database}_co_tu`
  let db: Knex

  beforeAll(async () => {
    await syncRecording(name, path.join(M7_DIR, 'seg1.jsonl.gz'), { to: 0 })
    const config = getConfigForEnv('test')
    db = knexFactory({
      ...config,
      connection: { ...(config.connection as object), database: name },
      pool: { min: 0, max: 4 },
    })
  })
  afterAll(async () => {
    await db?.destroy()
  })

  test('equals the tu from the rows after every step of both segments', async () => {
    let compared = 0
    for (const to of [60, 130, 200, 300, 398]) {
      await syncRecording(name, path.join(M7_DIR, 'seg1.jsonl.gz'), { to })
      expect(await kept(db)).toEqual(await db.transaction((trx) => corporationTuFromRows(trx)))
      compared++
    }
    for (const to of [450, 520, 600, 664]) {
      await syncRecording(name, path.join(M7_DIR, 'seg2.jsonl.gz'), { to })
      expect(await kept(db)).toEqual(await db.transaction((trx) => corporationTuFromRows(trx)))
      compared++
    }
    expect(compared).toBe(9)
    const held = await kept(db)
    expect(held.size).toBeGreaterThan(0)
    expect([...held.values()].some((tu) => Number(tu) > 0)).toBe(true)
  })
})
