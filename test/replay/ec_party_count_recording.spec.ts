import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { partiesOfEcosystems } from '../../src/api/participants/live'
import { partyCounts } from '../../src/api/participants/parties'
import { getConfigForEnv } from '../../src/knexfile'
import { PARTY_COUNT_TABLE, partyCountsFromRows } from '../../src/modules/ec/party_count'
import { syncRecording } from '../helper/api_harness'
import { M7_DIR } from '../helper/recordings'

jest.setTimeout(300000)

const kept = async (db: Knex): Promise<Map<number, number>> =>
  new Map(
    ((await db(PARTY_COUNT_TABLE).select('ecosystem_id', 'parties')) as { ecosystem_id: string; parties: number }[])
      .filter((r) => r.parties > 0)
      .map((r) => [Number(r.ecosystem_id), r.parties])
  )

const rebuilt = async (db: Knex): Promise<Map<number, number>> =>
  new Map([...(await db.transaction((trx) => partyCountsFromRows(trx)))].filter(([, n]) => n > 0))

describe('the kept party count over a recording', () => {
  const name = `${(getConfigForEnv('test').connection as { database: string }).database}_ec_party_count`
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

  test('equals the count from the rows after every step of both segments', async () => {
    let compared = 0
    for (const to of [60, 130, 200, 300, 398]) {
      await syncRecording(name, path.join(M7_DIR, 'seg1.jsonl.gz'), { to })
      expect(await kept(db)).toEqual(await rebuilt(db))
      compared++
    }
    for (const to of [450, 520, 600, 664]) {
      await syncRecording(name, path.join(M7_DIR, 'seg2.jsonl.gz'), { to })
      expect(await kept(db)).toEqual(await rebuilt(db))
      compared++
    }
    expect(compared).toBe(9)
    expect((await kept(db)).size).toBeGreaterThan(0)
  })

  test('the head read equals the count of the rows at the head block', async () => {
    const height = Number((await db('indexer_state').first('processed_height')).processed_height)
    const ids = [...(await kept(db)).keys()].map(String)
    const ctx = { db, view: { current: true, height } } as never
    const head = await partyCounts(ctx, ids)
    const past = await partyCounts({ db, view: { current: false, height } } as never, ids)
    expect([...head].sort()).toEqual([...past].sort())
    // the SQL of a past block gives the same numbers as the head query on the same rows
    const sql = partiesOfEcosystems({ current: true, height } as never, ids)
    const rows = (await db
      .select('x.ecosystem_id')
      .count('* as n')
      .from(db.raw(`(${sql.text}) x`, sql.bindings))
      .groupBy('x.ecosystem_id')) as { ecosystem_id: string; n: string }[]
    expect(new Map(rows.map((r) => [String(r.ecosystem_id), Number(r.n)]))).toEqual(head)
  })
})
