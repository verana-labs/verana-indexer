// A pending renewal is a task only while its window is open: `effective_until` null or after the response block time
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { ApiFixture } from '../harness'
import { openVsFixture } from '../vs/fixture'

let fx: ApiFixture
let task: { id: string; corporation: string }
let time: bigint

// biome-ignore lint/suspicious/noExplicitAny: rows of the fixture
const rows = async (sql: string, bindings: string[] = []): Promise<any[]> => (await fx.t.db.raw(sql, bindings)).rows

beforeAll(async () => {
  fx = await openVsFixture()
  const [row] = await rows(
    `SELECT a.entry_id, s.corporation_id FROM accreditation_v a
     JOIN accreditation_v w ON w.entry_id = a.validator_accreditation_id AND w.valid_to IS NULL AND NOT w.deleted
     JOIN verifiable_service_v s ON s.entry_id = w.vs_id AND s.valid_to IS NULL
     WHERE a.valid_to IS NULL AND NOT a.deleted LIMIT 1`
  )
  task = { id: String(row.entry_id), corporation: String(row.corporation_id) }
  await rows(`UPDATE accreditation_v SET onboarding_state = 'PENDING' WHERE entry_id = ?::int8 AND valid_to IS NULL`, [
    task.id,
  ])
  const [block] = await rows('SELECT time_ns FROM blocks ORDER BY height DESC LIMIT 1')
  time = BigInt(block.time_ns)
}, 200000)

afterAll(async () => {
  await fx.close()
})

const until = (value: bigint | null) =>
  value === null
    ? rows('UPDATE accreditation_v SET effective_until = NULL WHERE entry_id = ?::int8 AND valid_to IS NULL', [task.id])
    : rows('UPDATE accreditation_v SET effective_until = ?::numeric WHERE entry_id = ?::int8 AND valid_to IS NULL', [
        value.toString(),
        task.id,
      ])

const flat = async (): Promise<{ ids: string[]; count: number }> => {
  const reply = await fx.get(`/v5/accreditation/pending/flat?corporation_id=${task.corporation}&limit=1024`)
  expect(reply.status).toBe(200)
  const schemas = reply.json.ecosystems.flatMap(
    (e: { schemas: { pending_accreditations: { id: string }[] }[] }) => e.schemas
  )
  const ids = schemas.flatMap((s: { pending_accreditations: { id: string }[] }) =>
    s.pending_accreditations.map((a) => a.id)
  )
  return { ids, count: ids.length }
}

const counted = async (): Promise<number> =>
  (await fx.get(`/v5/corporation/get/${task.corporation}`)).json.corporation.pending_validations

describe('the end of a renewal window', () => {
  test.each([
    ['with no end', null, true],
    ['one second after the block time', 1_000_000_000n, true],
    ['at the block time', 0n, false],
    ['before the block time', -1_000_000_000n, false],
  ])('%s', async (_name, offset, open) => {
    await until(offset === null ? null : time + offset)
    const { ids, count } = await flat()
    expect(ids.includes(task.id)).toBe(open)
    expect(await counted()).toBe(count)
  })
})
