import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { ACTION_MSG_TYPES, entryActionFieldsAt, participationActionFieldsAt } from '../../src/modules/ac/derived'
import { syncRecording } from '../helper/api_harness'
import { M5B_DIR } from '../helper/recordings'

// The m5b recording: the action fields of every entry and participation at the head hold the spec invariants
const DIR = M5B_DIR
const suite = describe

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5b_u3_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

const KNOWN = new Set<string>(ACTION_MSG_TYPES)
const rank = (m: string): number => ACTION_MSG_TYPES.indexOf(m as (typeof ACTION_MSG_TYPES)[number])

const sortedUnique = (list: string[]): boolean =>
  list.every((m, i) => KNOWN.has(m) && (i === 0 || rank(list[i - 1]) < rank(m)))

async function checkEntries(db: Knex): Promise<{ entries: number; withActions: number }> {
  const head = (await db('blocks').orderBy('height', 'desc').first('height', 'time_ns')) as {
    height: string
    time_ns: string
  }
  const point = { height: Number(head.height), timeNs: BigInt(head.time_ns) }
  const rows = (await db('accreditation_v as a')
    .join('verifiable_service_v as s', 's.entry_id', 'a.vs_id')
    .whereRaw('a.valid_from <= ? and s.valid_from <= ?', [point.height, point.height])
    .where((q) => q.whereNull('a.valid_to').orWhere('a.valid_to', '>', point.height))
    .where((q) => q.whereNull('s.valid_to').orWhere('s.valid_to', '>', point.height))
    .select('a.entry_id as id', 'a.deleted', 's.corporation_id')) as {
    id: string
    deleted: boolean
    corporation_id: string
  }[]
  const ids = rows.map((r) => Number(r.id))
  const plain = await entryActionFieldsAt(db, ids, point)
  expect(plain.size).toBe(ids.length)
  let withActions = 0
  const owners = [...new Set(rows.map((r) => Number(r.corporation_id)))].slice(0, 8)
  for (const x of [...owners, 999_999_999]) {
    const out = await entryActionFieldsAt(db, ids, point, x)
    for (const r of rows) {
      const f = out.get(Number(r.id))
      expect(f).toBeDefined()
      if (f === undefined) continue
      const a = f.available_actions ?? []
      const u = (f.unavailable_actions ?? []).map((c) => c.msg_type)
      expect(sortedUnique(a)).toBe(true)
      expect(sortedUnique(u)).toBe(true)
      expect(a.filter((m) => u.includes(m))).toEqual([])
      for (const list of [
        f.corporation_available_actions,
        f.validator_available_actions,
        f.controller_available_actions,
      ])
        expect(sortedUnique(list)).toBe(true)
      for (const c of f.unavailable_actions ?? []) expect(c.reasons.length).toBeGreaterThan(0)
      if (x === 999_999_999) expect([a, u]).toEqual([[], []])
      if (r.deleted) {
        expect(f.validator_available_actions).toEqual([])
        expect(f.available_actions === undefined || a.every((m) => m !== 'MSG_TYPE_RENEW_ONBOARDING')).toBe(true)
      }
      if (a.length > 0) withActions += 1
    }
  }
  return { entries: ids.length, withActions }
}

async function checkParticipations(db: Knex): Promise<number> {
  const head = (await db('blocks').orderBy('height', 'desc').first('height', 'time_ns')) as {
    height: string
    time_ns: string
  }
  const point = { height: Number(head.height), timeNs: BigInt(head.time_ns) }
  const live = (await db('participation_trust_deposit_v')
    .whereNull('valid_to')
    .where('deleted', false)
    .select('vs_id', 'schema_id', 'role')) as { vs_id: string; schema_id: string; role: string }[]
  const refs = live.map((d) => ({ vsId: Number(d.vs_id), schemaId: Number(d.schema_id), role: d.role }))
  if (refs.length === 0) return 0
  const owners = (await db('verifiable_service_v')
    .whereNull('valid_to')
    .whereIn(
      'id',
      refs.map((r) => r.vsId)
    )
    .select('corporation_id')) as { corporation_id: string }[]
  for (const x of [...new Set(owners.map((o) => Number(o.corporation_id)))].slice(0, 5)) {
    const out = await participationActionFieldsAt(db, refs, point, x)
    for (const f of out.values()) {
      expect(sortedUnique(f.available_actions)).toBe(true)
      expect(f.available_actions.filter((m) => f.unavailable_actions.some((c) => c.msg_type === m))).toEqual([])
    }
  }
  return refs.length
}

suite('the action fields over the m5b recording', () => {
  const seg = (f: string) => path.join(DIR, f)

  test('the head of the first segment: every entry and participation obeys the spec invariants', async () => {
    const name = nameOf('seg1')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    const db = databaseOf(name)
    try {
      const seen = await checkEntries(db)
      expect(seen.entries).toBeGreaterThan(0)
      await checkParticipations(db)
    } finally {
      await db.destroy()
    }
  }, 600000)

  test('the restart segment keeps the invariants', async () => {
    const name = nameOf('seg1_seg2')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await syncRecording(name, seg('seg2.jsonl.gz'))
    const db = databaseOf(name)
    try {
      await checkEntries(db)
      await checkParticipations(db)
    } finally {
      await db.destroy()
    }
  }, 600000)
})
