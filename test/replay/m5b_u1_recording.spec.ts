import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { blockTimeNs } from '../../src/core/store/block_time'
import { toNs } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import { wholeSecondsNs } from '../../src/modules/_values'
import {
  type AccreditationFlags,
  accreditationFlagsAt,
  creationPathsOf,
  flagsFromShadow,
  flagsFromVersions,
} from '../../src/modules/ac/derived'
import { syncRecording } from '../helper/api_harness'
import { M5A1_DIR, M5B_DIR } from '../helper/recordings'

const DIR = M5B_DIR
const suite = describe

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m5b_u1_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

type Row = Record<string, unknown>

const nsOrNull = (v: unknown): bigint | null => (v === null || v === undefined ? null : toNs(v as string))
const valid = (h: number) => (q: Knex.QueryBuilder) =>
  q.where('valid_from', '<=', String(h)).where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(h)))

// S1-S9 read straight from the version rows of the block, by walking the validators one by one
async function oracle(db: Knex, h: number): Promise<Map<number, AccreditationFlags>> {
  const T = wholeSecondsNs((await blockTimeNs(db, h)) as bigint)
  const entries = new Map<number, Row>(
    (await db('accreditation_v').modify(valid(h))).map((r: Row) => [Number(r.entry_id), r])
  )
  const owner = new Map<number, number>(
    (await db('verifiable_service_v').modify(valid(h))).map((r: Row) => [Number(r.entry_id), Number(r.corporation_id)])
  )
  const ptd = new Map<string, Row>(
    (await db('participation_trust_deposit_v').modify(valid(h)).where('deleted', false)).map((r: Row) => [
      `${r.vs_id}/${r.schema_id}/${r.role}`,
      r,
    ])
  )
  const td = new Map<number, Row>(
    (await db('trust_deposit_v').modify(valid(h))).map((r: Row) => [Number(r.entry_id), r])
  )
  const pOf = (e: Row): Row | undefined => ptd.get(`${e.vs_id}/${e.schema_id}/${e.role}`)
  const cOf = (e: Row): Row | undefined => td.get(owner.get(Number(e.vs_id)) as number)
  const excluded = (r: Row | undefined) => r?.excluded === true
  const debt = (r: Row | undefined) => r !== undefined && Number(r.unrepaid_slash) > 0
  const out = new Map<number, AccreditationFlags>()
  for (const [id, e] of entries) {
    const deleted = e.deleted === true
    const from = nsOrNull(e.effective_from)
    const until = nsOrNull(e.effective_until)
    const barred = excluded(pOf(e)) || debt(pOf(e)) || excluded(cOf(e)) || debt(cOf(e))
    const open = !deleted && from !== null && from <= T && (until === null || until > T)
    let state: string
    if (deleted) state = String(e.end_reason)
    else if (from === null) state = 'PENDING'
    else if (until !== null && until <= T) state = 'EXPIRED'
    else if (barred) state = 'BARRED'
    else if (from > T) state = 'FUTURE'
    else state = 'ACTIVE'
    let above = false
    const seen = new Set<number>([id])
    let next = e.validator_accreditation_id === null ? null : Number(e.validator_accreditation_id)
    while (next !== null && !seen.has(next)) {
      seen.add(next)
      const a = entries.get(next) as Row
      if (excluded(pOf(a)) || excluded(cOf(a))) above = true
      next = a.validator_accreditation_id === null ? null : Number(a.validator_accreditation_id)
    }
    out.set(id, {
      accreditation_state: state as AccreditationFlags['accreditation_state'],
      renewal_pending: !deleted && e.onboarding_state === 'PENDING' && from !== null,
      active: state === 'ACTIVE',
      recognized: open && !excluded(pOf(e)) && !excluded(cOf(e)),
      excluded_above: above,
      barred,
    })
  }
  return out
}

interface Seen {
  states: Set<string>
  barred: number
  excludedAbove: number
  renewals: number
  heights: number[]
}

// Plays the recording in steps; at the end of each the shadow, the versions and the oracle agree on every entry
async function play(name: string, file: string, stops: number[], seen: Seen): Promise<void> {
  for (const stop of stops) {
    await syncRecording(name, file, { to: stop })
    const db = databaseOf(name)
    try {
      const state = (await db('indexer_state').where('id', 1).first('processed_height')) as { processed_height: string }
      const h = Number(state.processed_height)
      const want = await oracle(db, h)
      const ids = [...want.keys()]
      expect({ h, shadow: await flagsFromShadow(db, ids) }).toEqual({ h, shadow: want })
      const time = (await blockTimeNs(db, h)) as bigint
      expect({ h, versions: await flagsFromVersions(db, ids, { height: h, timeNs: time }) }).toEqual({
        h,
        versions: want,
      })
      expect({ h, at: await accreditationFlagsAt(db, ids, { height: h, timeNs: time }) }).toEqual({ h, at: want })
      for (const f of want.values()) {
        seen.states.add(f.accreditation_state)
        if (f.barred) seen.barred++
        if (f.excluded_above) seen.excludedAbove++
        if (f.renewal_pending) seen.renewals++
      }
      seen.heights.push(h)
    } finally {
      await db.destroy()
    }
  }
}

// Every height played reads, from the final database, what the oracle read when it was the head
async function history(name: string, heights: number[]): Promise<void> {
  const db = databaseOf(name)
  try {
    for (const h of heights) {
      const want = await oracle(db, h)
      const time = (await blockTimeNs(db, h)) as bigint
      expect({ h, got: await flagsFromVersions(db, [...want.keys()], { height: h, timeNs: time }) }).toEqual({
        h,
        got: want,
      })
    }
  } finally {
    await db.destroy()
  }
}

const every = (from: number, to: number, step: number): number[] => {
  const out: number[] = []
  for (let h = from; h < to; h += step) out.push(h)
  out.push(to)
  return out
}

suite('the state and flags over the m5b recording', () => {
  const seg = (f: string) => path.join(DIR, f)
  const synthetic = (f: string) => path.join(DIR, 'synthetic', f)

  test('the first segment, then its restart: shadow, versions and the oracle agree at every stop, and at every earlier height', async () => {
    const name = nameOf('seg')
    const seen: Seen = { states: new Set(), barred: 0, excludedAbove: 0, renewals: 0, heights: [] }
    await play(name, seg('seg1.jsonl.gz'), every(30, 882, 24), seen)
    await play(name, seg('seg2.jsonl.gz'), every(900, 1181, 30), seen)
    expect(seen.states.size).toBeGreaterThanOrEqual(5)
    expect(seen.states.has('ACTIVE')).toBe(true)
    expect(seen.barred).toBeGreaterThan(0)
    expect(seen.excludedAbove).toBeGreaterThan(0)
    expect(seen.renewals).toBeGreaterThan(0)
    await history(name, seen.heights)
    const db = databaseOf(name)
    try {
      const ids = (await db('accreditation_v').whereNull('valid_to').select('entry_id')).map((r: Row) =>
        Number(r.entry_id)
      )
      const paths = await creationPathsOf(db, ids, 1181)
      expect(paths.size).toBe(ids.length)
      expect(new Set(paths.values()).size).toBeGreaterThanOrEqual(2)
      for (const [id, path] of paths) {
        const role = (await db('accreditation_v')
          .whereNull('valid_to')
          .where('entry_id', String(id))
          .first('role')) as Row
        if (path === 'ROOT') expect(role.role).toBe('ECOSYSTEM')
      }
      const rows = (await db('accreditation_shadow').count('* as n').first()) as { n: string }
      expect(Number(rows.n)).toBe(ids.length)
    } finally {
      await db.destroy()
    }
  }, 900000)

  test('the synthetic genesis with holders, verifier grantors and a barred participation', async () => {
    const name = nameOf('roles_barred')
    const seen: Seen = { states: new Set(), barred: 0, excludedAbove: 0, renewals: 0, heights: [] }
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await play(name, synthetic('run-roles-barred.jsonl.gz'), [Number.MAX_SAFE_INTEGER], seen)
    expect(seen.barred).toBeGreaterThan(0)
    const db = databaseOf(name)
    try {
      const held = await db('accreditation_v').whereNull('valid_to').whereIn('role', ['HOLDER', 'VERIFIER_GRANTOR'])
      expect(held.length).toBeGreaterThan(0)
      const paths = await creationPathsOf(
        db,
        held.map((r: Row) => Number(r.entry_id)),
        seen.heights[0]
      )
      for (const p of paths.values()) expect(p).toBe('ONBOARDING')
    } finally {
      await db.destroy()
    }
  }, 900000)
})

const M5A1 = M5A1_DIR
const m5a1 = describe

// The runs of the first genesis restarts: an entry due at the genesis time, a backlog of them, an entry the export no
// longer holds (GENESIS_REMOVED), and a restart after a skipped sweep
m5a1('the state and flags across the synthetic restarts of m5a1', () => {
  const dir = path.join(M5A1, 'synthetic')
  test.each(['ac-due-at-genesis', 'ac-due-backlog', 'restart-removed', 'restart-after-skip'])('%s', async (run) => {
    const name = nameOf(`m5a1_${run.replace(/\W/g, '_')}`)
    const seen: Seen = { states: new Set(), barred: 0, excludedAbove: 0, renewals: 0, heights: [] }
    await syncRecording(name, path.join(M5A1, 'seg1.jsonl.gz'))
    // the blocks of the skipped sweep keep the restart contiguous
    if (run === 'restart-after-skip') await syncRecording(name, path.join(dir, 'blocks-expire-skipped.jsonl.gz'))
    await play(name, path.join(dir, `run-${run}.jsonl.gz`), [Number.MAX_SAFE_INTEGER], seen)
    await history(name, seen.heights)
    expect(seen.states.size).toBeGreaterThan(0)
    if (run === 'restart-removed') expect(seen.states.has('GENESIS_REMOVED')).toBe(true)
    if (run.startsWith('ac-due')) expect(seen.states.has('EXPIRED')).toBe(true)
  }, 900000)

  test('restart-after-skip without the blocks of the skipped sweep is refused: the earlier chain is not finished', async () => {
    const name = nameOf('m5a1_restart_after_skip_gap')
    await syncRecording(name, path.join(M5A1, 'seg1.jsonl.gz'))
    await expect(syncRecording(name, path.join(dir, 'run-restart-after-skip.jsonl.gz'))).rejects.toThrow(
      'the earlier chain is not finished: the last processed block 588 is below 590'
    )
  }, 900000)
})
