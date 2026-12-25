import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRegistry } from '../../src/core/registry'
import { scaledOf } from '../../src/modules/td/decimal'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { M5A1_DIR, M5A1_SYNTHETIC_DIR } from '../helper/recordings'
import { readBlocks, readHeader } from './recording'

// The synthetic fixtures of the M5a1 recording
const RECORDINGS = M5A1_DIR
const SYNTHETIC = M5A1_SYNTHETIC_DIR
const suite = describe

interface Ptd {
  vs_id: string
  schema_id: string
  role: string
  tu: string
  fiat_cost: string
  unrepaid_slash: string
  unrepaid_fiat: string
  slash_count: number
  excluded: boolean
  accreditation_ids: string[]
}

const keyOf = (d: { vs_id: string; schema_id: string; role: string }): string => `${d.vs_id}/${d.schema_id}/${d.role}`
const attrsOf = (list: { key: string; value: string }[]): Record<string, string> =>
  Object.fromEntries(list.map((a) => [a.key, a.value]))
const empty = (d: Ptd): boolean =>
  d.accreditation_ids.length === 0 &&
  scaledOf(d.tu) === 0n &&
  scaledOf(d.fiat_cost) === 0n &&
  scaledOf(d.unrepaid_slash) === 0n &&
  d.slash_count === 0 &&
  !d.excluded

const exportOf = (dir: string): Ptd[] => {
  const state = JSON.parse(readFileSync(path.join(dir, 'export-588.json'), 'utf8'))
  return (state.app_state ?? state).td.participation_trust_deposits
}

// The deposits of a genesis with the sweep events of the blocks applied, a batch per end block
async function modelOf(
  start: Ptd[],
  file: string
): Promise<{ state: Map<string, Ptd>; swept: number; emptied: string[] }> {
  const state = new Map(start.map((d) => [keyOf(d), { ...d, accreditation_ids: [...d.accreditation_ids] }]))
  const emptied: string[] = []
  let swept = 0
  for await (const b of readBlocks(file)) {
    const touched = new Set<string>()
    for (const ev of b.block_results.finalize_block_events ?? []) {
      if (ev.type !== 'expire_accreditation') continue
      const a = attrsOf(ev.attributes)
      const key = `${a.vs_id}/${a.schema_id}/${a.role}`
      const d = state.get(key) as Ptd
      d.accreditation_ids = d.accreditation_ids.filter((id) => id !== a.accreditation_id)
      touched.add(key)
      swept++
    }
    for (const key of touched) {
      if (empty(state.get(key) as Ptd)) {
        state.delete(key)
        emptied.push(key)
      }
    }
  }
  return { state, swept, emptied }
}

const genesisOf = async (file: string): Promise<Ptd[]> =>
  ((await readHeader(file)).genesis.app_state as { td: { participation_trust_deposits: Ptd[] } }).td
    .participation_trust_deposits

suite('participation deposits over the synthetic fixtures', () => {
  let t: TestDb
  const run = async (files: string[]) => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files })
    expect(results.map((r) => r.status)).toEqual(files.map(() => 'done'))
  }
  const synthetic = (name: string) => path.join(SYNTHETIC as string, name)
  const live = async () =>
    (await t.db('participation_trust_deposit_v').whereNull('valid_to').where('deleted', false)) as Record<
      string,
      unknown
    >[]

  describe.each([
    ['the 1,200 entry backlog', 'run-ac-due-backlog.jsonl.gz'],
    ['entries due at genesis', 'run-ac-due-at-genesis.jsonl.gz'],
  ])('%s', (_label, file) => {
    beforeAll(async () => {
      await run([synthetic(file)])
    }, 600000)
    afterAll(async () => {
      await t?.close()
    })

    test('the sweep takes its ids out of the deposits in the order of the events, and ends the emptied ones once', async () => {
      const seed = await genesisOf(synthetic(file))
      const want = await modelOf(seed, synthetic(file))
      expect(want.swept).toBeGreaterThan(0)
      const rows = await live()
      expect(rows.map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`).sort()).toEqual([...want.state.keys()].sort())
      for (const r of rows) {
        expect(r.accreditation_ids).toEqual(
          (want.state.get(`${r.vs_id}/${r.schema_id}/${r.role}`) as Ptd).accreditation_ids
        )
      }
      const ended = (await t
        .db('participation_trust_deposit_v')
        .whereNull('valid_to')
        .where('deleted', true)) as Record<string, unknown>[]
      expect(ended.map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`).sort()).toEqual([...want.emptied].sort())
      for (const r of ended)
        expect(r).toMatchObject({ end_reason: 'EMPTIED', deleted_tx_hash: null, swept_height: null })
      const items = await t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT' })
        .whereNot('origin', 'GENESIS')
      expect(items).toHaveLength(want.swept)
      expect(items.every((i) => i.origin === 'END_BLOCK' && i.event_type === 'expire_accreditation')).toBe(true)
      const markers = items.filter((i) => (i.changes as Record<string, unknown>).end_reason === 'EMPTIED')
      expect(markers).toHaveLength(want.emptied.length)
    })

    test('one GENESIS item per seeded deposit', async () => {
      const seed = await genesisOf(synthetic(file))
      const genesis = await t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', origin: 'GENESIS' })
      expect(genesis).toHaveLength(seed.length)
    })
  })

  describe('restart that drops entries and deposits', () => {
    beforeAll(async () => {
      await run([path.join(RECORDINGS as string, 'seg1.jsonl.gz'), synthetic('run-restart-removed.jsonl.gz')])
    }, 600000)
    afterAll(async () => {
      await t?.close()
    })

    test('a deposit the export lacks ends GENESIS_REMOVED, a changed one is seeded again, an equal one is left alone', async () => {
      const before = new Map(exportOf(RECORDINGS as string).map((d) => [keyOf(d), d]))
      const after = new Map((await genesisOf(synthetic('run-restart-removed.jsonl.gz'))).map((d) => [keyOf(d), d]))
      const removed = [...before.keys()].filter((k) => !after.has(k))
      const changed = [...after.keys()].filter(
        (k) => before.has(k) && JSON.stringify(before.get(k)) !== JSON.stringify(after.get(k))
      )
      expect(removed.length).toBeGreaterThan(0)
      expect(changed.length).toBeGreaterThan(0)
      const genesis = (await t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', origin: 'GENESIS', height: '589' })) as Record<
        string,
        unknown
      >[]
      expect(genesis.map((i) => i.entity_key).sort()).toEqual([...removed, ...changed].sort())
      for (const key of removed) {
        const item = genesis.find((i) => i.entity_key === key)
        expect(item?.changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED', deleted_height: '589' })
      }
      for (const key of changed) {
        const item = genesis.find((i) => i.entity_key === key)
        expect((item?.changes as Record<string, unknown>).accreditation_ids).toEqual(
          (after.get(key) as Ptd).accreditation_ids
        )
      }
    })
  })

  describe('restart after a skipped sweep', () => {
    beforeAll(async () => {
      await run([
        path.join(RECORDINGS as string, 'seg1.jsonl.gz'),
        synthetic('blocks-expire-skipped.jsonl.gz'),
        synthetic('run-restart-after-skip.jsonl.gz'),
      ])
    }, 600000)
    afterAll(async () => {
      await t?.close()
    })

    test('the skip leaves the deposit as it is, the restart finds it equal, and the later sweep drops the id', async () => {
      const note = JSON.parse(
        gunzipSync(readFileSync(synthetic('blocks-expire-skipped.jsonl.gz')))
          .toString('utf8')
          .split('\n')[0]
      ).note as string
      const id = /accreditation (\d+)/.exec(note)?.[1] as string
      const at = async (height: number) =>
        (await t
          .db('participation_trust_deposit_v')
          .where('valid_from', '<=', height)
          .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', height))) as Record<string, unknown>[]
      const held = (await at(590)).filter((r) => (r.accreditation_ids as string[]).includes(id))
      expect(held).toHaveLength(1)
      expect(held[0].deleted).toBe(false)
      expect(held[0].valid_from).not.toBe('589')
      expect((await at(591)).filter((r) => (r.accreditation_ids as string[]).includes(id))).toHaveLength(0)
      const genesis = await t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', origin: 'GENESIS' })
      expect(genesis.filter((i) => Number(i.height) >= 589)).toEqual([])
    })
  })
})
