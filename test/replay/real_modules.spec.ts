import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { VPR_MODULES } from '../../src/core/apply/event_key'
import { loadRegistry, type Registry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDINGS_DIR } from '../helper/recordings'
import { normalise, type Params, paramsAt, readRecording } from './recorded_params'

const dir = RECORDINGS_DIR

const MODULES = ['ac', 'cs', 'ds', 'gf', 'td', 'vs', 'xr']
const WALL_CLOCK = ['processed_at_ns', 'heartbeat_at_ns', 'stopped_at', 'last_error']
// genesis, around and at each update (37, 677, 690, 703, 884), last of segment 1, first and last of segment 2
const HEIGHTS = [1, 36, 37, 676, 677, 689, 690, 702, 703, 883, 884, 918, 919, 961]

async function replay(registry: Registry, files: string[]) {
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  return { t, results }
}

// Params of a module in force after block `height`, read straight from the version table
async function storedParams(db: Knex, registry: Registry, module: string, height: number): Promise<Params> {
  const def = registry.defFor('MODULE_PARAMS', module)
  if (!def) throw new Error(`no MODULE_PARAMS def for ${module}`)
  const row = await db(`module_params_${module}_v`)
    .where('valid_from', '<=', height)
    .andWhere((q) => q.whereNull('valid_to').orWhere('valid_to', '>', height))
    .first()
  const out: Params = {}
  for (const f of def.fields) out[f.name] = row[f.column ?? f.name]
  return normalise(out) as Params
}

// Every table of the schema, rows as sorted JSON, wall-clock columns left out
async function snapshot(t: TestDb): Promise<Record<string, string[]>> {
  const tables = (
    await t.db.raw(
      `SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY 1`,
      [t.schema]
    )
  ).rows.map((r: { table_name: string }) => r.table_name)
  const out: Record<string, string[]> = {}
  for (const table of tables) {
    const rows = (await t.db(table).select()) as Record<string, unknown>[]
    out[table] = rows
      .map((r) => {
        for (const c of WALL_CLOCK) delete r[c]
        return JSON.stringify(r)
      })
      .sort()
  }
  return out
}

describe('real modules over the recordings', () => {
  test('segment 1 then segment 2: closed world, params, restart compare, determinism', async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const registry = await loadRegistry()
    const a = await replay(registry, files)
    const b = await replay(registry, files)
    try {
      for (const r of [a, b])
        expect(r.results.map((x) => [x.status, x.blocks, x.error])).toEqual([
          ['done', 918, null],
          ['done', 43, null],
        ])

      expect(await a.t.db('segments').orderBy('seq')).toMatchObject([
        {
          seq: 1,
          chain_id: 'vna-idx5-1',
          kind: 'FIRST',
          initial_height: '1',
          last_height: '918',
          vpr_id: 'vna-idx5-1',
        },
        {
          seq: 2,
          chain_id: 'vna-idx5-2',
          kind: 'EXPORTED',
          initial_height: '919',
          last_height: null,
          vpr_id: 'vna-idx5-1',
        },
      ])
      expect(await a.t.db('indexer_state').first()).toMatchObject({
        history_complete: true,
        vpr_id: 'vna-idx5-1',
        processed_height: '961',
        chain_applied_height: '961',
        last_error: null,
      })

      // the export of 918 equals the segment 1 state: the compare finds nothing to write at 919
      const genesis = await a.t
        .db('activity_items')
        .where('origin', 'GENESIS')
        .select('entity_type', 'entity_key', 'height')
      expect(genesis.map((i) => [i.entity_type, i.entity_key, i.height]).sort()).toEqual(
        MODULES.map((m) => ['MODULE_PARAMS', m, '1'])
      )

      const skips = await a.t.db('event_skips')
      expect(skips.filter((s) => s.kind === 'LISTED').length).toBeGreaterThan(0)
      for (const s of skips) {
        const listed = registry.skips.has(`${s.event_module}/${s.event_type}`)
        expect([s.event_module, s.kind, listed]).toEqual([s.event_module, listed ? 'LISTED' : 'OTHER', listed])
        if (s.kind === 'OTHER') expect(VPR_MODULES.has(s.event_module)).toBe(false)
      }

      const recordings = await Promise.all(files.map(readRecording))
      for (const height of HEIGHTS) {
        const want = paramsAt(recordings, height)
        for (const m of MODULES)
          expect([height, m, await storedParams(a.t.db, registry, m, height)]).toEqual([height, m, want[m]])
      }

      expect(await snapshot(a.t)).toEqual(await snapshot(b.t))
    } finally {
      await a.t.close()
      await b.t.close()
    }
  }, 600000)
})
