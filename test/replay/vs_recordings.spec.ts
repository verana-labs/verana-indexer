import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb } from '../db/core/harness'
import { M2_RECORDINGS_DIR as dir } from '../helper/recordings'
import { readVsOracle } from '../helper/vs_oracle'

interface Exported {
  id: string
  corporation_id: string
  vid: string
  vs_account: string
  msg_types: string[]
  period: string | null
  fee_spend_limit: { denom: string; amount: string }[]
  created: string
}

const exportOf = (): { height: number; entries: Exported[] } => {
  const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
  if (!file) throw new Error('no export in the recordings folder')
  const state = JSON.parse(readFileSync(path.join(dir, file), 'utf8'))
  return { height: Number(/\d+/.exec(file)?.[0]), entries: state.app_state.vs.verifiable_services }
}

describe('verifiable services over the recordings', () => {
  test('segment 1 ends in the exported state; the restart compare finds nothing; identifier rows follow the events', async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const registry = await loadRegistry()
    const t = await openTestDb({}, [...registry.entities.values()].flat())
    try {
      const first = await replayRecordings({ db: t.db, registry, files: [files[0]], commitBlocks: 500 })
      expect(first.map((r) => [r.status, r.error ?? null])).toEqual([['done', null]])
      const { height, entries } = exportOf()

      // the exported state equals what the events built
      const rows = await t.db('verifiable_service_v').whereNull('valid_to').orderByRaw('entry_id::int8')
      expect(rows).toHaveLength(entries.length)
      for (const [i, e] of entries.entries()) {
        const row = rows[i]
        expect({
          id: String(row.entry_id),
          corporation_id: String(row.corporation_id),
          vid: row.vid,
          vs_account: row.vs_account,
          msg_types: row.msg_types,
          period: row.period === null ? null : `${row.period}s`,
          fee_spend_limit: row.fee_spend_limit,
          created: new Date(Number(BigInt(row.created) / BigInt(1_000_000_000)) * 1000)
            .toISOString()
            .replace('.000Z', 'Z'),
        }).toEqual({
          id: e.id,
          corporation_id: e.corporation_id,
          vid: e.vid,
          vs_account: e.vs_account,
          msg_types: e.msg_types,
          period: e.period,
          fee_spend_limit: e.fee_spend_limit,
          created: e.created,
        })
      }

      // each entry has one open identifier row, and it holds the exported vid
      const open = await t.db('vid_history').whereNull('replaced_at').orderByRaw('vs_id::int8')
      expect(open.map((r) => [String(r.vs_id), r.vid])).toEqual(entries.map((e) => [e.id, e.vid]))

      const second = await replayRecordings({ db: t.db, registry, files: [files[1]], commitBlocks: 500 })
      expect(second.map((r) => [r.status, r.error ?? null])).toEqual([['done', null]])
      const restart = height + 1
      const seeded = await t
        .db('activity_items')
        .where({ origin: 'GENESIS', entity_type: 'VERIFIABLE_SERVICE' })
        .where('height', String(restart))
      expect(seeded).toEqual([])
      const closed = await t.db('vid_history').where('replaced_height', String(restart))
      expect(closed).toEqual([])

      // the rows are the ones of the events
      const oracle = await readVsOracle(files)
      const stored = await t.db('vid_history').orderBy('id')
      expect(
        stored
          .map((r) => [
            String(r.vs_id),
            r.vid,
            Number(r.acquired_height),
            r.replaced_height === null ? null : Number(r.replaced_height),
          ])
          .sort()
      ).toEqual(oracle.rows.map((r) => [String(r.vsId), r.vid, r.acquiredHeight, r.replacedHeight]).sort())
      expect(oracle.rows.filter((r) => r.replacedHeight !== null).length).toBeGreaterThan(0)
    } finally {
      await t.close()
    }
  }, 600000)
})
