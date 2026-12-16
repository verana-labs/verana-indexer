import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { dispatchKey, VPR_MODULES } from '../../src/core/apply/event_key'
import { createCodecs, decodeBlock } from '../../src/core/decode'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { buildRegistry } from '../../src/core/registry'
import { defineModule, type SeedRecord } from '../../src/core/types'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb } from '../db/core/harness'
import { NUMERIC_ENTITY } from '../fixtures/entities'
import { RECORDINGS_DIR } from '../helper/recordings'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')
const full = RECORDINGS_DIR

interface AppState {
  vs?: { verifiable_services?: { id: string; vid: string }[] }
}

// Test-only module: skips every VPR event the recordings hold, seeds the verifiable services as numeric entries
async function recordedModule(files: string[]) {
  const codecs = createCodecs()
  const skips = new Set<string>()
  for (const file of files) {
    const source = new RecordingSource(file)
    const chainId = (await source.header()).chain_id
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, chainId, codecs)
      const all = [...block.beginBlock, ...block.endBlock, ...block.preBlock, ...block.txs.flatMap((t) => t.events)]
      for (const ev of all) {
        const key = dispatchKey(ev)
        if (VPR_MODULES.has(key.split('/')[0])) skips.add(key)
      }
    }
  }
  return defineModule({
    name: 'recorded',
    entities: [{ ...NUMERIC_ENTITY, seeded: true }],
    handlers: {},
    skips: [...skips].sort(),
    seedAfter: [],
    ticks: [],
    seed: (appState): SeedRecord[] =>
      ((appState as AppState).vs?.verifiable_services ?? []).map((v) => ({
        entityType: 'FX_NUMERIC',
        key: v.id,
        fields: { name: v.vid },
      })),
  })
}

async function replayBoth(seg1: string, seg2: string) {
  const mod = await recordedModule([seg1, seg2])
  const t = await openTestDb({}, [NUMERIC_ENTITY])
  try {
    const started = Date.now()
    const results = await replayRecordings({
      db: t.db,
      registry: buildRegistry([mod]),
      files: [seg1, seg2],
      commitBlocks: 500,
    })
    const elapsed = Date.now() - started
    const segments = await t.db('segments').orderBy('seq')
    const state = await t.db('indexer_state').first()
    const genesis = async (f: string) => (await new RecordingSource(f).genesis()).app_state as AppState
    const [a, b] = [await genesis(seg1), await genesis(seg2)]
    const was = new Map((a.vs?.verifiable_services ?? []).map((v) => [v.id, v.vid]))
    const fresh = (b.vs?.verifiable_services ?? []).filter((v) => was.get(v.id) !== v.vid).length
    const genesisItems = await t.db('activity_items').where('origin', 'GENESIS').count('* as n').first()
    const blocks = await t.db('blocks').count('* as n').first()
    const skipped = await t.db('event_skips').sum('count as n').first()
    return {
      results,
      elapsed,
      segments,
      state,
      fresh,
      genesisItems: Number(genesisItems?.n),
      blocks: Number(blocks?.n),
      skipped: Number(skipped?.n),
    }
  } finally {
    await t.close()
  }
}

describe('applier over the recordings', () => {
  test('a cut of segment 1 then segment 2 (gap between them): completes, restart compare runs', async () => {
    const r = await replayBoth(path.join(fixtures, 'seg1-cut.jsonl.gz'), path.join(fixtures, 'seg2.jsonl.gz'))
    expect(r.results.map((x) => x.status)).toEqual(['done', 'done'])
    expect(r.segments).toMatchObject([
      { seq: 1, chain_id: 'vna-idx5-1', kind: 'FIRST', initial_height: '1', last_height: '340', vpr_id: 'vna-idx5-1' },
      {
        seq: 2,
        chain_id: 'vna-idx5-2',
        kind: 'EXPORTED',
        initial_height: '919',
        last_height: null,
        vpr_id: 'vna-idx5-1',
      },
    ])
    expect(r.state).toMatchObject({ history_complete: true, vpr_id: 'vna-idx5-1', processed_height: '961' })
    expect(r.blocks).toBe(340 + 43)
    expect(r.genesisItems).toBe(3 + r.fresh)
    expect(r.skipped).toBeGreaterThan(0)
  })

  test('segment 1 (918 blocks) then segment 2 (43 blocks): 919 = 918 + 1', async () => {
    const r = await replayBoth(path.join(full, 'seg1.jsonl.gz'), path.join(full, 'seg2.jsonl.gz'))
    expect(r.results.map((x) => [x.status, x.blocks])).toEqual([
      ['done', 918],
      ['done', 43],
    ])
    expect(r.segments).toMatchObject([
      { seq: 1, initial_height: '1', last_height: '918' },
      { seq: 2, initial_height: '919', last_height: null },
    ])
    expect(r.state).toMatchObject({ history_complete: true, vpr_id: 'vna-idx5-1', processed_height: '961' })
    expect(r.genesisItems).toBe(3 + r.fresh)
  })
})
