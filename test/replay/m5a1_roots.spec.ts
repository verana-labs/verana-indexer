import { existsSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb } from '../db/core/harness'
import { M5A1_SYNTHETIC_DIR, RECORDING_SETS } from '../helper/recordings'
import { type ChainEvent, readBlocks, readHeader } from './recording'

const SYNTHETIC_DIR = M5A1_SYNTHETIC_DIR

const sets: [string, string[]][] = [
  ...RECORDING_SETS.map(([name, dir]): [string, string[]] => [
    name,
    ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f)),
  ]),
  ...(SYNTHETIC_DIR && existsSync(SYNTHETIC_DIR)
    ? readdirSync(SYNTHETIC_DIR)
        .filter((f) => /^run-.*\.jsonl\.gz$/.test(f))
        .map((f): [string, string[]] => [`synthetic ${f}`, [path.join(SYNTHETIC_DIR, f)]])
    : []),
].filter(([, files]) => files.every((f) => existsSync(f)))

const attr = (ev: ChainEvent, key: string): string | undefined => ev.attributes.find((a) => a.key === key)?.value

interface RootEvent {
  height: number
  type: string
  schema: string
  after: string[]
  endBlock: boolean
}

type Lists = Map<string, string[]>

const genesisLists = (genesis: Record<string, unknown>): Lists => {
  const cs = ((genesis.app_state as Record<string, unknown> | undefined)?.cs ?? {}) as {
    credential_schemas?: unknown[]
  }
  const out: Lists = new Map()
  for (const s of (cs.credential_schemas ?? []) as { id: string; root_accreditation_ids?: string[] }[])
    out.set(String(s.id), (s.root_accreditation_ids ?? []).map(String))
  return out
}

// The root lists of the schemas after each event of a segment, from the raw events alone
async function model(file: string, start: Lists): Promise<{ events: RootEvent[]; end: Lists }> {
  const lists: Lists = new Map([...start].map(([k, v]) => [k, [...v]]))
  const events: RootEvent[] = []
  for await (const line of readBlocks(file)) {
    const results = line.block_results
    const groups: [ChainEvent[], boolean][] = [
      ...(results.txs_results ?? []).filter((r) => r.code === 0).map((r): [ChainEvent[], boolean] => [r.events, false]),
      [results.finalize_block_events ?? [], true],
    ]
    for (const [evs, endBlock] of groups) {
      for (const ev of evs) {
        if (!['create_root_accreditation', 'revoke_accreditation', 'expire_accreditation'].includes(ev.type)) continue
        if (attr(ev, 'module') !== 'ac' && attr(ev, 'module') !== undefined) continue
        const schema = String(attr(ev, 'schema_id'))
        const id = String(attr(ev, 'accreditation_id'))
        const held = lists.get(schema) ?? []
        let next: string[]
        if (ev.type === 'create_root_accreditation') next = [...held, id]
        else if (attr(ev, 'role') === 'ECOSYSTEM') next = held.filter((x) => x !== id)
        else continue
        lists.set(schema, next)
        events.push({ height: line.height, type: ev.type, schema, after: next, endBlock })
      }
    }
  }
  return { events, end: lists }
}

const render = (lists: Lists): [string, string[]][] =>
  [...lists].filter(([, v]) => v.length > 0).sort((a, b) => Number(a[0]) - Number(b[0]))

describe('root accreditation lists over the recordings (X1)', () => {
  test.each(sets)(
    'every root event has its schema item and the lists end as the chain left them (%s)',
    async (_name, files) => {
      const registry = await loadRegistry()
      const t = await openTestDb({}, [...registry.entities.values()].flat())
      try {
        let lists: Lists = genesisLists((await readHeader(files[0])).genesis)
        for (const [i, file] of files.entries()) {
          const header = await readHeader(file)
          if (i > 0) {
            // the restart compare takes the exported lists: the model must already agree with them
            expect(render(genesisLists(header.genesis))).toEqual(render(lists))
          }
          const done = await replayRecordings({ db: t.db, registry, files: [file], commitBlocks: 500 })
          expect(done.map((r) => [r.status, r.error ?? null])).toEqual([['done', null]])
          const seen = await model(file, genesisLists(header.genesis))
          const first = header.initial_height
          const items = (await t
            .db('activity_items')
            .where({ entity_type: 'CREDENTIAL_SCHEMA', event_module: 'ac' })
            .where('height', '>=', String(first))
            .orderBy('id')) as Record<string, unknown>[]
          expect(items.map((x) => [Number(x.height), x.event_type, x.entity_key])).toEqual(
            seen.events.map((e) => [e.height, e.type, e.schema])
          )
          for (const [n, item] of items.entries()) {
            const e = seen.events[n]
            expect((item.changes as { root_accreditation_ids: string[] }).root_accreditation_ids).toEqual(e.after)
            if (e.endBlock) expect([item.origin, item.tx_hash]).toEqual(['END_BLOCK', null])
          }
          lists = seen.end
          const stored = (await t.db('credential_schema_v').whereNull('valid_to')) as Record<string, unknown>[]
          const got: Lists = new Map(
            stored.map((r) => [String(r.entry_id), (r.root_accreditation_ids as string[]).map(String)])
          )
          expect(render(got)).toEqual(render(lists))
          const seeded = await t
            .db('activity_items')
            .where({ origin: 'GENESIS', entity_type: 'CREDENTIAL_SCHEMA' })
            .where('height', String(first))
          if (i > 0) expect(seeded.filter((s) => 'root_accreditation_ids' in (s.changes as object))).toEqual([])
        }
      } finally {
        await t.close()
      }
    },
    900000
  )
})
