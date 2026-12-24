import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { sameState } from '../../src/core/genesis/seed'
import { loadRegistry } from '../../src/core/registry'
import type { SeedCtx } from '../../src/core/types'
import { ACCREDITATION } from '../../src/modules/ac/entities'
import { seedAccreditations } from '../../src/modules/ac/seed'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { differences, expectedCounters, loggedCounters } from '../helper/m5b_counters'
import { M5A1_DIR, M5A1_SYNTHETIC_DIR, RECORDING_SETS } from '../helper/recordings'

// biome-ignore lint/suspicious/noExplicitAny: untyped JSON of exports and rows
type Any = any

const SETS: [string, string][] = RECORDING_SETS
const SYNTHETIC = M5A1_SYNTHETIC_DIR
const M5A1 = M5A1_DIR

const exportOf = (dir: string): { height: number; state: Any } => {
  const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
  if (!file) throw new Error('no export in the recordings folder')
  return {
    height: Number(/\d+/.exec(file)?.[0]),
    state: JSON.parse(readFileSync(path.join(dir, file), 'utf8')).app_state,
  }
}

async function open(): Promise<{ t: TestDb; registry: Awaited<ReturnType<typeof loadRegistry>> }> {
  const registry = await loadRegistry()
  return { t: await openTestDb({}, [...registry.entities.values()].flat()), registry }
}

async function replay(t: TestDb, registry: Awaited<ReturnType<typeof loadRegistry>>, files: string[]): Promise<void> {
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  expect(results.map((r) => [r.status, r.error ?? null])).toEqual(files.map(() => ['done', null]))
}

const current = (t: TestDb) => t.db('accreditation_v').whereNull('valid_to')
const _idsOf = (rows: Any[]): number[] => rows.map((r) => Number(r.entry_id)).sort((a, b) => a - b)

describe('accreditations over the recordings', () => {
  test.each(SETS)(
    'segment 1 ends in the exported accreditations, and the restart compare finds them equal (%s)',
    async (_name, dir) => {
      const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
      const { t, registry } = await open()
      try {
        await replay(t, registry, [files[0]])
        const { height, state } = exportOf(dir)
        const exported: Any[] = state.ac?.accreditations ?? []

        // every exported entry is held with the exported state; the others have been ended
        const records = await seedAccreditations(state, {
          trx: t.db,
          genesis: { initialHeight: 1, genesisTimeNs: 0n },
          store: { getMany: async () => new Map() },
        } as unknown as SeedCtx)
        const rows = await current(t)
        const held = new Map(rows.map((r: Any) => [String(r.entry_id), r]))
        for (const record of records) {
          const version = await t.store.get(t.db, ACCREDITATION, Number(record.key), height)
          expect({ id: record.key, held: version !== null }).toEqual({ id: record.key, held: true })
          expect({ id: record.key, same: sameState(ACCREDITATION, version?.fields ?? {}, record.fields) }).toEqual({
            id: record.key,
            same: true,
          })
        }
        const wanted = new Set(exported.map((e) => String(e.id)))
        for (const [id, row] of held)
          if (!wanted.has(id)) expect({ id, gone: row.deleted === true }).toEqual({ id, gone: true })
        expect(held.size).toBeGreaterThanOrEqual(exported.length)

        // every accreditation event has an item, and an item is a creation, a change, an end or a sweep
        const types = (await t.db('activity_items').where({ entity_type: 'ACCREDITATION' }).distinct('event_type')).map(
          (r: Any) => r.event_type
        )
        for (const type of types)
          expect(
            [
              'start_onboarding',
              'renew_onboarding',
              'validate_onboarding',
              'withdraw_onboarding_request',
              'create_root_accreditation',
              'self_create_accreditation',
              'set_accreditation_effective_until',
              'revoke_accreditation',
              'expire_accreditation',
              'expire_accreditation_skipped',
              null,
            ].includes(type)
          ).toBe(true)

        // the second segment's genesis finds the state equal; an edited export removes exactly the entries it drops
        const editedFile = path.join(dir, `export-${height}-edited.json`)
        const kept = existsSync(editedFile)
          ? new Set<string>(
              (JSON.parse(readFileSync(editedFile, 'utf8')).app_state.ac?.accreditations ?? []).map((e: Any) =>
                String(e.id)
              )
            )
          : wanted
        const dropped = [...wanted].filter((id) => !kept.has(id)).sort()
        await replay(t, registry, [files[1]])
        const found = await t
          .db('activity_items')
          .where({ origin: 'GENESIS', entity_type: 'ACCREDITATION' })
          .where('height', String(height + 1))
        expect(found.map((r: Any) => r.entity_key).sort()).toEqual(dropped)
        for (const r of found) expect(r.changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED' })
      } finally {
        await t.close()
      }
    },
    600000
  )

  test.each(SETS)(
    'an ended entry holds a complete marker and a live one none (%s)',
    async (_name, dir) => {
      const { t, registry } = await open()
      try {
        await replay(
          t,
          registry,
          ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
        )
        for (const row of await current(t)) {
          if (!row.deleted) {
            expect([row.deleted_at, row.deleted_height, row.end_reason, row.deleted_tx_hash, row.swept_height]).toEqual(
              [null, null, null, null, null]
            )
            continue
          }
          expect(['EXPIRED', 'REVOKED', 'SLASHED', 'WITHDRAWN', 'GENESIS_REMOVED']).toContain(row.end_reason)
          expect(row.deleted_at).not.toBeNull()
          expect(row.deleted_height).not.toBeNull()
          if (row.end_reason !== 'EXPIRED') expect(row.swept_height).toBeNull()
        }
      } finally {
        await t.close()
      }
    },
    600000
  )
})

const synthetic = (file: string): string => path.join(SYNTHETIC, file)
const kit = (...files: string[]): boolean =>
  files.every((f) => existsSync(synthetic(f))) && existsSync(path.join(M5A1, 'seg1.jsonl.gz'))
const run = (ok: boolean) => (ok ? test : test.skip)

describe('the synthetic continuations of the M5a1 chain', () => {
  const seg1 = (): string => path.join(M5A1, 'seg1.jsonl.gz')

  run(kit('run-ac-due-backlog.jsonl.gz'))(
    'a backlog of 1,200 due entries is swept 1,000 at the first block and the rest at the next',
    async () => {
      const { t, registry } = await open()
      try {
        await replay(t, registry, [seg1(), synthetic('run-ac-due-backlog.jsonl.gz')])
        const sweeps = await t
          .db('activity_items')
          .where({ entity_type: 'ACCREDITATION', event_type: 'expire_accreditation' })
          .select('height')
          .count('* as n')
          .groupBy('height')
          .orderBy('height')
        const perBlock = sweeps.map((r: Any) => Number(r.n))
        expect(perBlock.slice(-2)).toEqual([1000, 202])
        const ended = await current(t).where('end_reason', 'EXPIRED').whereNotNull('swept_height')
        expect(ended.length).toBeGreaterThanOrEqual(1202)
      } finally {
        await t.close()
      }
    },
    600000
  )

  run(kit('run-ac-due-at-genesis.jsonl.gz'))(
    'an entry due at the genesis time is held live and left to its sweep when the index holds it unchanged',
    async () => {
      const { t, registry } = await open()
      try {
        await replay(t, registry, [seg1(), synthetic('run-ac-due-at-genesis.jsonl.gz')])
        const items = await t
          .db('activity_items')
          .where({ origin: 'GENESIS', entity_type: 'ACCREDITATION' })
          .select('entity_key', 'changes')
        const keys = items.map((i: Any) => i.entity_key)
        expect(keys).not.toContain('8')
        expect(keys).not.toContain('44')
        const row = await current(t).where('entry_id', 8).first()
        expect(row).toMatchObject({ deleted: true, end_reason: 'EXPIRED' })
        expect(row.swept_height).not.toBeNull()
      } finally {
        await t.close()
      }
    },
    600000
  )

  run(kit('run-restart-removed.jsonl.gz'))(
    'an entry the export no longer holds ends as GENESIS_REMOVED with its item and a modified time of the genesis',
    async () => {
      const { t, registry } = await open()
      try {
        await replay(t, registry, [seg1(), synthetic('run-restart-removed.jsonl.gz')])
        const removed = await current(t).where('end_reason', 'GENESIS_REMOVED')
        expect(removed.length).toBeGreaterThan(0)
        for (const row of removed) {
          const item = await t
            .db('activity_items')
            .where({ entity_type: 'ACCREDITATION', entity_key: String(row.entry_id), origin: 'GENESIS' })
            .orderBy('id', 'desc')
            .first()
          expect(item.changes).toMatchObject({ deleted: true, end_reason: 'GENESIS_REMOVED' })
          expect(String(row.modified)).toBe(String(item.time_ns))
          expect(row.deleted_tx_hash).toBeNull()
        }
      } finally {
        await t.close()
      }
    },
    600000
  )

  run(kit('blocks-expire-skipped.jsonl.gz'))(
    'a skipped sweep leaves the entry ended with swept_height null',
    async () => {
      const { t, registry } = await open()
      try {
        await replay(t, registry, [seg1(), synthetic('blocks-expire-skipped.jsonl.gz')])
        const skipped = await t
          .db('activity_items')
          .where({ entity_type: 'ACCREDITATION', event_type: 'expire_accreditation_skipped' })
        expect(skipped.length).toBeGreaterThan(0)
        for (const item of skipped) {
          expect(item.changes).toMatchObject({ deleted: true, end_reason: 'EXPIRED', swept_height: null })
          const row = await current(t).where('entry_id', Number(item.entity_key)).first()
          expect(row).toMatchObject({ deleted: true, swept_height: null })
        }
        const last = (await t.db('blocks').max('height as h').first()) as { h: string }
        const height = Number(last.h)
        expect({
          height,
          diff: differences(await expectedCounters(t.db, height), await loggedCounters(t.db, height)),
        }).toEqual({
          height,
          diff: [],
        })
      } finally {
        await t.close()
      }
    },
    600000
  )

  run(kit('blocks-expire-skipped.jsonl.gz', 'run-restart-after-skip.jsonl.gz'))(
    'a restart after a skipped sweep applies and keeps swept_height null for the skipped entries',
    async () => {
      const { t, registry } = await open()
      try {
        await replay(t, registry, [
          seg1(),
          synthetic('blocks-expire-skipped.jsonl.gz'),
          synthetic('run-restart-after-skip.jsonl.gz'),
        ])
        const skipped = await t
          .db('activity_items')
          .where({ entity_type: 'ACCREDITATION', event_type: 'expire_accreditation_skipped' })
          .select('entity_key')
        for (const { entity_key: id } of skipped) {
          const row = await current(t).where('entry_id', Number(id)).first()
          expect(row.deleted).toBe(true)
          expect(row.swept_height).toBeNull()
        }
      } finally {
        await t.close()
      }
    },
    600000
  )
})
