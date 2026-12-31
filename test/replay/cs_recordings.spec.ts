import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import { jsonSchemaOf } from '../../src/modules/cs/json_store'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'

type Exported = Record<string, unknown> & { id: string; root_accreditation_ids: string[] }

const exportOf = (dir: string): { height: number; schemas: Exported[]; vpr: string } => {
  const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
  if (!file) throw new Error('no export in the recordings folder')
  const state = JSON.parse(readFileSync(path.join(dir, file), 'utf8'))
  return { height: Number(/\d+/.exec(file)?.[0]), schemas: state.app_state.cs.credential_schemas, vpr: state.chain_id }
}

// Events of the cs module in successful transactions, by type
async function csEvents(file: string): Promise<Map<string, number>> {
  const source = new RecordingSource(file)
  const header = await source.header()
  const codecs = createCodecs()
  const out = new Map<string, number>()
  for await (const raw of source.scan()) {
    const block = decodeBlock(raw, header.chain_id, codecs)
    for (const tx of block.txs) {
      if (tx.code !== 0) continue
      for (const ev of tx.events) {
        if (ev.module === 'cs' && ev.type.endsWith('_credential_schema')) out.set(ev.type, (out.get(ev.type) ?? 0) + 1)
      }
    }
  }
  return out
}

describe('credential schemas over the recordings', () => {
  test.each(RECORDING_SETS)(
    'segment 1 ends in the exported state, every event has its item, the restart compare finds the rest equal (%s)',
    async (_name, dir) => {
      const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
      const registry = await loadRegistry()
      const t = await openTestDb({}, [...registry.entities.values()].flat())
      try {
        const first = await replayRecordings({ db: t.db, registry, files: [files[0]], commitBlocks: 500 })
        expect(first.map((r) => [r.status, r.error ?? null])).toEqual([['done', null]])
        const { height, schemas } = exportOf(dir)

        const rows = await t.db('credential_schema_v').whereNull('valid_to').orderByRaw('entry_id::int8')
        expect(rows.map((r) => String(r.entry_id))).toEqual(schemas.map((s) => s.id))
        for (const [i, e] of schemas.entries()) {
          const row = rows[i]
          expect({
            id: String(row.entry_id),
            ecosystem_id: String(row.ecosystem_id),
            archived: row.archived,
            periods: [
              row.issuer_grantor_accreditation_validity_period,
              row.verifier_grantor_accreditation_validity_period,
              row.issuer_accreditation_validity_period,
              row.verifier_accreditation_validity_period,
              row.holder_accreditation_validity_period,
            ],
            modes: [
              row.issuer_onboarding_mode,
              row.verifier_onboarding_mode,
              row.holder_onboarding_mode,
              row.subject_kind,
              row.presentation_mode,
              row.credential_format,
              row.credential_anchoring,
            ],
            verifiers: row.verifier_credential_schema_ids.map(String),
            pvp: `${row.presentation_validity_period}s`,
            pricing: [row.pricing_asset_type, row.pricing_asset, row.digest_algorithm],
            json: await jsonSchemaOf(t.db, Number(e.id), height),
          }).toEqual({
            id: e.id,
            ecosystem_id: e.ecosystem_id,
            archived: e.archived,
            periods: [
              e.issuer_grantor_accreditation_validity_period,
              e.verifier_grantor_accreditation_validity_period,
              e.issuer_accreditation_validity_period,
              e.verifier_accreditation_validity_period,
              e.holder_accreditation_validity_period,
            ],
            modes: [
              e.issuer_onboarding_mode,
              e.verifier_onboarding_mode,
              e.holder_onboarding_mode,
              e.subject_kind,
              e.presentation_mode,
              e.credential_format,
              e.credential_anchoring,
            ],
            verifiers: e.verifier_credential_schema_ids,
            pvp: e.presentation_validity_period,
            pricing: [e.pricing_asset_type, e.pricing_asset, e.digest_algorithm],
            json: e.json_schema,
          })
        }

        const want = await csEvents(files[0])
        const items = await t
          .db('activity_items')
          .where({ entity_type: 'CREDENTIAL_SCHEMA', event_module: 'cs' })
          .select('event_type')
        const got = new Map<string, number>()
        for (const i of items) got.set(i.event_type, (got.get(i.event_type) ?? 0) + 1)
        expect([...got].sort()).toEqual([...want].sort())
        expect(want.get('create_credential_schema') ?? 0).toBe(schemas.length)

        const second = await replayRecordings({ db: t.db, registry, files: [files[1]], commitBlocks: 500 })
        expect(second.map((r) => [r.status, r.error ?? null])).toEqual([['done', null]])
        const seeded = await t
          .db('activity_items')
          .where({ origin: 'GENESIS', entity_type: 'CREDENTIAL_SCHEMA' })
          .where('height', String(height + 1))
        expect(seeded).toEqual([])
        const created = schemas.length + ((await csEvents(files[1])).get('create_credential_schema') ?? 0)
        expect(await t.db('credential_schema_json').count('* as n')).toEqual([{ n: String(created) }])
        expect(await t.db('credential_schema_v').whereNull('valid_to').count('* as n')).toEqual([
          { n: String(created) },
        ])
      } finally {
        await t.close()
      }
    },
    600000
  )
})

describe('credential schema items route through the ecosystem rows', () => {
  test.each(RECORDING_SETS)(
    'vs_ids and corporation_ids of every schema item are the ecosystem entry and its owner (%s)',
    async (name, dir) => {
      const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
      const registry = await loadRegistry()
      const t = await openTestDb({}, [...registry.entities.values()].flat())
      try {
        const done = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
        expect(done.map((r) => [r.status, r.error ?? null])).toEqual(files.map(() => ['done', null]))
        const at = (table: string, id: string, h: number) =>
          t
            .db(table)
            .where({ entry_id: id })
            .where('valid_from', '<=', h)
            .where((q) => q.whereNull('valid_to').orWhere('valid_to', '>', h))
            .first()
        const items = await t.db('activity_items').where({ entity_type: 'CREDENTIAL_SCHEMA' }).orderBy('id')
        // the m3b and m4 recordings have ecosystems and no schema
        if (name === 'm3b' || name === 'm4') expect(items).toEqual([])
        else expect(items.length).toBeGreaterThan(0)
        const seen = new Set<string>()
        for (const item of items) {
          const h = Number(item.height)
          const schema = await at('credential_schema_v', item.entity_key, h)
          const eco = await at('ecosystem_v', String(schema.ecosystem_id), h)
          const service = await at('verifiable_service_v', String(eco.vs_id), h)
          expect({
            key: item.entity_key,
            h,
            vs: item.vs_ids.map(String),
            corps: item.corporation_ids.map(String),
          }).toEqual({
            key: item.entity_key,
            h,
            vs: [String(eco.vs_id)],
            corps: [String(service.corporation_id)],
          })
          seen.add(String(eco.vs_id))
        }
        if (name !== 'm3b' && name !== 'm4') expect(seen.size).toBeGreaterThan(1)
      } finally {
        await t.close()
      }
    },
    600000
  )
})
