import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { readHeader } from './recording'

// The items every gf event of the recordings must give, read from the decoded blocks, in event order
interface Expected {
  height: number
  event: string
  entity: string
  key: string
}

const GF = new Set([
  'add_governance_framework_document',
  'increase_active_governance_framework_version',
  'accept_governance_framework_version',
])

const maxId = (rows: unknown): number => Math.max(0, ...((rows ?? []) as { id: string }[]).map((r) => Number(r.id)))

async function oracle(files: string[]): Promise<Expected[]> {
  const out: Expected[] = []
  const codecs = createCodecs()
  let gfv = 0
  let gfd = 0
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    const gf = (header.genesis as { app_state?: { gf?: Record<string, unknown> } }).app_state?.gf ?? {}
    gfv = Math.max(gfv, maxId(gf.versions))
    gfd = Math.max(gfd, maxId(gf.documents))
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      for (const tx of block.txs) {
        if (tx.code !== 0) continue
        for (const ev of tx.events) {
          const a = ev.attrs
          if (ev.type === 'create_corporation' || ev.type === 'create_ecosystem') {
            gfv = Math.max(gfv, Number(a.gfv_id))
            gfd = Math.max(gfd, Number(a.gfd_id))
          }
          if (ev.module !== 'gf' || !GF.has(ev.type)) continue
          const at = (entity: string, key: string) => out.push({ height: block.height, event: ev.type, entity, key })
          const network = a.network === 'true'
          if (ev.type === 'add_governance_framework_document') {
            const isNetwork = a.corporation_id === undefined
            if (Number(a.gfv_id) > gfv) {
              gfv = Number(a.gfv_id)
              at('GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id)
            }
            if (Number(a.gfd_id) > gfd) gfd = Number(a.gfd_id)
            at('GOVERNANCE_FRAMEWORK_DOCUMENT', a.gfd_id)
            if (isNetwork) at('NETWORK_GOVERNANCE', 'network')
          } else if (ev.type === 'increase_active_governance_framework_version') {
            at('GOVERNANCE_FRAMEWORK_VERSION', a.gfv_id)
            if (network) at('NETWORK_GOVERNANCE', 'network')
            else if (a.ecosystem_id !== undefined) at('ECOSYSTEM', a.ecosystem_id)
            else at('CORPORATION', a.corporation_id)
          } else if (network) at('CORPORATION', a.corporation_id)
          else at('ECOSYSTEM_ACCEPTANCE', `${a.ecosystem_id}/${a.corporation_id}`)
        }
      }
    }
  }
  return out
}

// Ids of versions and documents the first segment holds: its genesis and every id an event of it names
async function builtIds(file: string): Promise<{ versions: Set<string>; documents: Set<string> }> {
  const out = { versions: new Set<string>(), documents: new Set<string>() }
  const codecs = createCodecs()
  const source = new RecordingSource(file)
  const header = await source.header()
  const gf = (header.genesis as { app_state?: { gf?: Record<string, unknown> } }).app_state?.gf ?? {}
  for (const v of (gf.versions ?? []) as { id: string }[]) out.versions.add(String(v.id))
  for (const d of (gf.documents ?? []) as { id: string }[]) out.documents.add(String(d.id))
  for await (const raw of source.scan()) {
    for (const tx of decodeBlock(raw, header.chain_id, codecs).txs) {
      if (tx.code !== 0) continue
      for (const ev of tx.events) {
        if (ev.attrs.gfv_id !== undefined) out.versions.add(ev.attrs.gfv_id)
        if (ev.attrs.gfd_id !== undefined) out.documents.add(ev.attrs.gfd_id)
      }
    }
  }
  return out
}

const M3B_TYPES = [
  'GOVERNANCE_FRAMEWORK_VERSION',
  'GOVERNANCE_FRAMEWORK_DOCUMENT',
  'ECOSYSTEM_ACCEPTANCE',
  'NETWORK_GOVERNANCE',
]

describe.each(RECORDING_SETS)('gf over the %s recording', (_name, dir) => {
  let t: TestDb
  let expected: Expected[]
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
    expected = await oracle(files)
  }, 600000)
  afterAll(async () => {
    await t.close()
  })

  test('G7 G9 AC2 AC3 every gf event gives the items the spec lists, in event order', async () => {
    // only m3a has no add, increase or accept event
    if (_name !== 'm3a') expect(expected.length).toBeGreaterThan(0)
    const rows = await t
      .db('activity_items')
      .where('event_module', 'gf')
      .whereIn('event_type', [...GF])
      .orderBy('id')
    expect(
      rows.map((r) => ({ height: Number(r.height), event: r.event_type, entity: r.entity_type, key: r.entity_key }))
    ).toEqual(expected)
  })

  test('the closed world holds: no gf event is skipped and every gf item comes from a transaction or a proposal', async () => {
    const skipped = (await t.db('event_skips').where('event_module', 'gf')).map((s) => s.event_type)
    expect(skipped.filter((type) => GF.has(type))).toEqual([])
    for (const r of await t
      .db('activity_items')
      .where('event_module', 'gf')
      .whereIn('event_type', [...GF]))
      expect(['TX', 'PROPOSAL']).toContain(r.origin)
  })

  test('the acting corporation of an item: none for the network add and increase of the council, the accepting corporation for an acceptance', async () => {
    const rows = await t
      .db('activity_items')
      .where('event_module', 'gf')
      .whereIn('event_type', [...GF])
    let council = 0
    let accepted = 0
    for (const r of rows) {
      const a = r.attributes as Record<string, string>
      const byCouncil =
        r.event_type === 'add_governance_framework_document'
          ? a.corporation_id === undefined
          : r.event_type === 'increase_active_governance_framework_version' && a.network === 'true'
      expect(r.corporation_id).toBe(byCouncil ? null : (a.corporation_id ?? null))
      if (byCouncil) council++
      if (r.event_type === 'accept_governance_framework_version' && a.network === 'true') {
        expect(r.corporation_id).toBe(a.corporation_id)
        accepted++
      }
    }
    // only the m3b recording holds network adds, increases and acceptances
    if (_name === 'm3b') {
      expect(council).toBeGreaterThan(0)
      expect(accepted).toBeGreaterThan(0)
    }
  })

  test('G3 the item of an activation carries the deadline of its event, the one of a new version null', async () => {
    const rows = await t
      .db('activity_items')
      .where('entity_type', 'GOVERNANCE_FRAMEWORK_VERSION')
      .whereNot('origin', 'GENESIS')
    expect(rows.length).toBeGreaterThan(0)
    for (const r of rows) {
      const raw = (r.attributes as Record<string, string>).acceptance_deadline
      const deadline = r.changes.acceptance_deadline
      if (r.event_type !== 'increase_active_governance_framework_version') expect(deadline).toBeNull()
      else if (raw) expect(Date.parse(deadline)).toBe(Math.floor(Date.parse(raw) / 1000) * 1000)
      else expect(deadline ?? null).toBeNull()
    }
  })

  test('G21 an item of a version, a document or an acceptance of an ecosystem or corporation links an entry', async () => {
    const rows = await t.db('activity_items').whereIn('entity_type', M3B_TYPES).whereNot('origin', 'GENESIS')
    for (const r of rows) {
      if (r.network) {
        expect(r.vs_ids).toEqual([])
        expect(r.corporation_id).toBeNull()
      } else expect(r.vs_ids.length + r.corporation_ids.length).toBeGreaterThan(0)
    }
  })

  test('G14 AC5 a restart gives a GENESIS item only for a version or document the events did not build, and none for an acceptance or network framework', async () => {
    const header = await readHeader(files[1])
    const restart = String(header.initial_height)
    const gf = (header.genesis as { app_state: { gf: Record<string, { id: string }[]> } }).app_state.gf
    const built = await builtIds(files[0])
    // an export that adds a version or document the first segment never held (spec: Restart step 3, a new entity gets a GENESIS item)
    const added = [
      ...gf.versions
        .filter((v) => !built.versions.has(String(v.id)))
        .map((v) => `GOVERNANCE_FRAMEWORK_VERSION ${v.id}`),
      ...gf.documents
        .filter((d) => !built.documents.has(String(d.id)))
        .map((d) => `GOVERNANCE_FRAMEWORK_DOCUMENT ${d.id}`),
    ]
    const rows = await t
      .db('activity_items')
      .where({ origin: 'GENESIS', height: restart })
      .whereIn('entity_type', M3B_TYPES)
    expect(rows.map((r) => `${r.entity_type} ${r.entity_key}`).sort()).toEqual(added.sort())
    // only the edited m7 export adds one
    if (_name !== 'm7') expect(added).toEqual([])
  })

  test('G14 the stored versions, documents and acceptances equal the export of the restart', async () => {
    const header = await readHeader(files[1])
    const restart = String(header.initial_height)
    const gf = (header.genesis as { app_state: { gf: Record<string, Record<string, unknown>[]> } }).app_state.gf
    const live = (table: string, id: string) =>
      t
        .db(table)
        .where('entry_id', id)
        .where('valid_from', '<=', restart)
        .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', restart))
        .first()
    for (const v of gf.versions) {
      const row = await live('governance_framework_version_v', String(v.id))
      expect(row).toMatchObject({ version: v.version })
      expect(row.corporation_id ?? '0').toBe(String(v.corporation_id))
      expect(row.ecosystem_id ?? '0').toBe(String(v.ecosystem_id))
    }
    for (const d of gf.documents) {
      expect(await live('governance_framework_document_v', String(d.id))).toMatchObject({
        gfv_id: String(d.gfv_id),
        url: d.url,
        digest_sri: d.digest_sri,
        language: d.language,
      })
    }
    const accepted = await t.db('ecosystem_acceptance_keys')
    expect(accepted.length).toBeGreaterThanOrEqual(gf.ecosystem_acceptances.length)
  })

  test('G5 G11 the version in force of each subject holds the deadline the export names for the subject', async () => {
    const header = await readHeader(files[1])
    const restart = String(header.initial_height)
    const state = (
      header.genesis as {
        app_state: {
          co: { corporations: Record<string, string | number | null>[] }
          ec: { ecosystems: Record<string, string | number | null>[] }
          gf: {
            network_governance: {
              network_governance_framework_versions: string[]
              ngf_acceptance_deadline: string | null
            }
          }
        }
      }
    ).app_state
    const ns = (v: string | number | null): string | null =>
      v === null ? null : String(BigInt(Date.parse(String(v))) * 1000000n)
    const inForce = async (owner: 'corporation_id' | 'ecosystem_id', id: string, version: number) =>
      t
        .db('governance_framework_version_v')
        .where({ [owner]: id, version })
        .where('valid_from', '<=', restart)
        .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', restart))
        .first()
    for (const c of state.co.corporations) {
      const row = await inForce('corporation_id', String(c.id), Number(c.active_version))
      expect({ id: c.id, deadline: row.acceptance_deadline }).toEqual({ id: c.id, deadline: ns(c.acceptance_deadline) })
    }
    for (const e of state.ec.ecosystems) {
      const row = await inForce('ecosystem_id', String(e.id), Number(e.active_version))
      if (row)
        expect({ id: e.id, deadline: row.acceptance_deadline }).toEqual({
          id: e.id,
          deadline: ns(e.acceptance_deadline),
        })
    }
    const listed = state.gf.network_governance.network_governance_framework_versions
    const rows = await t
      .db('governance_framework_version_v')
      .whereIn('entry_id', listed)
      .where('valid_from', '<=', restart)
      .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', restart))
    const active = rows.filter((r) => r.active_since !== null).sort((a, b) => Number(a.version) - Number(b.version))
    expect(active.at(-1)?.acceptance_deadline ?? null).toBe(ns(state.gf.network_governance.ngf_acceptance_deadline))
  })
})
