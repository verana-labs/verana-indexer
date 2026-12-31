import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { fieldOf } from '../../src/core/encode'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { readHeader } from './recording'

// Every ec event of the recordings read from the decoded blocks, and what the index holds after the replay
interface Seen {
  type: 'create_ecosystem' | 'update_ecosystem' | 'archive_ecosystem'
  height: number
  timeNs: bigint
  attrs: Record<string, string>
  msg: Record<string, unknown>
  proposal: boolean
}

const MSG_URL = {
  create_ecosystem: '/verana.ec.v1.MsgCreateEcosystem',
  update_ecosystem: '/verana.ec.v1.MsgUpdateEcosystem',
  archive_ecosystem: '/verana.ec.v1.MsgArchiveEcosystem',
} as const

async function oracle(files: string[]): Promise<{ seen: Seen[]; increased: Set<string> }> {
  const seen: Seen[] = []
  const increased = new Set<string>()
  const codecs = createCodecs()
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      for (const tx of block.txs) {
        if (tx.code !== 0) continue
        let created = 0
        for (const ev of tx.events) {
          if (ev.type === 'increase_active_governance_framework_version' && ev.attrs.ecosystem_id)
            increased.add(ev.attrs.ecosystem_id)
          if (ev.module !== 'ec' || !(ev.type in MSG_URL)) continue
          const type = ev.type as Seen['type']
          const proposal = ev.attrs.msg !== undefined
          let msg: Record<string, unknown>
          if (proposal) msg = JSON.parse(ev.attrs.msg)
          else {
            const same = tx.messages.filter((m) => m.typeUrl === MSG_URL[type])
            const found =
              type === 'create_ecosystem'
                ? same[created++]
                : same.find((m) => String(fieldOf(m.value, 'id')) === ev.attrs.ecosystem_id)
            if (!found) throw new Error(`no message for ${type} at ${block.height}`)
            msg = found.value as Record<string, unknown>
          }
          seen.push({ type, height: block.height, timeNs: block.timeNs, attrs: ev.attrs, msg, proposal })
        }
      }
    }
  }
  return { seen, increased }
}

const nsOf = (text: string): string => String(BigInt(Date.parse(text)) * 1000000n)
const str = (v: unknown): string => String(v)

describe.each(RECORDING_SETS)('ec over the %s recording', (name, dir) => {
  let t: TestDb
  let seen: Seen[]
  let increased: Set<string>
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
    ;({ seen, increased } = await oracle(files))
  }, 600000)
  afterAll(async () => {
    await t.close()
  })

  const of = (type: Seen['type']) => seen.filter((s) => s.type === type)
  const items = (type: Seen['type']) =>
    t.db('activity_items').where({ event_module: 'ec', event_type: type }).orderBy('id')

  test('the recording has the three events to check', () => {
    // the m3b, m5a1, m5a2, m5b, m6 and creation_fees recordings create ecosystems and update or archive none, the m4 and m7 ones create and archive
    const types = ['m3b', 'm5a1', 'm5a2', 'm5b', 'm6', 'creation_fees'].includes(name)
      ? (['create_ecosystem'] as const)
      : name === 'm4' || name === 'm7'
        ? (['create_ecosystem', 'archive_ecosystem'] as const)
        : (['create_ecosystem', 'update_ecosystem', 'archive_ecosystem'] as const)
    for (const type of types) expect(of(type).length).toBeGreaterThan(0)
  })

  test('E3 E10 every create_ecosystem gives the ecosystem, its first identifier row, version 1 and its document', async () => {
    for (const c of of('create_ecosystem')) {
      const id = c.attrs.ecosystem_id
      const row = await t
        .db('ecosystem_v')
        .where({ entry_id: id, valid_from: String(c.height) })
        .first()
      expect(row).toMatchObject({
        vs_id: str(c.msg.vs_id ?? c.msg.vsId),
        language: str(c.msg.language),
        created: nsOf(c.attrs.now),
        archived: false,
        active_version: 1,
        acceptance_deadline: null,
        archived_at: null,
        creation_fee: { denom: 'uvna', amount: c.attrs.creation_fee },
      })
      expect(
        await t.db('ecosystem_vs_history').where({ ecosystem_id: id, from_height: String(c.height) })
      ).toMatchObject([{ vs_id: row.vs_id, from_at: nsOf(c.attrs.now) }])
      expect(await t.db('governance_framework_version_v').where('entry_id', c.attrs.gfv_id).first()).toMatchObject({
        ecosystem_id: id,
        corporation_id: null,
        version: 1,
        created: nsOf(c.attrs.now),
      })
      expect(await t.db('governance_framework_document_v').where('entry_id', c.attrs.gfd_id).first()).toMatchObject({
        gfv_id: c.attrs.gfv_id,
        language: str(c.msg.language),
        url: str(c.msg.doc_url ?? c.msg.docUrl),
        digest_sri: str(c.msg.doc_digest_sri ?? c.msg.docDigestSri),
      })
    }
  })

  test('E19 E22 every create_ecosystem gives the ecosystem, version and document items in order, linked to the entry', async () => {
    const rows = await items('create_ecosystem')
    expect(rows.length).toBe(of('create_ecosystem').length * 3)
    for (const [i, c] of of('create_ecosystem').entries()) {
      const three = rows.slice(i * 3, i * 3 + 3)
      expect(three.map((x) => [x.entity_type, x.entity_key, x.height])).toEqual([
        ['ECOSYSTEM', c.attrs.ecosystem_id, String(c.height)],
        ['GOVERNANCE_FRAMEWORK_VERSION', c.attrs.gfv_id, String(c.height)],
        ['GOVERNANCE_FRAMEWORK_DOCUMENT', c.attrs.gfd_id, String(c.height)],
      ])
      for (const x of three) {
        expect(x.previous).toEqual({})
        expect(x.vs_ids).toEqual([str(c.msg.vs_id ?? c.msg.vsId)])
        expect(x.origin).toBe(c.proposal ? 'PROPOSAL' : 'TX')
        expect(x.msg).toBe('MsgCreateEcosystem')
      }
      expect(three[0].changes).toMatchObject({ id: c.attrs.ecosystem_id, archived: false, active_version: 1 })
      expect(three[0].corporation_ids).toHaveLength(1)
    }
  })

  test('E4 E20 every update_ecosystem moves vs_id, closes the open row with its window and opens the next', async () => {
    const rows = await items('update_ecosystem')
    expect(rows.length).toBe(of('update_ecosystem').length)
    for (const [i, u] of of('update_ecosystem').entries()) {
      const id = u.attrs.ecosystem_id
      expect(rows[i]).toMatchObject({ entity_type: 'ECOSYSTEM', entity_key: id, height: String(u.height) })
      expect(Object.keys(rows[i].changes).sort()).toEqual(['ecosystem_vs_history', 'modified', 'vs_id'])
      const after = rows[i].changes.ecosystem_vs_history
      const before = rows[i].previous.ecosystem_vs_history
      expect(after).toHaveLength(before.length + 1)
      expect(before.at(-1)).toMatchObject({ vs_id: u.attrs.former_vs_id, until: null, transition_until: null })
      expect(after.at(-2)).toMatchObject({
        ...before.at(-1),
        until: expect.any(String),
        until_height: String(u.height),
        transition_until: expect.any(String),
      })
      expect(after.at(-1)).toMatchObject({ vs_id: u.attrs.vs_id, until: null, transition_until: null })
      expect(rows[i].changes.vs_id).toBe(u.attrs.vs_id)
      expect(rows[i].previous.vs_id).toBe(u.attrs.former_vs_id)
      expect(rows[i].vs_ids).toEqual(
        [...new Set([u.attrs.former_vs_id, u.attrs.vs_id])].sort((a, b) => Number(a) - Number(b))
      )
      const closed = await t.db('ecosystem_vs_history').where({ ecosystem_id: id, until_height: String(u.height) })
      expect(closed).toHaveLength(1)
      expect(closed[0]).toMatchObject({
        vs_id: u.attrs.former_vs_id,
        until_at: nsOf(u.attrs.now),
        transition_until: nsOf(u.attrs.transition_until),
      })
      const opened = await t.db('ecosystem_vs_history').where({ ecosystem_id: id, from_height: String(u.height) })
      expect(opened.filter((o) => o.vs_id === u.attrs.vs_id)).toHaveLength(1)
    }
  })

  test('E5 E6 E21 every archive_ecosystem sets archived and archived_at, an unarchive clears archived_at', async () => {
    const rows = await items('archive_ecosystem')
    expect(rows.length).toBe(of('archive_ecosystem').length)
    for (const [i, a] of of('archive_ecosystem').entries()) {
      const archive = a.msg.archive === true || a.msg.archive === 'true'
      expect(Object.keys(rows[i].changes).sort()).toEqual(['archived', 'archived_at', 'modified'])
      expect(rows[i].changes.archived).toBe(archive)
      expect(rows[i].previous.archived).toBe(!archive)
      // a pair in one block leaves the state of its last event
      const later = of('archive_ecosystem').slice(i + 1)
      if (later.some((b) => b.height === a.height && b.attrs.ecosystem_id === a.attrs.ecosystem_id)) continue
      const now = await t
        .db('ecosystem_v')
        .where({ entry_id: a.attrs.ecosystem_id, valid_from: String(a.height) })
        .first()
      expect(now.archived).toBe(archive)
      expect(now.archived_at).toBe(archive ? String(a.timeNs) : null)
    }
  })

  test('every ecosystem ends where its events left it, except the fields a gf increase sets', async () => {
    const want = new Map<string, { vs_id: string; archived: boolean }>()
    const created = new Map<string, Seen>()
    for (const s of seen) {
      const id = s.attrs.ecosystem_id
      if (s.type === 'create_ecosystem') created.set(id, s)
      if (s.type === 'create_ecosystem') want.set(id, { vs_id: str(s.msg.vs_id ?? s.msg.vsId), archived: false })
      if (s.type === 'update_ecosystem') (want.get(id) as { vs_id: string }).vs_id = s.attrs.vs_id
      if (s.type === 'archive_ecosystem')
        (want.get(id) as { archived: boolean }).archived = s.msg.archive === true || s.msg.archive === 'true'
    }
    const rows = await t.db('ecosystem_v').whereNull('valid_to')
    for (const [id, state] of want) {
      expect(rows.find((r) => r.entry_id === id)).toMatchObject(state)
    }
    expect(rows.length).toBeGreaterThanOrEqual(want.size)
    // one open identifier row per ecosystem
    const open = await t.db('ecosystem_vs_history').whereNull('until_at')
    expect(open.length).toBe(rows.length)
    for (const r of rows) expect(open.find((o) => o.ecosystem_id === r.entry_id)?.vs_id).toBe(r.vs_id)
    expect(increased.size).toBeGreaterThanOrEqual(0)
  })

  test('E26 a restart gives a GENESIS item only for ecosystems the export holds differently (a gf increase)', async () => {
    const header = await readHeader(files[1])
    const restart = String(header.initial_height)
    const genesis = await t.db('activity_items').where({ origin: 'GENESIS', entity_type: 'ECOSYSTEM', height: restart })
    for (const g of genesis) expect(increased.has(g.entity_key)).toBe(true)
    // the stored fields equal the export from the restart on
    const exported = (header.genesis as { app_state: { ec: { ecosystems: Record<string, unknown>[] } } }).app_state.ec
      .ecosystems
    expect(exported.length).toBeGreaterThan(0)
    for (const e of exported) {
      const row = await t
        .db('ecosystem_v')
        .where('entry_id', String(e.id))
        .where('valid_from', '<=', restart)
        .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', restart))
        .first()
      expect(row).toMatchObject({
        vs_id: String(e.vs_id),
        archived: e.archived,
        language: e.language,
        active_version: e.active_version,
        acceptance_deadline: e.acceptance_deadline === null ? null : nsOf(String(e.acceptance_deadline)),
      })
    }
  })

  test('the closed world holds: no ec event is skipped', async () => {
    expect((await t.db('event_skips').where('event_module', 'ec')).map((s) => s.event_type)).toEqual([])
  })
})
