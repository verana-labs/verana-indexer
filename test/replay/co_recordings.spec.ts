import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { M2_RECORDINGS_DIR } from '../helper/recordings'
import { type RecordedBlock, readBlocks, readHeader } from './recording'
import { readRecordingSet } from './recording_set'

const fixtures = path.join(__dirname, '..', 'fixtures', 'v5')
const full = M2_RECORDINGS_DIR

interface Created {
  height: number
  id: string
  policy: string
  vsId: string
  vid: string
  gfv: string
  gfd: string
  now: string
  ngf: string
  proposal: boolean
}

interface Updated {
  height: number
  id: string
  vsId: string
  former: string
}

// What the recording says, read from the raw events only
async function oracle(files: string[]): Promise<{ created: Created[]; updated: Updated[]; replaced: Set<string> }> {
  const created: Created[] = []
  const updated: Updated[] = []
  // `<entry> <vid>` of the identifiers a rotation gave up
  const replaced = new Set<string>()
  for (const file of files) {
    for await (const block of readBlocks(file) as AsyncIterable<RecordedBlock>) {
      for (const tx of block.block_results.txs_results ?? []) {
        for (const ev of tx.events) {
          const a = Object.fromEntries(ev.attributes.map((x) => [x.key, x.value]))
          if (ev.type === 'rotate_verifiable_identifier') replaced.add(`${a.vs_id} ${a.former}`)
          if (ev.type !== 'create_corporation' && ev.type !== 'update_corporation') continue
          if (ev.type === 'create_corporation')
            created.push({
              height: block.height,
              id: a.corporation_id,
              policy: a.policy_address,
              vsId: a.vs_id,
              vid: a.vid,
              gfv: a.gfv_id,
              gfd: a.gfd_id,
              now: a.now,
              ngf: a.accepted_ngf_version,
              proposal: a.msg !== undefined,
            })
          else updated.push({ height: block.height, id: a.corporation_id, vsId: a.vs_id, former: a.former_vs_id })
        }
      }
    }
  }
  return { created, updated, replaced }
}

const nsOf = (text: string): string => String(BigInt(Date.parse(text)) * 1000000n)

async function run(
  files: string[]
): Promise<{ t: TestDb; created: Created[]; updated: Updated[]; replaced: Set<string> }> {
  const registry = await loadRegistry()
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
  return { t, ...(await oracle(files)) }
}

function checks(
  name: string,
  files: () => string[],
  open: () => Promise<{ t: TestDb; created: Created[]; updated: Updated[]; replaced: Set<string> }>
) {
  describe(name, () => {
    let t: TestDb
    let created: Created[]
    let updated: Updated[]
    let replaced: Set<string>
    beforeAll(async () => {
      ;({ t, created, updated, replaced } = await open())
    }, 300000)
    afterAll(async () => {
      await t.close()
    })

    test('the recording has creations and updates to check', () => {
      expect(created.length).toBeGreaterThan(20)
      expect(updated.length).toBeGreaterThan(1)
      expect(created.some((c) => c.proposal)).toBe(false)
    })

    test('C1 C2 C12 every create_corporation gives the corporation, its entry, version 1 and its document', async () => {
      for (const c of created) {
        const row = await t
          .db('corporation_v')
          .where({ entry_id: c.id, valid_from: String(c.height) })
          .first()
        expect({ id: c.id, ...row }).toMatchObject({
          id: c.id,
          policy_address: c.policy,
          vs_id: c.vsId,
          created: nsOf(c.now),
          active_version: 1,
          sponsor_corporation_id: null,
          accepted_ngf_version: Number(c.ngf),
          acceptance_deadline: null,
        })
        expect(
          await t.db('verifiable_service_v').where('entry_id', c.vsId).orderBy('valid_from').first()
        ).toMatchObject({
          corporation_id: c.id,
          vid: c.vid,
          created: nsOf(c.now),
        })
        expect(await t.db('governance_framework_version_v').where('entry_id', c.gfv).first()).toMatchObject({
          corporation_id: c.id,
          version: 1,
          created: nsOf(c.now),
        })
        expect(await t.db('governance_framework_document_v').where('entry_id', c.gfd).first()).toMatchObject({
          gfv_id: c.gfv,
        })
        const vidRow = await t.db('vid_history').where({ vs_id: c.vsId, vid: c.vid }).first()
        expect(vidRow).toMatchObject({
          acquired_height: String(c.height),
        })
        // the identifier is replaced only when a rotation of the entry gave it up
        expect({ vs: c.vsId, open: vidRow.replaced_at === null }).toEqual({
          vs: c.vsId,
          open: !replaced.has(`${c.vsId} ${c.vid}`),
        })
        expect(await t.db('policy_map').where('policy_address', c.policy).first()).toMatchObject({
          corporation_id: c.id,
          anchored_height: String(c.height),
        })
      }
    })

    test('every create_corporation writes its own entry, identifier row and policy entry exactly once', async () => {
      const rows = async (table: string, where: Record<string, string>) =>
        Number((await t.db(table).where(where).count('* as n').first())?.n)
      for (const c of created) {
        const at = String(c.height)
        expect(await rows('verifiable_service_v', { entry_id: c.vsId, valid_from: at })).toBe(1)
        expect(await rows('vid_history', { vs_id: c.vsId, vid: c.vid, acquired_height: at })).toBe(1)
        expect(await rows('policy_map', { policy_address: c.policy })).toBe(1)
      }
    })

    test('every create_corporation event gives the four items of its batch, in order', async () => {
      const items = await t
        .db('activity_items')
        .where({ event_module: 'co', event_type: 'create_corporation' })
        .orderBy('id')
      expect(items.length).toBe(created.length * 4)
      for (const [i, c] of created.entries()) {
        const four = items.slice(i * 4, i * 4 + 4)
        expect(four.map((x) => [x.entity_type, x.entity_key, x.height])).toEqual([
          ['CORPORATION', c.id, String(c.height)],
          ['VERIFIABLE_SERVICE', c.vsId, String(c.height)],
          ['GOVERNANCE_FRAMEWORK_VERSION', c.gfv, String(c.height)],
          ['GOVERNANCE_FRAMEWORK_DOCUMENT', c.gfd, String(c.height)],
        ])
        expect(four[0]).toMatchObject({ origin: 'TX', msg: 'MsgCreateCorporation', previous: {} })
        expect(four[0].corporation_ids).toEqual([c.id])
        expect(four[1].vs_ids).toEqual([c.vsId])
      }
    })

    test('every update_corporation event gives one CORPORATION item with the new and the former entry', async () => {
      const items = await t
        .db('activity_items')
        .where({ event_module: 'co', event_type: 'update_corporation' })
        .orderBy('id')
      expect(items.length).toBe(updated.length)
      for (const [i, u] of updated.entries()) {
        expect(items[i]).toMatchObject({ entity_type: 'CORPORATION', entity_key: u.id, height: String(u.height) })
        expect(items[i].changes.vs_id).toBe(u.vsId)
        expect(items[i].previous.vs_id).toBe(u.former)
        expect(items[i].vs_ids).toEqual([...new Set([u.former, u.vsId])].sort((a, b) => Number(a) - Number(b)))
        const now = await t
          .db('corporation_v')
          .where({ entry_id: u.id, valid_from: String(u.height) })
          .first()
        expect(now.vs_id).toBe(u.vsId)
      }
    })

    test('the closed world holds: only set_sponsor (M4) is skipped', async () => {
      const skipped = (await t.db('event_skips').where('event_module', 'co')).map((s) => s.event_type)
      expect(skipped.filter((type) => type !== 'set_sponsor')).toEqual([])
    })

    test('C13 the genesis corporations are seeded with one GENESIS item each, and the map knows their groups', async () => {
      const genesis = await t
        .db('activity_items')
        .where({ origin: 'GENESIS', entity_type: 'CORPORATION' })
        .orderBy('id')
      expect(genesis.length).toBeGreaterThanOrEqual(3)
      expect(genesis.slice(0, 3).map((g) => g.entity_key)).toEqual(['1', '2', '3'])
      for (const g of genesis.slice(0, 3)) {
        expect(g.previous).toEqual({})
        expect((await t.db('policy_map').where('corporation_id', g.entity_key).first()).group_id).not.toBeNull()
      }
    })
  })
}

checks(
  'co over the fixtures (blocks 1-340, 919-961)',
  () => [],
  async () => {
    const files = ['seg1-cut.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(fixtures, f))
    return run(files)
  }
)

checks(
  'co over the full recordings',
  () => [full],
  async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(full, f))
    return run(files)
  }
)

describe('co restart from the export of the first segment', () => {
  let t: TestDb
  let exported: {
    app_state: { co: { corporations: Record<string, unknown>[] }; gf: { versions: Record<string, unknown>[] } }
  }
  let created: Created[]
  let updated: Updated[]
  // the height the export was taken at, the last block of the first segment
  let cutAt = 0
  beforeAll(async () => {
    const set = await readRecordingSet(full)
    cutAt = Number(set.exportMeta.requested_height)
    ;({ t } = await run([set.seg1.file, set.seg2.file]))
    ;({ created, updated } = await oracle([set.seg1.file]))
    exported = (await readHeader(set.seg2.file)).genesis as never
  }, 300000)
  afterAll(async () => {
    await t.close()
  })

  test('the export carries the corporations the replay indexed, with the same stored fields', async () => {
    expect(exported.app_state.co.corporations).toHaveLength(created.length + 3)
    for (const c of exported.app_state.co.corporations) {
      const row = await t
        .db('corporation_v')
        .where('entry_id', String(c.id))
        .where('valid_from', '<=', String(cutAt))
        .orderBy('valid_from', 'desc')
        .first()
      expect({ id: c.id, policy: row.policy_address, language: row.language, created: row.created }).toEqual({
        id: c.id,
        policy: c.policy_address,
        language: c.language,
        created: nsOf(String(c.created)),
      })
    }
  })

  test('C13 a GENESIS item at the restart height exactly for the corporations whose fields of later modules differ', async () => {
    const stored = new Map<string, Record<string, unknown>>()
    for (const row of await t
      .db('corporation_v')
      .where('valid_from', '<=', String(cutAt))
      .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(cutAt))))
      stored.set(String(row.entry_id), row)
    const expected = exported.app_state.co.corporations
      .filter((c) => {
        const row = stored.get(String(c.id))
        const sponsor = c.sponsor_corporation_id === '0' ? null : String(c.sponsor_corporation_id)
        const deadline = c.acceptance_deadline === null ? null : nsOf(String(c.acceptance_deadline))
        return (
          row === undefined ||
          row.active_version !== c.active_version ||
          row.sponsor_corporation_id !== sponsor ||
          row.accepted_ngf_version !== c.accepted_ngf_version ||
          row.acceptance_deadline !== deadline ||
          row.vs_id !== String(c.vs_id)
        )
      })
      .map((c) => String(c.id))
    const genesis = await t
      .db('activity_items')
      .where({ origin: 'GENESIS', entity_type: 'CORPORATION', height: String(cutAt + 1) })
    expect(genesis.map((g) => g.entity_key).sort()).toEqual(expected.sort())
    expect(expected.length).toBeGreaterThan(0)
    // the replayed state of these fields comes from the exported genesis from the restart height on
    for (const id of expected) {
      const c = exported.app_state.co.corporations.find((x) => String(x.id) === id)
      const row = await t.db('corporation_v').where('entry_id', id).whereNull('valid_to').first()
      expect(row.active_version).toBe(c?.active_version)
    }
    expect(updated.length).toBeGreaterThan(0)
  })

  test('the versions and documents of corporations are compared by key, those the replay did not see are created', async () => {
    const own = exported.app_state.gf.versions.filter((v) => v.corporation_id !== '0')
    const rows = await t
      .db('governance_framework_version_v')
      .where('valid_from', '<=', String(cutAt + 1))
      .whereNull('valid_to')
      .whereNotNull('corporation_id')
      .orderBy('entry_id')
    expect(rows.map((r) => r.entry_id)).toEqual(own.map((v) => String(v.id)).sort((a, b) => Number(a) - Number(b)))
  })
})
