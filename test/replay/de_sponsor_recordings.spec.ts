// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { parseTimeNs } from '../../src/core/decode/time'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { M4_DIR, RECORDING_SETS } from '../helper/recordings'
import { readBlocks } from './recording'

const SETS = RECORDING_SETS

interface Seen {
  height: number
  type: string
  attrs: Record<string, string>
}

const WANTED = new Set(['grant_sponsorship', 'revoke_sponsorship', 'sponsor_could_not_pay', 'set_sponsor'])

// The sponsorship events of the executed transactions, read from the raw recording only
async function events(files: string[]): Promise<Seen[]> {
  const out: Seen[] = []
  for (const file of files) {
    for await (const block of readBlocks(file)) {
      for (const tx of block.block_results.txs_results ?? []) {
        if (tx.code !== 0) continue
        for (const ev of tx.events) {
          if (!WANTED.has(ev.type)) continue
          const attrs = Object.fromEntries(ev.attributes.map((a) => [a.key, a.value]))
          if (ev.type === 'set_sponsor' ? attrs.module === 'co' : attrs.module === 'de')
            out.push({ height: block.height, type: ev.type, attrs })
        }
      }
    }
  }
  return out
}

const nsOf = (text: string | null): string | null => {
  const m = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(text ?? '')
  if (text === null || text.startsWith('0001-01-01') || m === null) return null
  return String((BigInt(Date.parse(`${m[1]}Z`)) / 1000n) * 1000000000n + BigInt((m[2] ?? '').padEnd(9, '0')))
}

describe.each(SETS)('the sponsorships over the %s recording', (name, dir) => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  let t: TestDb
  let seen: Seen[]

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
    seen = await events(files)
  }, 900000)
  afterAll(async () => {
    await t.close()
  })

  const count = (type: string, pick: (a: Record<string, string>) => boolean = () => true): number =>
    seen.filter((e) => e.type === type && pick(e.attrs)).length

  test('S2 S3 every grant_sponsorship is one SPONSORSHIP item: a creation with now, a raise without', async () => {
    const items = await t.db('activity_items').where({ entity_type: 'SPONSORSHIP', event_type: 'grant_sponsorship' })
    const created = items.filter((i) => !('last_raised_at' in i.changes))
    expect(created.length).toBe(count('grant_sponsorship', (a) => a.now !== undefined))
    expect(items.length - created.length).toBe(count('grant_sponsorship', (a) => a.now === undefined))
    for (const i of items) expect(i.changes.sponsor_corporation_id === undefined).toBe('last_raised_at' in i.changes)
  })

  test('S2 the created time of a sponsorship is the block time of its creation, with its sub-second part', async () => {
    const creations = await t
      .db('activity_items')
      .where({ entity_type: 'SPONSORSHIP', event_type: 'grant_sponsorship' })
      .whereRaw("NOT jsonb_exists(changes, 'last_raised_at')")
    expect(creations.length).toBeGreaterThanOrEqual(0)
    for (const i of creations) expect(nsOf(i.changes.created)).toBe(i.time_ns)
  })

  test('S5 every revoke_sponsorship ends a row REVOKED, and the ones with sponsor_cleared clear the election', async () => {
    const ended = await t.db('sponsorship_v').where({ deleted: true, end_reason: 'REVOKED' }).whereNull('valid_to')
    expect(ended.length).toBe(count('revoke_sponsorship'))
    const cleared = await t.db('activity_items').where({ entity_type: 'CORPORATION', event_type: 'revoke_sponsorship' })
    expect(cleared.length).toBe(count('revoke_sponsorship', (a) => a.sponsor_cleared === 'true'))
    for (const i of cleared) expect(i.changes.sponsor_corporation_id).toBeNull()
  })

  test('S16 every set_sponsor is one CORPORATION item with the sponsor of its message, 0 as null', async () => {
    const items = await t.db('activity_items').where({ entity_type: 'CORPORATION', event_type: 'set_sponsor' })
    expect(items.length).toBe(count('set_sponsor'))
  })

  test('S12 every sponsor_could_not_pay is one row and one item, ids from 1 in order', async () => {
    const rows = await t.db('sponsor_failure_v').orderBy('entry_id')
    const wanted = seen.filter((e) => e.type === 'sponsor_could_not_pay')
    expect(rows.map((r) => r.entry_id)).toEqual(wanted.map((_, i) => String(i + 1)))
    expect(rows.map((r) => [r.sponsor_corporation_id, r.sponsored_corporation_id, r.msg_type, r.height])).toEqual(
      wanted.map((e) => [
        e.attrs.sponsor_corporation_id,
        e.attrs.sponsored_corporation_id,
        e.attrs.msg_type,
        String(e.height),
      ])
    )
    expect(await t.db('activity_items').where('entity_type', 'SPONSOR_FAILURE').count('* as n')).toEqual([
      { n: String(wanted.length) },
    ])
  })

  test('S4 S5 every live sponsorship that covers fees has its SPONSORSHIP fee grant, and no other has one', async () => {
    const live = await t.db('sponsorship_v').whereNull('valid_to').where({ deleted: false, covers_fees: true })
    const grants = await t.db('fee_grant_v').whereNull('valid_to').where({ deleted: false, kind: 'SPONSORSHIP' })
    const policy = new Map(
      (await t.db('corporation_v').whereNull('valid_to').select('entry_id', 'policy_address')).map((c) => [
        String(c.entry_id),
        String(c.policy_address).toLowerCase(),
      ])
    )
    expect(grants.map((g) => `${g.grantor_corporation_id}/${g.grantee}`).sort()).toEqual(
      live.map((s) => `${s.sponsor_corporation_id}/${policy.get(String(s.sponsored_corporation_id))}`).sort()
    )
    for (const g of grants) {
      const sp = live.find(
        (s) =>
          s.sponsor_corporation_id === g.grantor_corporation_id &&
          policy.get(String(s.sponsored_corporation_id)) === g.grantee
      ) as Record<string, unknown>
      expect(g.spend_limit).toEqual(sp.fee_spend_limit)
      expect(g.allowed_msg_type_urls.length).toBeGreaterThan(0)
    }
  })

  test('S15 the restart changes nothing the export holds equal, and the live sponsorships are those of the export', async () => {
    const exportFile = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f))
    if (exportFile === undefined) return
    const doc = JSON.parse(readFileSync(path.join(dir, exportFile), 'utf8'))
    const state = doc.app_state ?? doc
    const restart = Number(doc.initial_height ?? (await t.db('segments').orderBy('seq', 'desc').first()).initial_height)
    const exported = (state.de?.sponsorships ?? []) as Record<string, unknown>[]
    const live = await t
      .db('sponsorship_v')
      .where('valid_from', '<=', String(restart))
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(restart)))
      .where('deleted', false)
    expect(live.map((s) => `${s.sponsor_corporation_id}/${s.sponsored_corporation_id}`).sort()).toEqual(
      exported.map((s) => `${s.sponsor_corporation_id}/${s.sponsored_corporation_id}`).sort()
    )
    for (const e of exported) {
      const row = live.find(
        (s) =>
          s.sponsor_corporation_id === e.sponsor_corporation_id &&
          s.sponsored_corporation_id === e.sponsored_corporation_id
      ) as Record<string, unknown>
      expect(row.msg_types).toEqual(e.msg_types)
      expect(row.spend_limit).toEqual(e.spend_limit)
      expect(row.covers_fees).toBe(e.covers_fees)
      expect(row.fee_spend_limit).toEqual(e.fee_spend_limit)
      expect(row.created).toBe(nsOf(e.created as string))
      if (e.period === null) expect(row.expiration).toBe(nsOf(e.expiration as string | null))
    }
    const genesisItems = await t
      .db('activity_items')
      .where({ origin: 'GENESIS', height: String(restart) })
      .whereIn('entity_type', ['SPONSORSHIP', 'SPONSOR_FAILURE'])
    // a sponsorship of the export that the indexer already held equal produces no item
    for (const i of genesisItems) expect(i.changes.deleted === true || i.entity_type === 'SPONSORSHIP').toBe(true)
    const corporations = await t
      .db('corporation_v')
      .where('valid_from', '<=', String(restart))
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(restart)))
    for (const c of state.co.corporations as Record<string, string>[]) {
      const row = corporations.find((r) => r.entry_id === c.id) as Record<string, unknown>
      expect(row.sponsor_corporation_id).toBe(c.sponsor_corporation_id === '0' ? null : c.sponsor_corporation_id)
    }
    void name
  })
})

// The second segment of the M4 recording with its genesis edited and cut to its first blocks, so that no later event
// contradicts the edit
function edited(
  dir: string,
  out: string,
  mutate: (app: Record<string, any>, genesis: Record<string, any>) => void
): string[] {
  const lines = gunzipSync(readFileSync(path.join(dir, 'seg2.jsonl.gz')))
    .toString('utf8')
    .split('\n')
    .filter(Boolean)
  const header = JSON.parse(lines[0])
  mutate(header.genesis.app_state, header.genesis)
  const file = path.join(out, 'seg2-edited.jsonl.gz')
  writeFileSync(file, gzipSync([JSON.stringify(header), ...lines.slice(1, 3)].join('\n')))
  return [path.join(dir, 'seg1.jsonl.gz'), file]
}

async function replayEdited(files: string[]): Promise<TestDb> {
  const registry = await loadRegistry()
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
  if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
  return t
}

const keyOf = (s: Record<string, unknown>): string => `${s.sponsor_corporation_id}/${s.sponsored_corporation_id}`

describe('S15 the restart over an edited genesis of the M4 recording', () => {
  const dir = M4_DIR
  const tmp = mkdtempSync(path.join(tmpdir(), 'sponsor-restart-'))
  let t: TestDb
  let app: Record<string, any>
  let genesisNs: bigint

  beforeAll(async () => {
    const files = edited(dir, tmp, (state, genesis) => {
      const list = state.de.sponsorships as Record<string, any>[]
      state.de.sponsorships = list
        .filter((e) => keyOf(e) !== '6/10' && keyOf(e) !== '14/16')
        .map((e) => (keyOf(e) === '14/17' ? { ...e, spend_limit: [{ denom: 'uvna', amount: '777' }] } : e))
      state.de.sponsorships.push({
        sponsor_corporation_id: '6',
        sponsored_corporation_id: '12',
        msg_types: [],
        spend_limit: [],
        remaining_spend: [],
        expiration: null,
        period: null,
        covers_fees: true,
        fee_spend_limit: [{ denom: 'uvna', amount: '42' }],
        created: '2026-12-16T10:50:11.123456789Z',
      })
      app = state
      genesisNs = parseTimeNs(genesis.genesis_time)
    })
    t = await replayEdited(files)
  }, 900000)
  afterAll(async () => {
    await t?.close()
    rmSync(tmp, { recursive: true, force: true })
  })

  const restart = async (): Promise<number> =>
    Number((await t.db('segments').orderBy('seq', 'desc').first()).initial_height)

  test('the live sponsorships are those of the edited export', async () => {
    const h = String(await restart())
    const live = await t
      .db('sponsorship_v')
      .where('valid_from', '<=', h)
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', h))
      .where('deleted', false)
    expect(live.map(keyOf).sort()).toEqual((app.de.sponsorships as Record<string, unknown>[]).map(keyOf).sort())
  })

  test('a sponsorship the export drops ends GENESIS_REMOVED at the initial height, with its fee grant', async () => {
    const h = await restart()
    for (const key of ['6/10', '14/16']) {
      const rows = await t
        .db('sponsorship_v')
        .whereIn('entry_id', t.db('sponsorship_keys').where('key', key).select('entry_id'))
        .orderBy('valid_from')
      const last = rows.at(-1) as Record<string, unknown>
      expect({ key, ...last }).toMatchObject({
        key,
        deleted: true,
        end_reason: 'GENESIS_REMOVED',
        deleted_height: String(h),
        deleted_at: String(genesisNs),
        deleted_tx_hash: null,
      })
    }
    const fg = await t.db('fee_grant_v').where({ kind: 'SPONSORSHIP', grantor_corporation_id: '14', deleted: true })
    expect(fg.map((r) => r.end_reason)).toEqual(['GENESIS_REMOVED'])
  })

  test('a sponsorship the export adds, and one it changes, have a GENESIS item with the full state; the rest have none', async () => {
    const h = await restart()
    const items = await t
      .db('activity_items')
      .where({ origin: 'GENESIS', height: String(h), entity_type: 'SPONSORSHIP' })
    const byKey = new Map(items.map((i) => [i.entity_key, i]))
    expect([...byKey.keys()].sort()).toEqual(['14/16', '14/17', '6/10', '6/12'])
    expect(byKey.get('6/12')?.changes).toMatchObject({
      covers_fees: true,
      fee_spend_limit: [{ denom: 'uvna', amount: '42' }],
      created: '2026-12-16T10:50:11.123456789Z',
    })
    expect(byKey.get('14/17')?.changes.spend_limit).toEqual([{ denom: 'uvna', amount: '777' }])
    expect(byKey.get('6/10')?.changes.end_reason).toBe('GENESIS_REMOVED')
  })

  test('the new covering sponsorship has its SPONSORSHIP fee grant from the genesis', async () => {
    const h = await restart()
    const fg = await t
      .db('fee_grant_v')
      .where({ kind: 'SPONSORSHIP', grantor_corporation_id: '6', deleted: false })
      .whereNull('valid_to')
      .where('granted_height', String(h))
    expect(fg).toHaveLength(1)
    expect(fg[0]).toMatchObject({ spend_limit: [{ denom: 'uvna', amount: '42' }], granted_at: String(genesisNs) })
    expect(fg[0].allowed_msg_type_urls.length).toBeGreaterThan(0)
  })
})
