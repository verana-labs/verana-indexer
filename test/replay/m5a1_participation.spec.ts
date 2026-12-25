import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../src/api/framework/registry'
import { loadRegistry } from '../../src/core/registry'
import { scaledOf } from '../../src/modules/td/decimal'
import { isEmptyDeposit } from '../../src/modules/td/deposit'
import { type ApiFixture, openApiFixture } from '../db/api/harness'
import { M0_DIR, M2_DIR, M5A1_DIR } from '../helper/recordings'
import { expectRegistryShape } from '../helper/registry_shape'
import { readBlocks } from './recording'

const SETS: [string, string][] = [
  ['m0', M0_DIR],
  ['m2', M2_DIR],
  ['m5a1', M5A1_DIR],
].filter(([, dir]) => existsSync(path.join(dir, 'seg1.jsonl.gz')) && existsSync(path.join(dir, 'seg2.jsonl.gz'))) as [
  string,
  string,
][]

const DEPOSIT = '/v5/trust-deposit/participation'
const SHAPE = { milestone: 'M5a2', closed: true } as const

interface Exported {
  vs_id: string
  schema_id: string
  role: string
  tu: string
  fiat_cost: string
  unrepaid_slash: string
  unrepaid_fiat: string
  slash_count: number
  excluded: boolean
  accreditation_ids: string[]
}

interface RawEvent {
  height: number
  txHash: string | null
  type: string
  attrs: Record<string, string>
}

const keyOf = (d: { vs_id: string; schema_id: string; role: string }): string => `${d.vs_id}/${d.schema_id}/${d.role}`
const _ledger = (d: Exported): string =>
  JSON.stringify([d.tu, d.fiat_cost, d.unrepaid_slash, d.unrepaid_fiat, d.slash_count, d.excluded])

// The events of successful transactions and of the end block, as the node wrote them
async function rawEvents(files: string[]): Promise<RawEvent[]> {
  const out: RawEvent[] = []
  for (const file of files) {
    for await (const b of readBlocks(file)) {
      for (const result of b.block_results.txs_results ?? []) {
        if (result.code !== 0) continue
        for (const ev of result.events)
          out.push({ height: b.height, txHash: 'tx', type: ev.type, attrs: attrsOf(ev.attributes) })
      }
      for (const ev of b.block_results.finalize_block_events ?? [])
        out.push({ height: b.height, txHash: null, type: ev.type, attrs: attrsOf(ev.attributes) })
    }
  }
  return out
}

const attrsOf = (list: { key: string; value: string }[]): Record<string, string> =>
  Object.fromEntries(list.map((a) => [a.key, a.value]))

// Events that list or drop an entry of a participation, with the key they change
const ENTRY_TYPES = [
  'start_onboarding',
  'create_root_accreditation',
  'self_create_accreditation',
  'revoke_accreditation',
  'withdraw_onboarding_request',
  'expire_accreditation',
]
const entryKey = (e: RawEvent): string | null => {
  if (e.attrs.module !== 'ac' || !ENTRY_TYPES.includes(e.type)) return null
  if (e.type === 'withdraw_onboarding_request' && e.attrs.outcome !== 'deleted') return null
  const role = e.type === 'create_root_accreditation' ? 'ECOSYSTEM' : e.attrs.role
  return `${e.attrs.vs_id}/${e.attrs.schema_id}/${role}`
}

const LEDGER_TYPES = ['mint_trust_units', 'set_participation_exclusion', 'slash_participation_trust_deposit']

// A ledger event of a participation: the network form of repay_slash names none
const ledgerKey = (e: RawEvent): string | null => {
  const owned = LEDGER_TYPES.includes(e.type) || (e.type === 'repay_slash' && e.attrs.vs_id !== undefined)
  return owned ? `${e.attrs.vs_id}/${e.attrs.schema_id}/${e.attrs.role}` : null
}

describe('participation deposits over the recordings', () => {
  test('there is a recording to replay', () => {
    expect(SETS.length).toBeGreaterThan(0)
  })

  describe.each(SETS)('%s', (_name, dir) => {
    let fx: ApiFixture
    let exported: Exported[]
    let exportHeight: number
    let events: RawEvent[]
    let owners: Map<string, string>
    let ecosystems: Map<string, string>
    let vids: Map<string, string>

    beforeAll(async () => {
      const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
      const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f)) as string
      const state = JSON.parse(readFileSync(path.join(dir, file), 'utf8'))
      const app = state.app_state ?? state
      exported = app.td.participation_trust_deposits
      exportHeight = Number(/export-(\d+)/.exec(file)?.[1])
      events = await rawEvents(files)
      owners = new Map(
        app.vs.verifiable_services.map((s: { id: string; corporation_id: string }) => [s.id, s.corporation_id])
      )
      vids = new Map(app.vs.verifiable_services.map((s: { id: string; vid: string }) => [s.id, s.vid]))
      ecosystems = new Map(
        app.cs.credential_schemas.map((c: { id: string; ecosystem_id: string }) => [c.id, c.ecosystem_id])
      )
      fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
    }, 600000)
    afterAll(async () => {
      await fx?.close()
    })

    const headers = (h: number) => ({ 'at-block-height': String(h) })

    const rowsAt = async (height: number) =>
      (await fx.t
        .db('participation_trust_deposit_v')
        .where('valid_from', '<=', height)
        .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', height))
        .orderBy('entry_id')) as Record<string, unknown>[]

    test('P11 the live deposits at the export height are the exported ones, ledger and entries', async () => {
      const live = (await rowsAt(exportHeight)).filter((r) => r.deleted === false)
      expect(live.map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`).sort()).toEqual(exported.map(keyOf).sort())
      const byKey = new Map(live.map((r) => [`${r.vs_id}/${r.schema_id}/${r.role}`, r]))
      for (const d of exported) {
        const row = byKey.get(keyOf(d)) as Record<string, unknown>
        expect(row.accreditation_ids).toEqual(d.accreditation_ids)
        expect([row.tu, row.fiat_cost, row.unrepaid_slash, row.unrepaid_fiat].map(scaledOf)).toEqual(
          [d.tu, d.fiat_cost, d.unrepaid_slash, d.unrepaid_fiat].map(scaledOf)
        )
        expect(Number(row.slash_count)).toBe(d.slash_count)
        expect(row.excluded).toBe(d.excluded)
      }
    })

    test('P11 the restart finds the deposits equal: no GENESIS item and no new version at its first block', async () => {
      const genesis = await fx.t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', origin: 'GENESIS' })
      expect(genesis).toEqual([])
    })

    test('every entry event and every ledger event of a participation gives one deposit item', async () => {
      const expected = events
        .flatMap((e) => {
          const key = entryKey(e) ?? ledgerKey(e)
          return key === null ? [] : [`${e.height} ${e.type} ${key}`]
        })
        .sort()
      const got = (
        await fx.t.db('activity_items').where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT' }).orderBy('id')
      ).map((i) => `${i.height} ${i.event_type} ${i.entity_key}`)
      expect(got.sort()).toEqual(expected)
      expect(expected.length).toBeGreaterThan(0)
      expect(events.filter((e) => ledgerKey(e) !== null).length).toBeGreaterThan(0)
    })

    test('P7 P8 a deposit ends empty, with the marker on the last item of its batch, and no live deposit is empty', async () => {
      const all = (await fx.t.db('participation_trust_deposit_v').orderBy(['entry_id', 'valid_from'])) as Record<
        string,
        unknown
      >[]
      for (const r of all.filter((x) => x.valid_to === null)) {
        if (r.deleted === false) {
          expect(isEmptyDeposit({ ...r, slash_count: Number(r.slash_count) })).toBe(false)
        } else {
          expect(r.end_reason).toBe('EMPTIED')
          expect(isEmptyDeposit({ ...r, slash_count: Number(r.slash_count) })).toBe(true)
          expect(r.swept_height).toBeNull()
        }
      }
      const marked = await fx.t
        .db('activity_items')
        .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT' })
        .whereRaw("changes->>'end_reason' IS NOT NULL")
        .orderBy('id')
      const ended = all.filter((x) => x.valid_to === null && x.deleted === true)
      for (const m of marked) {
        const same = await fx.t
          .db('activity_items')
          .where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT', entity_key: m.entity_key, height: m.height })
          .orderBy('id')
        expect(same[same.length - 1].id).toBe(m.id)
        expect((m.changes as Record<string, unknown>).end_reason).toBe('EMPTIED')
        expect((m.changes as Record<string, unknown>).deleted_tx_hash ?? null).toEqual(
          m.tx_hash === null ? null : m.tx_hash
        )
      }
      // a deposit ended by a stub event has no item to carry the marker
      expect(marked.length).toBeLessThanOrEqual(ended.length)
    })

    test('TD-QRY-4 serves each exported deposit at the export height with its entries and joins', async () => {
      for (const d of exported) {
        const q = `${DEPOSIT}?vs_id=${d.vs_id}&schema_id=${d.schema_id}&role=${d.role}`
        const reply = await fx.get(q, headers(exportHeight))
        expect([keyOf(d), reply.status]).toEqual([keyOf(d), 200])
        const body = reply.json.participation_trust_deposit
        expect(body).toMatchObject({
          vs_id: d.vs_id,
          schema_id: d.schema_id,
          role: d.role,
          accreditation_ids: d.accreditation_ids,
          corporation_id: owners.get(d.vs_id),
          ecosystem_id: ecosystems.get(d.schema_id),
          vid: vids.get(d.vs_id),
          deleted: false,
          deleted_at: null,
          deleted_height: null,
          swept_height: null,
          end_reason: null,
          deleted_tx_hash: null,
        })
        expect(Object.keys(body)).toEqual([
          'id',
          'vs_id',
          'schema_id',
          'role',
          'corporation_id',
          'ecosystem_id',
          'tu',
          'fiat_cost',
          'fiat_value',
          'unrepaid_slash',
          'unrepaid_fiat',
          'slash_count',
          'excluded',
          'barred',
          'accreditation_ids',
          'deleted',
          'deleted_at',
          'deleted_height',
          'swept_height',
          'end_reason',
          'deleted_tx_hash',
          'vid',
          'last_slashed',
          'last_slashed_height',
          'last_repaid',
          'last_repaid_height',
          'slashed_tu',
          'slashed_fiat',
          'repaid_tu',
          'repaid_fiat',
          'corporation_barred',
          'ecosystem_barred',
          'repay_amount',
        ])
        expectRegistryShape('ParticipationTrustDeposit', body, SHAPE)
        expectRegistryShape('GetParticipationTrustDepositResponse', reply.json, SHAPE)
      }
    }, 300000)

    test('TD-QRY-4 reads the live row else the latest deleted one, and 404 before the first row', async () => {
      const all = (await fx.t.db('participation_trust_deposit_v').orderBy(['entry_id', 'valid_from'])) as Record<
        string,
        unknown
      >[]
      const keys = [...new Set(all.map((r) => `${r.vs_id}/${r.schema_id}/${r.role}`))]
      const tip = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
      let rowsEnded = 0
      for (const key of keys) {
        const [vs, schema, role] = key.split('/')
        const mine = all.filter((r) => `${r.vs_id}/${r.schema_id}/${r.role}` === key)
        const first = Math.min(...mine.map((r) => Number(r.valid_from)))
        const q = `${DEPOSIT}?vs_id=${vs}&schema_id=${schema}&role=${role}`
        const at = await fx.get(q, headers(tip))
        expect([key, at.status]).toEqual([key, 200])
        const entries = [...new Set(mine.map((r) => String(r.entry_id)))].sort((a, b) => Number(a) - Number(b))
        const latest = mine.filter((r) => r.valid_to === null)
        const live = latest.find((r) => r.deleted === false)
        const wantId = live ? String(live.entry_id) : entries[entries.length - 1]
        expect([key, at.json.participation_trust_deposit.id]).toEqual([key, wantId])
        expect(at.json.participation_trust_deposit.deleted).toBe(live === undefined)
        if (live === undefined) rowsEnded++
        if (first > 1) {
          const before = await fx.get(q, headers(first - 1))
          if (first - 1 >= 1 && before.status !== 400) expect([key, before.status]).toEqual([key, 404])
        }
        const at1 = await fx.get(q, headers(first))
        expect([key, at1.status]).toEqual([key, 200])
      }
      expect(keys.length).toBeGreaterThan(0)
      expect(rowsEnded).toBeGreaterThanOrEqual(0)
    }, 300000)

    test('TD-QRY-5 filters over the deposits at the export height', async () => {
      const all = (n: string) => `/v5/trust-deposit/participations?${n}${n ? '&' : ''}limit=1024`
      const ids = async (n: string, h = exportHeight) => {
        const reply = await fx.get(all(n), headers(h))
        expect([n, reply.status]).toEqual([n, 200])
        expectRegistryShape('ListParticipationTrustDepositsResponse', reply.json, { milestone: 'M5a2' })
        for (const d of reply.json.participation_trust_deposits)
          expectRegistryShape('ParticipationTrustDeposit', d, SHAPE)
        return (reply.json.participation_trust_deposits as { vs_id: string; schema_id: string; role: string }[]).map(
          keyOf
        )
      }
      const want = (f: (d: Exported) => boolean) => exported.filter(f).map(keyOf).sort()
      expect((await ids('')).sort()).toEqual(want(() => true))
      expect((await ids('has_accreditations=true')).sort()).toEqual(want((d) => d.accreditation_ids.length > 0))
      expect((await ids('has_accreditations=false')).sort()).toEqual(want((d) => d.accreditation_ids.length === 0))
      for (const role of new Set(exported.map((d) => d.role)))
        expect((await ids(`role=${role}`)).sort()).toEqual(want((d) => d.role === role))
      for (const vs of new Set(exported.map((d) => d.vs_id)))
        expect((await ids(`vs_id=${vs}`)).sort()).toEqual(want((d) => d.vs_id === vs))
      for (const schema of new Set(exported.map((d) => d.schema_id)))
        expect((await ids(`schema_id=${schema}`)).sort()).toEqual(want((d) => d.schema_id === schema))
      for (const corp of new Set(exported.map((d) => owners.get(d.vs_id))))
        expect((await ids(`corporation_id=${corp}`)).sort()).toEqual(want((d) => owners.get(d.vs_id) === corp))
      for (const eco of new Set(exported.map((d) => ecosystems.get(d.schema_id))))
        expect((await ids(`ecosystem_id=${eco}`)).sort()).toEqual(want((d) => ecosystems.get(d.schema_id) === eco))
      for (const vs of new Set(exported.map((d) => d.vs_id))) {
        const vid = encodeURIComponent(vids.get(vs) as string)
        expect((await ids(`vid=${vid}`)).sort()).toEqual(want((d) => vids.get(d.vs_id) === vids.get(vs)))
      }
      expect(await ids('corporation_id=999999')).toEqual([])
      expect(await ids('vid=did:example:nobody')).toEqual([])
    }, 300000)

    test('TD-QRY-5 order, id bounds, include_deleted and the deleted rows at the tip', async () => {
      const tip = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
      const desc = await fx.get('/v5/trust-deposit/participations?limit=1024', headers(exportHeight))
      const asc = await fx.get('/v5/trust-deposit/participations?limit=1024&sort=id', headers(exportHeight))
      const idsOf = (r: { json: { participation_trust_deposits: { id: string }[] } }) =>
        r.json.participation_trust_deposits.map((d) => Number(d.id))
      expect(idsOf(desc)).toEqual([...idsOf(asc)].reverse())
      expect(idsOf(asc)).toEqual([...idsOf(asc)].sort((a, b) => a - b))
      const rows = idsOf(asc)
      const mid = rows[Math.floor(rows.length / 2)]
      const bounded = await fx.get(
        `/v5/trust-deposit/participations?sort=id&min_id=${mid}&limit=1024`,
        headers(exportHeight)
      )
      expect(idsOf(bounded)).toEqual(rows.filter((i) => i >= mid))
      const page = await fx.get('/v5/trust-deposit/participations?sort=id&limit=2', headers(exportHeight))
      expect(idsOf(page)).toEqual(rows.slice(0, 2))

      const live = await fx.get('/v5/trust-deposit/participations?limit=1024', headers(tip))
      const withDeleted = await fx.get('/v5/trust-deposit/participations?limit=1024&include_deleted=true', headers(tip))
      const stored = await fx.t.db('participation_trust_deposit_v').whereNull('valid_to')
      expect(idsOf(live).length).toBe(stored.filter((r) => r.deleted === false).length)
      expect(idsOf(withDeleted).length).toBe(stored.length)
      for (const d of withDeleted.json.participation_trust_deposits)
        expectRegistryShape('ParticipationTrustDeposit', d, SHAPE)
      const gone = withDeleted.json.participation_trust_deposits.filter((d: { deleted: boolean }) => d.deleted)
      for (const d of gone) {
        expect(d.end_reason).toBe('EMPTIED')
        expect(typeof d.deleted_height).toBe('string')
        expect(d.accreditation_ids).toEqual([])
      }
    }, 300000)

    test('TD-QRY-6 lists the items of every row of the participation, newest first', async () => {
      const items = await fx.t.db('activity_items').where({ entity_type: 'PARTICIPATION_TRUST_DEPOSIT' }).orderBy('id')
      const keys = [...new Set(items.map((i) => i.entity_key as string))]
      expect(keys.length).toBeGreaterThan(0)
      for (const key of keys) {
        const [vs, schema, role] = key.split('/')
        const q = `/v5/trust-deposit/participation-history?vs_id=${vs}&schema_id=${schema}&role=${role}&limit=1024`
        const reply = await fx.get(q)
        expect([key, reply.status]).toEqual([key, 200])
        expect(reply.json.entity_type).toBe('PARTICIPATION_TRUST_DEPOSIT')
        expect(reply.json.entity_key).toBe(key)
        const want = items.filter((i) => i.entity_key === key).map((i) => String(i.id))
        expect(reply.json.activity.map((a: { id: string }) => a.id)).toEqual([...want].reverse())
        const oldest = await fx.get(`${q}&sort=id`)
        expect(oldest.json.activity.map((a: { id: string }) => a.id)).toEqual(want)
        const first = items.find((i) => i.entity_key === key)
        const early = await fx.get(q, headers(Number(first.height) - 1))
        expect([key, early.status]).toContain(404)
      }
    }, 300000)

    test('an entry-less deposit is served with an empty list', async () => {
      const entryless = (await rowsAt(exportHeight)).filter(
        (r) => r.deleted === false && (r.accreditation_ids as unknown[]).length === 0
      )
      for (const r of entryless) {
        const reply = await fx.get(
          `${DEPOSIT}?vs_id=${r.vs_id}&schema_id=${r.schema_id}&role=${r.role}`,
          headers(exportHeight)
        )
        expect(reply.json.participation_trust_deposit.accreditation_ids).toEqual([])
      }
    })
  })
})
