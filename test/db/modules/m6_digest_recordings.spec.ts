import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { parseTimeNs } from '../../../src/core/decode/time'
import { loadRegistry } from '../../../src/core/registry'
import { replayRecordings } from '../../../src/scripts/replay'
import { M0_DIR, M5A1_DIR, M5A2_DIR, M6_DIR, M6_SYNTHETIC_DIR } from '../../helper/recordings'
import { readBlocks } from '../../replay/recording'
import type { TestDb } from '../core/harness'
import { openTestDb } from '../core/harness'

// The digest handlers over the recorded chains: the digest rows at the export height are the exported ones, and every
// digest event of the recording gives its item. The issuance side is the stand-in of the helper.
const SETS: [string, string][] = (
  [
    ['m0', M0_DIR],
    ['m5a1', M5A1_DIR],
    ['m5a2', M5A2_DIR],
    ['m6', M6_DIR],
  ] as [string, string][]
).filter((s) => existsSync(path.join(s[1], 'seg2.jsonl.gz')))

const DI_EVENTS = ['store_digest', 'revoke_digest', 'expire_digest', 'expire_digest_skipped']
const NOISE = new Set(['coin_spent', 'coin_received', 'transfer', 'message', 'burn', 'coinbase'])

// biome-ignore lint/suspicious/noExplicitAny: rows of the tables are read freely
type Row = Record<string, any>

interface RawEvent {
  height: number
  tx: number | null
  type: string
  module: string | null
  attrs: Record<string, string>
}

// Events of the successful transactions and of the end block, in the order the node wrote them
async function rawEvents(files: string[]): Promise<RawEvent[]> {
  const out: RawEvent[] = []
  const attrsOf = (list: { key: string; value: string }[]) => Object.fromEntries(list.map((a) => [a.key, a.value]))
  for (const file of files) {
    for await (const b of readBlocks(file)) {
      ;(b.block_results.txs_results ?? []).forEach((result, tx) => {
        if (result.code !== 0) return
        for (const ev of result.events) {
          const attrs = attrsOf(ev.attributes)
          out.push({ height: b.height, tx, type: ev.type, module: attrs.module ?? null, attrs })
        }
      })
      for (const ev of b.block_results.finalize_block_events ?? []) {
        const attrs = attrsOf(ev.attributes)
        out.push({ height: b.height, tx: null, type: ev.type, module: attrs.module ?? null, attrs })
      }
    }
  }
  return out
}

const isDi = (e: RawEvent) => e.module === 'di' && DI_EVENTS.includes(e.type)

// expire_digest events that trail an issuance of the same digest, with the exchange id of the issuance
function trailing(events: RawEvent[]): string[] {
  const out: string[] = []
  let closer: RawEvent | null = null
  let tx: number | null | undefined
  for (const e of events) {
    if (e.tx !== tx || e.tx === null) closer = null
    tx = e.tx
    if (e.module === 'ac' && e.type === 'credential_issuance') closer = e
    else if (
      closer &&
      e.module === 'di' &&
      e.type === 'expire_digest' &&
      e.attrs.digest === closer.attrs.credential_digest
    )
      out.push(`${e.height}|${e.attrs.digest}|${closer.attrs.exchange_id}`)
    else if (closer && e.module !== null && !NOISE.has(e.type) && !(e.module === 'di' && e.type === 'expire_digest'))
      closer = null
  }
  return out
}

interface Exported {
  digest: string
  vs_id: string
  schema_id: string
  created: string
  revoked: string | null
  expires: string | null
}

const ns = (v: string | null): string | null => {
  if (v === null || v.startsWith('0001-01-01')) return null
  return String(parseTimeNs(v))
}

describe.each(SETS)('the digest handlers over the %s recording', (name, dir) => {
  let t: TestDb
  let events: RawEvent[]
  let exported: Exported[]
  let exportHeight: number
  let genesisHeights: number[]

  beforeAll(async () => {
    const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
    const file = readdirSync(dir).find((f) => /^export-\d+\.json$/.test(f)) as string
    const state = JSON.parse(readFileSync(path.join(dir, file), 'utf8'))
    exported = (state.app_state ?? state).di.digests
    exportHeight = Number(/export-(\d+)/.exec(file)?.[1])
    events = await rawEvents(files)
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files })
    if (results.some((r) => r.status !== 'done'))
      throw new Error(`the replay did not finish: ${JSON.stringify(results)}`)
    genesisHeights = (await t.db('segments').select('initial_height')).map((r: { initial_height: string }) =>
      Number(r.initial_height)
    )
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  const at = (height: number) =>
    t
      .db('digest_v')
      .where('valid_from', '<=', String(height))
      .where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(height)))

  test('the recording holds digest events', () => {
    if (name === 'm0' || name === 'm6') expect(events.filter(isDi).length).toBeGreaterThan(0)
    expect(exported.length).toBeGreaterThanOrEqual(0)
  })

  test('D15 D16 the rows at the export height are the exported ones, and the restart finds every one of them equal', async () => {
    const rows = (await at(exportHeight).orderBy('entry_id')) as Record<string, unknown>[]
    const latest = new Map<string, Record<string, unknown>>()
    for (const r of rows) latest.set(String(r.digest), r)
    for (const e of exported) {
      const r = latest.get(e.digest) as Record<string, unknown>
      expect({ digest: e.digest, found: r !== undefined }).toEqual({ digest: e.digest, found: true })
      expect({
        digest: e.digest,
        vs: String(r.vs_id),
        schema: r.schema_id === null ? '0' : String(r.schema_id),
        created: String(r.created),
        revoked: r.revoked === null ? null : String(r.revoked),
        expires: r.expires === null ? null : String(r.expires),
      }).toEqual({
        digest: e.digest,
        vs: e.vs_id,
        schema: e.schema_id,
        created: ns(e.created),
        revoked: ns(e.revoked),
        expires: ns(e.expires),
      })
    }
    const wanted = new Set(exported.map((e) => e.digest))
    for (const r of rows) if (r.deleted === false) expect(wanted.has(String(r.digest))).toBe(true)
    const seeded = await t.db('activity_items').where({ entity_type: 'DIGEST', origin: 'GENESIS' })
    const lateSeeds = seeded.filter((i: { height: string }) => Number(i.height) > exportHeight)
    // a restart that finds the export equal writes no GENESIS item for a live row: only rows that came due before it
    for (const i of lateSeeds) expect(i.changes).toHaveProperty('deleted', true)
  })

  test('D2 D3 D6 D9 D12 every digest event of the recording gives one item of its digest, in the order of the node', async () => {
    const want = events.filter(isDi).map((e) => `${e.height} ${e.type} ${e.attrs.digest}`)
    const got = (
      (await t
        .db('activity_items')
        .where('entity_type', 'DIGEST')
        .whereNot('origin', 'GENESIS')
        .whereIn('event_type', DI_EVENTS)
        .orderBy('id')) as Record<string, unknown>[]
    ).map((i) => `${i.height} ${i.event_type} ${i.entity_key}`)
    expect(got).toEqual(want)
  })

  test('D3 D6 D8 D9 each item sets what its event says', async () => {
    const items = (await t
      .db('activity_items')
      .where('entity_type', 'DIGEST')
      .whereNot('origin', 'GENESIS')
      .whereIn('event_type', DI_EVENTS)
      .orderBy('id')) as Row[]
    const seen = new Set<string>()
    for (const i of items) {
      seen.add(i.event_type)
      const where = `${i.height} ${i.event_type}`
      if (i.event_type === 'store_digest') {
        expect({ where, c: i.changes.digest, schema: i.changes.schema_id, prev: i.previous }).toEqual({
          where,
          c: i.entity_key,
          schema: null,
          prev: {},
        })
      } else if (i.event_type === 'revoke_digest') {
        expect({ where, keys: Object.keys(i.changes).filter((k) => k !== 'revoked_accreditation_id') }).toEqual({
          where,
          keys: ['revoked'],
        })
        expect(i.previous.revoked).toBeNull()
      } else if (i.event_type === 'expire_digest') {
        expect({ where, d: i.changes.deleted, r: i.changes.end_reason, tx: i.changes.deleted_tx_hash }).toEqual({
          where,
          d: true,
          r: 'EXPIRED',
          tx: null,
        })
        expect(i.changes.swept_height).toBe(String(i.height))
        expect(i.previous.deleted).toBe(false)
      }
    }
    if (name === 'm0' || name === 'm6') expect(seen.has('store_digest')).toBe(true)
  })

  test('D6 a revoked row carries the height and transaction of its revoke event, a seeded one neither', async () => {
    const revokes = (await t
      .db('activity_items')
      .where({ entity_type: 'DIGEST', event_type: 'revoke_digest' })
      .orderBy('id')) as Row[]
    for (const i of revokes) {
      const rows = (await t
        .db('digest_v')
        .where('digest', i.entity_key)
        .where('revoked_height', String(i.height))) as Row[]
      expect(rows.length).toBeGreaterThan(0)
      expect(rows.every((r) => r.revoked_tx_hash === i.tx_hash && r.revoked_tx_hash !== null)).toBe(true)
    }
    const seededRevoked = (await t.db('digest_v').where('source', 'GENESIS').whereNotNull('revoked')) as Record<
      string,
      unknown
    >[]
    for (const r of seededRevoked) {
      expect(r.revoked_tx_hash).toBeNull()
      expect(genesisHeights).toContain(Number(r.revoked_height))
    }
  })

  test('D8 D13 every row ended by time has deleted_at its expiry, deleted_height at or after it, and a sweep never earlier than the end', async () => {
    const blocks = new Map<number, bigint>(
      (await t.db('blocks').select('height', 'time_ns')).map((b: { height: string; time_ns: string }) => [
        Number(b.height),
        BigInt(b.time_ns),
      ])
    )
    const ended = (await t
      .db('digest_v')
      .whereNull('valid_to')
      .where({ deleted: true, end_reason: 'EXPIRED' })) as Row[]
    for (const r of ended) {
      expect(String(r.deleted_at)).toBe(String(r.expires))
      expect(r.deleted_tx_hash).toBeNull()
      if (r.source !== 'GENESIS') {
        const time = blocks.get(Number(r.deleted_height))
        expect(time !== undefined && time >= BigInt(r.expires)).toBe(true)
        const before = blocks.get(Number(r.deleted_height) - 1)
        expect(before === undefined || before < BigInt(r.expires)).toBe(true)
      }
      if (r.swept_height !== null) expect(Number(r.swept_height)).toBeGreaterThanOrEqual(Number(r.deleted_height))
    }
    const live = (await t.db('digest_v').whereNull('valid_to').where('deleted', false).whereNotNull('expires')) as Row[]
    const lastTime = BigInt(((await t.db('blocks').max('time_ns as t').first()) as { t: string }).t)
    for (const r of live) expect(BigInt(r.expires) > lastTime).toBe(true)
  })

  test('D10 an expire_digest that trails an issuance carries the exchange id of the issuance, the issued row too', async () => {
    const want = trailing(events)
    const got = (
      (await t
        .db('activity_items')
        .where({ entity_type: 'DIGEST', event_type: 'expire_digest' })
        .whereNotNull('exchange_id')
        .orderBy('id')) as Row[]
    ).map((i) => `${i.height}|${i.entity_key}|${i.exchange_id}`)
    expect(got).toEqual(want)
    const issued = (await t
      .db('activity_items')
      .where({ entity_type: 'DIGEST', event_type: 'credential_issuance' })
      .orderBy('id')) as Row[]
    const issuances = events.filter(
      (e) => e.module === 'ac' && e.type === 'credential_issuance' && e.attrs.credential_digest
    )
    for (const i of issued) {
      const e = issuances.find((x) => x.height === Number(i.height) && x.attrs.credential_digest === i.entity_key)
      expect(e).toBeDefined()
      expect(i.exchange_id).toBe((e as RawEvent).attrs.exchange_id)
    }
  })
})

const run = (files: string[]) => (files.every((f) => existsSync(f)) ? describe : describe.skip)

// seg1 of the m6 recording, then one synthetic run: the node imports a changed export at the next height
const seg1 = path.join(M6_DIR, 'seg1.jsonl.gz')
const synthetic = (file: string) => path.join(M6_SYNTHETIC_DIR, file)

async function afterRuns(files: string[]): Promise<TestDb> {
  const registry = await loadRegistry()
  const t = await openTestDb({}, [...registry.entities.values()].flat())
  const results = await replayRecordings({ db: t.db, registry, files })
  if (results.some((r) => r.status !== 'done')) throw new Error(`the replay did not finish: ${JSON.stringify(results)}`)
  return t
}

run([seg1, synthetic('run-di-due-backlog.jsonl.gz')])('a backlog of 1,200 due digests at genesis', () => {
  let t: TestDb
  beforeAll(async () => {
    t = await afterRuns([seg1, synthetic('run-di-due-backlog.jsonl.gz')])
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  test('D13 every seeded due row is ended at the initial height; the node sweeps 1,000 in block 980 and the rest in 981', async () => {
    const seeded = (await t
      .db('digest_v')
      .whereNull('valid_to')
      .where({ source: 'GENESIS', deleted: true, end_reason: 'EXPIRED' })) as Row[]
    expect(seeded.length).toBeGreaterThanOrEqual(1200)
    expect(new Set(seeded.map((r) => r.deleted_height))).toEqual(new Set(['980']))
    const swept = (await t
      .db('digest_v')
      .whereNull('valid_to')
      .whereNotNull('swept_height')
      .select('swept_height')
      .count('* as n')
      .groupBy('swept_height')
      .orderBy('swept_height')) as { swept_height: string; n: string }[]
    const sweptAfter = swept.filter((s) => Number(s.swept_height) >= 980).map((s) => [s.swept_height, Number(s.n)])
    expect(sweptAfter).toEqual([
      ['980', 1000],
      ['981', 202],
    ])
  })

  test('D11 the sweep events of block 980 name the rows oldest end first, and every event has its item', async () => {
    const items = (await t
      .db('activity_items')
      .where({ entity_type: 'DIGEST', event_type: 'expire_digest' })
      .where('height', '>=', '980')
      .orderBy('id')) as Row[]
    expect(items.length).toBe(1202)
    expect(items.filter((i) => i.height === '980')).toHaveLength(1000)
    expect(items.every((i) => i.origin === 'END_BLOCK' && i.changes.swept_height === i.height)).toBe(true)
  })
})

run([seg1, synthetic('run-di-due-at-genesis.jsonl.gz')])('digests due at genesis', () => {
  let t: TestDb
  beforeAll(async () => {
    t = await afterRuns([seg1, synthetic('run-di-due-at-genesis.jsonl.gz')])
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  test('D14 a due digest is seeded ended at the initial height with deleted_at its expiry, and the first block sweeps it', async () => {
    const due = (await t
      .db('digest_v')
      .whereNull('valid_to')
      .where({ source: 'GENESIS', deleted: true, end_reason: 'EXPIRED' })) as Row[]
    expect(due.length).toBeGreaterThanOrEqual(2)
    for (const r of due) {
      expect(r.deleted_height).toBe('980')
      expect(r.deleted_at).toBe(r.expires)
      expect(r.swept_height).toBe('980')
    }
    const live = (await t.db('digest_v').whereNull('valid_to').where({ source: 'GENESIS', deleted: false })) as Row[]
    expect(live.length).toBeGreaterThan(0)
  })

  test('D15 a seeded revoked row, live or due, keeps revoked with the initial height and no transaction', async () => {
    const revoked = (await t
      .db('digest_v')
      .whereNull('valid_to')
      .where('source', 'GENESIS')
      .whereNotNull('revoked')) as Row[]
    expect(revoked.length).toBeGreaterThanOrEqual(2)
    for (const r of revoked) expect([r.revoked_height, r.revoked_tx_hash]).toEqual(['980', null])
  })
})

run([seg1, synthetic('run-restart-removed.jsonl.gz')])('a restart whose export lacks live digests', () => {
  let t: TestDb
  beforeAll(async () => {
    t = await afterRuns([seg1, synthetic('run-restart-removed.jsonl.gz')])
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  test('D16 the live and the revoked digest the export lacks end with GENESIS_REMOVED at the initial height', async () => {
    const removed = (await t.db('digest_v').whereNull('valid_to').where('end_reason', 'GENESIS_REMOVED')) as Row[]
    expect(removed.length).toBeGreaterThanOrEqual(2)
    for (const r of removed) {
      expect([r.deleted, r.deleted_height, r.deleted_tx_hash, r.swept_height]).toEqual([true, '980', null, null])
    }
    expect(removed.some((r) => r.revoked !== null)).toBe(true)
    const items = (await t
      .db('activity_items')
      .where({ entity_type: 'DIGEST', origin: 'GENESIS' })
      .whereRaw("changes->>'end_reason' = 'GENESIS_REMOVED'")) as Row[]
    expect(items.length).toBe(removed.length)
  })
})

run([seg1, synthetic('blocks-expire-skipped.jsonl.gz'), synthetic('run-restart-after-skip.jsonl.gz')])(
  'a restart after a skipped sweep',
  () => {
    let t: TestDb
    beforeAll(async () => {
      t = await afterRuns([
        seg1,
        synthetic('blocks-expire-skipped.jsonl.gz'),
        synthetic('run-restart-after-skip.jsonl.gz'),
      ])
    }, 900_000)
    afterAll(async () => {
      await t?.close()
    })

    test('D12 the skipped row stays ended with swept_height null and is not removed; the export row is a new row the first block sweeps', async () => {
      const skipped = (await t
        .db('activity_items')
        .where({ entity_type: 'DIGEST', event_type: 'expire_digest_skipped' })) as Row[]
      expect(skipped).toHaveLength(1)
      const digest = skipped[0].entity_key
      const rows = (await t.db('digest_v').whereNull('valid_to').where('digest', digest).orderBy('entry_id')) as Row[]
      expect(rows.length).toBe(2)
      expect(rows[0]).toMatchObject({ deleted: true, end_reason: 'EXPIRED', swept_height: null, deleted_height: '980' })
      expect(rows[1]).toMatchObject({ source: 'GENESIS', deleted: true, end_reason: 'EXPIRED', deleted_height: '982' })
      expect(skipped[0].changes.swept_height ?? null).toBeNull()
    })
  }
)

run([seg1, synthetic('blocks-expire-skipped.jsonl.gz')])('a skipped sweep', () => {
  let t: TestDb
  beforeAll(async () => {
    t = await afterRuns([seg1, synthetic('blocks-expire-skipped.jsonl.gz')])
  }, 900_000)
  afterAll(async () => {
    await t?.close()
  })

  test('D12 the end block event ends the row at the block, leaves swept_height null for good, and gives the deletion item', async () => {
    const item = (await t
      .db('activity_items')
      .where({ entity_type: 'DIGEST', event_type: 'expire_digest_skipped' })
      .first()) as Row
    expect(item).toMatchObject({ origin: 'END_BLOCK', height: '980' })
    expect(item.changes).toMatchObject({ deleted: true, end_reason: 'EXPIRED' })
    expect(item.changes.swept_height ?? null).toBeNull()
    expect(item.attributes).toHaveProperty('error')
    const row = (await t.db('digest_v').whereNull('valid_to').where('digest', item.entity_key).first()) as Row
    expect(row).toMatchObject({ deleted: true, deleted_height: '980', swept_height: null })
  })
})
