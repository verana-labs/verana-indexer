import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { splitBlockWithProposals } from '../../src/core/batch/split'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import type { Batch, ChainEvent } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import { syncRecording } from '../helper/api_harness'
import { M6_DIR } from '../helper/recordings'

const seg = (name: string): string => path.join(M6_DIR, name)
const NAME = 'm6u2_records'

interface Closing {
  height: number
  txHash: string
  msgIndex: number
  event: ChainEvent
  mints: number
}

const CLOSING = new Set(['credential_issuance', 'credential_presentation'])

async function closings(): Promise<Closing[]> {
  const known = new Map<string, never>()
  const out: Closing[] = []
  for (const file of [seg('seg1.jsonl.gz'), seg('seg2.jsonl.gz')]) {
    const source = new RecordingSource(file)
    const header = await source.header()
    const codecs = createCodecs()
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      const split = splitBlockWithProposals(block, { proposal: (id: string) => (known.get(id) as never) ?? null })
      for (const [id, record] of split.proposals) known.set(id, record as never)
      for (const batch of split.batches as Batch[]) {
        const event = batch.events.find((e) => e.module === 'ac' && CLOSING.has(e.type))
        if (!event || batch.txHash === null || batch.msgIndex === null) continue
        out.push({
          height: block.height,
          txHash: batch.txHash,
          msgIndex: batch.msgIndex,
          event,
          mints: batch.events.filter((e) => e.module === 'td' && e.type === 'mint_trust_units').length,
        })
      }
    }
  }
  return out
}

const num = (v: unknown): number | null => (v === null || v === undefined ? null : Number(v))
const id = (v: string | undefined): number | null => (v === undefined || v === '0' ? null : Number(v))

describe('the exchange records over the m6 recording', () => {
  let db: Knex
  let events: Closing[]
  let rows: Record<string, unknown>[]
  beforeAll(async () => {
    events = await closings()
    await syncRecording(NAME, seg('seg1.jsonl.gz'))
    await syncRecording(NAME, seg('seg2.jsonl.gz'))
    const base = getConfigForEnv('test')
    db = knexFactory({
      ...base,
      connection: { ...(base.connection as object), database: NAME },
      pool: { min: 0, max: 2 },
    })
    rows = await db('exchange_record_v').whereNull('valid_to').orderBy('entry_id')
  }, 900000)
  afterAll(async () => {
    await db?.destroy()
    const admin = knexFactory({
      ...getConfigForEnv('test'),
      connection: { ...(getConfigForEnv('test').connection as object), database: 'postgres' },
      pool: { min: 0, max: 1 },
    })
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [NAME])
    await admin.destroy()
  })

  test('one record per closing event, in chain order, ids from 1', () => {
    expect(rows.length).toBe(events.length)
    expect(rows.length).toBeGreaterThan(0)
    expect(rows.map((r) => Number(r.entry_id))).toEqual(rows.map((_, i) => i + 1))
    for (const [i, r] of rows.entries()) {
      const e = events[i]
      const a = e.event.attrs
      expect({ i, height: Number(r.height), tx: r.tx_hash, msg: r.msg_index }).toEqual({
        i,
        height: e.height,
        tx: e.txHash,
        msg: e.msgIndex,
      })
      const issuance = e.event.type === 'credential_issuance'
      expect(r.kind).toBe(issuance ? 'ISSUANCE' : 'PRESENTATION')
      expect(r.exchange_id).toBe(a.exchange_id ?? null)
      expect(Number(r.schema_id)).toBe(Number(a.schema_id))
      expect(num(r.issuer_accreditation_id)).toBe(id(a.issuer_accreditation_id))
      expect(num(r.issuer_vs_id)).toBe(id(a.issuer_vs_id))
      expect(num(r.verifier_accreditation_id)).toBe(issuance ? null : id(a.verifier_accreditation_id))
      expect(num(r.verifier_vs_id)).toBe(issuance ? null : id(a.verifier_vs_id))
      expect(r.credential_digest).toBe(issuance ? (a.credential_digest ?? null) : null)
      expect(r.presentation_digest).toBe(issuance ? null : (a.presentation_digest ?? null))
      expect(BigInt(r.time_ns as string) % 1_000_000_000n).toBe(0n)
      expect(String(r.signer)).toMatch(/^verana1/)
      const payer = issuance ? r.issuer_entry_id : r.verifier_entry_id
      expect(Number(r.payer_vs_id)).toBe(Number(payer))
      expect((r.party_vs_ids as string[]).map(Number)).toContain(Number(r.payer_vs_id))
    }
  })

  test('the mints of a batch carry the exchange id of its record, and onboarding mints carry none', async () => {
    const mints = await db('td_mint').orderBy('id')
    let linked = 0
    const done = new Set<string>()
    for (const e of events) {
      const group = `${e.height}|${e.txHash}|${e.msgIndex}`
      if (done.has(group)) continue
      done.add(group)
      const own = mints.filter(
        (m) => Number(m.height) === e.height && m.tx_hash === e.txHash && Number(m.msg_index) === e.msgIndex
      )
      const ids = new Set(
        events
          .filter((x) => x.height === e.height && x.txHash === e.txHash && x.msgIndex === e.msgIndex)
          .map((x) => x.event.attrs.exchange_id)
      )
      for (const m of own) {
        expect(ids.has(m.exchange_id as string)).toBe(true)
        linked++
      }
    }
    const grouped = new Map<string, number>()
    for (const e of events)
      grouped.set(
        `${e.height}|${e.txHash}|${e.msgIndex}`,
        (grouped.get(`${e.height}|${e.txHash}|${e.msgIndex}`) ?? 0) + e.mints
      )
    expect(linked).toBe([...grouped.values()].reduce((n, v) => n + v, 0))
    for (const m of mints) if (m.msg === 'MsgValidateOnboarding') expect(m.exchange_id).toBeNull()
  })

  test('the issued and verified counters add up the records of every scope', async () => {
    const metrics = await db('entity_metric_current').select('kind', 'id', 'metric', db.raw('value::text AS value'))
    const sum = (kind: string, metric: string): number =>
      metrics.filter((m) => m.kind === kind && m.metric === metric).reduce((n, m) => n + Number(m.value), 0)
    const issued = rows.filter((r) => r.kind === 'ISSUANCE').length
    const verified = rows.length - issued
    for (const kind of ['GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'CORPORATION', 'VERIFIABLE_SERVICE']) {
      expect({ kind, issued: sum(kind, 'issued'), verified: sum(kind, 'verified') }).toEqual({ kind, issued, verified })
    }
    const byEntry = new Map<string, number>()
    for (const r of rows) {
      const k = `${r.kind}|${r.payer_vs_id}`
      byEntry.set(k, (byEntry.get(k) ?? 0) + 1)
    }
    for (const [k, n] of byEntry) {
      const [kind, entry] = k.split('|')
      const m = metrics.find(
        (x) =>
          x.kind === 'VERIFIABLE_SERVICE' &&
          String(x.id) === entry &&
          x.metric === (kind === 'ISSUANCE' ? 'issued' : 'verified')
      )
      expect({ k, value: Number(m?.value) }).toEqual({ k, value: n })
    }
    const named = events.filter(
      (e) => id(e.event.attrs.issuer_accreditation_id) !== null && e.event.type === 'credential_issuance'
    )
    expect(sum('ACCREDITATION', 'issued')).toBe(named.length)
  })

  test('a revocable issuance anchors its digest and names the row; a repeated digest of the payer is a duplicate', async () => {
    const stored = rows.filter((r) => r.stored_digest === true)
    expect(stored.length).toBeGreaterThan(0)
    for (const r of stored) {
      const d = await db('digest_v')
        .where('entry_id', r.digest_entry_id as string)
        .whereNull('valid_to')
        .first()
      expect(d.digest).toBe(r.credential_digest)
      expect(Number(d.anchoring_record_id)).toBe(Number(r.entry_id))
      expect(d.source).toBe('CREDENTIAL_ISSUANCE')
      expect(Number(d.vs_id)).toBe(Number(r.payer_vs_id))
    }
    const seen = new Set<string>()
    for (const r of rows.filter((x) => x.kind === 'ISSUANCE')) {
      if (r.duplicate === null) continue
      const key = `${r.credential_digest}|${r.payer_vs_id}|${r.schema_id}`
      expect({ id: r.entry_id, duplicate: r.duplicate }).toEqual({ id: r.entry_id, duplicate: seen.has(key) })
      seen.add(key)
    }
  })

  test('a sponsor that could not pay names the failure row of the message; a paid exchange names none', async () => {
    const failed = new Set(
      (await db('sponsor_failure_v').whereNull('valid_to').select('tx_hash', 'msg_index')).map(
        (f) => `${f.tx_hash}|${f.msg_index}`
      )
    )
    let named = 0
    for (const r of rows) {
      const s = r.settlement as { sponsor_failure_id?: number | null; sponsor_could_not_pay?: unknown }
      const hit = failed.has(`${r.tx_hash}|${r.msg_index}`)
      if (hit) {
        expect(typeof s.sponsor_failure_id).toBe('number')
        named++
      } else {
        expect(s.sponsor_failure_id ?? null).toBeNull()
      }
    }
    expect(named).toBeGreaterThan(0)
  })

  test('every item of an exchange batch carries the exchange id', async () => {
    const items = await db('activity_items')
      .whereNotNull('tx_hash')
      .select('height', 'tx_hash', 'msg_index', 'exchange_id')
    const ids = new Map<string, Set<string>>()
    for (const e of events) {
      const key = `${e.height}|${e.txHash}|${e.msgIndex}`
      ids.set(key, (ids.get(key) ?? new Set()).add(String(e.event.attrs.exchange_id)))
    }
    let checked = 0
    for (const i of items) {
      const want = ids.get(`${i.height}|${i.tx_hash}|${i.msg_index}`)
      if (!want) continue
      checked++
      expect(want.has(String(i.exchange_id))).toBe(true)
    }
    expect(checked).toBeGreaterThan(rows.length)
  })
})
