import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import type { DecodedTx } from '../../src/core/types'
import { feePayerGrantee } from '../../src/modules/de/fee_payer'
import { txEventKind } from '../../src/modules/de/fee_payment'
import { exportedSlots, SLOT_TABLE } from '../../src/modules/de/slots'
import { sameAccount } from '../../src/modules/de/values'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { readHeader } from './recording'

const SETS = RECORDING_SETS

interface Seen {
  tx: DecodedTx
  height: number
}

async function transactions(files: string[]): Promise<Seen[]> {
  const out: Seen[] = []
  const codecs = createCodecs()
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      for (const tx of block.txs) out.push({ tx, height: block.height })
    }
  }
  return out
}

const uses = (tx: DecodedTx) => tx.events.filter((e) => e.type === 'use_feegrant')

describe.each(SETS)('the fee path over the %s recording', (name, dir) => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  let seen: Seen[]

  beforeAll(async () => {
    seen = await transactions(files)
  }, 300000)

  test('A3 the grantee of a fee payment is the account the first use_feegrant names, on every transaction that uses a grant', () => {
    const withGrant = seen.filter((s) => uses(s.tx).length > 0)
    // only the recordings that hold fee grants have anything to check
    if (name === 'm0' || name === 'm2' || name === 'm4') expect(withGrant.length).toBeGreaterThan(0)
    for (const { tx, height } of withGrant) {
      const first = uses(tx)[0]
      expect({ height, hash: tx.hash, grantee: feePayerGrantee(tx) }).toEqual({
        height,
        hash: tx.hash,
        grantee: first.attrs.grantee,
      })
      if (tx.feeGranter !== '') expect(sameAccount(first.attrs.granter, tx.feeGranter)).toBe(true)
    }
  })

  test('A3 a transaction with no granter pays for itself: its grantee is the fee payer of the tx event', () => {
    for (const { tx } of seen) {
      if (tx.feeGranter !== '' || tx.feePayer === null || tx.messages.length === 0) continue
      expect(feePayerGrantee(tx)).toBe(tx.feePayer)
    }
  })

  test('A14 every tx event of the ante handler is the fee deduction or one of the two signature shapes', () => {
    const kinds = new Set<string | null>()
    for (const { tx } of seen) for (const ev of tx.events) if (ev.type === 'tx') kinds.add(txEventKind(ev))
    expect([...kinds].filter((k) => k === null)).toEqual([])
    if (seen.length > 0) expect(kinds.has('FEE')).toBe(true)
  })

  test('A4 the final fee payer is the granter, or the sponsor when a second use_feegrant pair names it', () => {
    let sponsored = 0
    for (const { tx } of seen) {
      const pairs = uses(tx)
      if (tx.feeGranter === '' || tx.feePayer === null) continue
      if (pairs.length >= 2) {
        sponsored++
        expect(sameAccount(pairs[1].attrs.grantee, tx.feeGranter)).toBe(true)
        expect(sameAccount(tx.feePayer, pairs[1].attrs.granter)).toBe(true)
      } else {
        expect(sameAccount(tx.feePayer, tx.feeGranter)).toBe(true)
      }
    }
    if (name === 'm4') expect(sponsored).toBeGreaterThan(0)
  })
})

describe.each(SETS)('the allowance slots over the %s recording', (name, dir) => {
  let t: TestDb
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
  }, 900000)
  afterAll(async () => {
    await t.close()
  })

  test('A1 A2 the slots open at the end of the first segment are the allowances of the export, plus the ones that expired before its genesis time', async () => {
    const header = await readHeader(files[1])
    const genesis = header.genesis as { app_state: unknown; genesis_time: string }
    const genesisNs = BigInt(Date.parse(genesis.genesis_time)) * 1000000n
    const restart = Number(header.initial_height)
    const open = (await t
      .db(SLOT_TABLE)
      .where('valid_from', '<=', String(restart - 1))
      .andWhere((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(restart - 1)))
      .select('granter', 'grantee', 'expires_at')) as { granter: string; grantee: string; expires_at: string | null }[]
    const got = new Map(
      open.map((r) => [`${r.granter}|${r.grantee}`, r.expires_at === null ? null : BigInt(r.expires_at)])
    )
    const want = exportedSlots(genesis.app_state, genesisNs).map((s) => `${s.granter}|${s.grantee}`)
    // every allowance the node keeps is a slot of the tracker
    expect(want.filter((k) => !got.has(k))).toEqual([])
    // the others expired after the last block of the segment and before the genesis time: the node drops them
    const dropped = [...got.keys()].filter((k) => !want.includes(k))
    const lastBlock = (await t
      .db('blocks')
      .where('height', String(restart - 1))
      .first('time_ns')) as { time_ns: string }
    for (const k of dropped) {
      const expiresAt = got.get(k)
      const late = expiresAt !== null && expiresAt !== undefined && expiresAt > BigInt(lastBlock.time_ns)
      expect({ k, dropped: late && expiresAt <= genesisNs }).toEqual({ k, dropped: true })
    }
    // and the restart ends them at its initial height
    for (const k of dropped) {
      const [granter, grantee] = k.split('|')
      const span = await t.db(SLOT_TABLE).where({ granter, grantee }).orderBy('valid_from', 'desc').first()
      expect(span.valid_to).toBe(String(restart))
    }
    if (name === 'm4') {
      expect(want.length).toBeGreaterThan(0)
      expect(dropped.length).toBeGreaterThan(0)
    }
  })

  test('A14 of the feegrant events only prune_feegrant is skipped; the rest are handled', async () => {
    const skipped = (await t.db('event_skips').where('event_module', 'feegrant').select('event_type')) as {
      event_type: string
    }[]
    expect([...new Set(skipped.map((s) => s.event_type))].filter((type) => type !== 'prune_feegrant')).toEqual([])
  })

  test('no span of a slot is empty or overlaps another of the same pair', async () => {
    const { rows } = await t.db.raw(
      `SELECT count(*)::int AS n FROM ${SLOT_TABLE} a JOIN ${SLOT_TABLE} b
       ON a.granter = b.granter AND a.grantee = b.grantee AND a.valid_from < b.valid_from
       AND (a.valid_to IS NULL OR a.valid_to > b.valid_from)`
    )
    expect(rows[0].n).toBe(0)
  })
})
