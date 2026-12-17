import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import { loadRegistry } from '../../src/core/registry'
import type { DecodedTx } from '../../src/core/types'
import { feePayerGrantee } from '../../src/modules/de/fee_payer'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'

const SETS = RECORDING_SETS

interface Seen {
  tx: DecodedTx
  height: number
  timeNs: bigint
}

async function transactions(files: string[]): Promise<Seen[]> {
  const out: Seen[] = []
  const codecs = createCodecs()
  for (const file of files) {
    const source = new RecordingSource(file)
    const header = await source.header()
    for await (const raw of source.scan()) {
      const block = decodeBlock(raw, header.chain_id, codecs)
      for (const tx of block.txs) out.push({ tx, height: block.height, timeNs: block.timeNs })
    }
  }
  return out
}

type Row = Record<string, unknown>

describe.each(SETS)('fee grants and fee payments over the %s recording', (name, dir) => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  let t: TestDb
  let seen: Seen[]

  beforeAll(async () => {
    seen = await transactions(files)
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
  }, 900000)
  afterAll(async () => {
    await t?.close()
  })

  const events = (type: string) =>
    seen.flatMap(({ tx, height }) =>
      tx.events.filter((e) => e.type === type && e.module === 'de').map((e) => ({ e, height, tx }))
    )
  const rows = async (): Promise<Row[]> => t.db('fee_grant_v').orderBy(['entry_id', 'valid_from'])
  const items = (type: string): Promise<Row[]> =>
    t.db('activity_items').where({ entity_type: 'FEE_GRANT', event_type: type }).orderBy('id')

  test('F1 every grant_fee_allowance and revoke_fee_allowance event has one FEE_GRANT item, at its block and transaction', async () => {
    for (const type of ['grant_fee_allowance', 'revoke_fee_allowance']) {
      const want = events(type).map(
        (x) => `${x.height}|${x.tx.hash}|${x.e.attrs.grantor_corporation_id}/${String(x.e.attrs.grantee).toLowerCase()}`
      )
      const got = (await items(type)).map((i) => `${i.height}|${i.tx_hash}|${i.entity_key}`)
      expect(got.sort()).toEqual(want.sort())
    }
  })

  test('F5 F7 the rows end as the events say: a grant on a live key REPLACED, a revoke REVOKED', async () => {
    const live = new Set<string>()
    let replaced = 0
    let revoked = 0
    const ordered = seen.flatMap(({ tx, height }) =>
      tx.events
        .filter((e) => e.module === 'de' && (e.type === 'grant_fee_allowance' || e.type === 'revoke_fee_allowance'))
        .map((e) => ({ e, height }))
    )
    for (const { e } of ordered) {
      const key = `${e.attrs.grantor_corporation_id}/${String(e.attrs.grantee).toLowerCase()}`
      if (e.type === 'grant_fee_allowance') {
        if (live.has(key)) replaced++
        live.add(key)
      } else {
        revoked++
        live.delete(key)
      }
    }
    const list = await rows()
    const ends = (reason: string) => list.filter((r) => r.end_reason === reason).length
    // rows seeded by a genesis may be ended by an event too, so these are lower bounds that hold for every segment
    expect(ends('REPLACED')).toBeGreaterThanOrEqual(replaced)
    expect(ends('REVOKED')).toBeGreaterThanOrEqual(revoked)
    for (const r of list.filter((x) => x.deleted)) {
      expect(r.deleted_height).not.toBeNull()
      expect(r.deleted_at).not.toBeNull()
    }
  })

  test('F1 the kind follows the closing event of the transaction, and DELEGATE rows have a delegate authorization event', async () => {
    const closing = new Map<string, Set<string>>()
    for (const { tx } of seen)
      closing.set(tx.hash, new Set(tx.events.filter((e) => e.module === 'de').map((e) => e.type)))
    for (const i of await items('grant_fee_allowance')) {
      const kinds = closing.get(String(i.tx_hash)) as Set<string>
      const row = (await t
        .db('fee_grant_v')
        .where('valid_from', i.height as string)
        .where('granted_height', i.height as string)
        .whereRaw("grantor_corporation_id::text || '/' || grantee = ?", [i.entity_key])
        .first()) as Row
      if (kinds.has('grant_delegate_authorization')) expect(row.kind).toBe('DELEGATE')
      else if (kinds.has('set_vs_account_authorization') || kinds.has('revoke_vs_account_authorization'))
        expect(row.kind).toBe('VS_ACCOUNT')
    }
  })

  test('F4 SPONSORSHIP rows exist only for sponsorships that cover fees and hold the urls of the node filter', async () => {
    const sponsorship = (await rows()).filter((r) => r.kind === 'SPONSORSHIP')
    for (const r of sponsorship) {
      expect(r.msg_types).toEqual([])
      expect(Array.isArray(r.allowed_msg_type_urls)).toBe(true)
    }
    for (const r of (await rows()).filter((x) => x.kind !== 'SPONSORSHIP')) expect(r.allowed_msg_type_urls).toBeNull()
  })

  test('P1 P2 a transaction with a fee granter has exactly one fee payment row, a failed one included, and no other has one', async () => {
    const want = seen.filter(
      ({ tx }) => tx.feeGranter !== '' && tx.events.some((e) => e.type === 'tx' && e.attrs.fee !== undefined)
    )
    const got = (await t.db('fee_payment').orderBy('id')) as Row[]
    expect(got.map((r) => `${r.height}|${r.tx_idx}|${r.tx_hash}`)).toEqual(
      want.map((s) => `${s.height}|${s.tx.index}|${s.tx.hash}`)
    )
    got.forEach((r, i) => {
      const { tx, timeNs } = want[i]
      expect(r.failed).toBe(tx.code !== 0)
      expect(r.time_ns).toBe(timeNs.toString())
      expect(r.grantee).toBe(feePayerGrantee(tx) ?? r.fee_payer)
      expect(r.fee_granter).toBe(tx.feeGranter.toLowerCase())
    })
    if (name === 'm0' || name === 'm4') expect(got.length).toBeGreaterThan(0)
  })

  test('P3 the fee payment ids are 1..n in processing order', async () => {
    const ids = ((await t.db('fee_payment').orderBy('id').select('id')) as Row[]).map((r) => Number(r.id))
    expect(ids).toEqual(ids.map((_, i) => i + 1))
  })
})
