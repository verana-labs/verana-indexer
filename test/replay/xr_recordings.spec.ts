import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { parseTimeNs } from '../../src/core/decode/time'
import { loadRegistry } from '../../src/core/registry'
import { replayRecordings } from '../../src/scripts/replay'
import { openTestDb, type TestDb } from '../db/core/harness'
import { RECORDING_SETS } from '../helper/recordings'
import { type RecordedBlock, readBlocks, readHeader } from './recording'

const SETS = RECORDING_SETS

const TYPES = [
  'create_exchange_rate',
  'update_exchange_rate',
  'set_exchange_rate_state',
  'grant_exchange_rate_authorization',
  'revoke_exchange_rate_authorization',
]

interface Seen {
  height: number
  type: string
  key: string
}

interface World {
  events: Seen[]
  // expected expiry items as `height id`
  expiry: string[]
  // grants over a live key and revocations
  replaced: number
  revoked: number
  grants: number
  genesisAuths: number
  genesisRates: number
}

const secondsOf = (text: string): bigint => parseTimeNs(text) - (parseTimeNs(text) % 1000000000n)

// What the raw events say, with an expiry model of its own: the expires a rate holds at the end of a block against
// the block time, once per stored value
async function oracle(files: string[]): Promise<World> {
  const w: World = { events: [], expiry: [], replaced: 0, revoked: 0, grants: 0, genesisAuths: 0, genesisRates: 0 }
  const expires = new Map<string, bigint>()
  const marked = new Map<string, bigint>()
  const live = new Set<string>()
  for (const [n, file] of files.entries()) {
    const header = await readHeader(file)
    if (n === 0) {
      const xr = (
        header.genesis.app_state as {
          xr?: {
            exchange_rates?: { id: string; expires: string }[]
            exchange_rate_authorizations?: { xr_id: string; feeder: string }[]
          }
        }
      ).xr
      const gt = parseTimeNs(String(header.genesis.genesis_time))
      for (const r of xr?.exchange_rates ?? []) {
        expires.set(r.id, secondsOf(r.expires))
        if (secondsOf(r.expires) <= gt) marked.set(r.id, secondsOf(r.expires))
        w.genesisRates++
      }
      for (const a of xr?.exchange_rate_authorizations ?? []) {
        live.add(`${a.xr_id}/${a.feeder}`)
        w.genesisAuths++
      }
    }
    for await (const block of readBlocks(file) as AsyncIterable<RecordedBlock>) {
      const time = parseTimeNs(block.block.block.header.time)
      for (const tx of block.block_results.txs_results ?? []) {
        if (tx.code !== 0) continue
        for (const ev of tx.events) {
          if (!TYPES.includes(ev.type)) continue
          const a = Object.fromEntries(ev.attributes.map((x) => [x.key, x.value]))
          if (a.module !== 'xr') continue
          const key = a.feeder === undefined ? a.xr_id : `${a.xr_id}/${a.feeder}`
          w.events.push({ height: block.height, type: ev.type, key })
          if (ev.type === 'create_exchange_rate' || ev.type === 'update_exchange_rate')
            expires.set(a.xr_id, secondsOf(a.expires))
          if (ev.type === 'grant_exchange_rate_authorization') {
            w.grants++
            if (live.has(key)) w.replaced++
            live.add(key)
          }
          if (ev.type === 'revoke_exchange_rate_authorization') {
            w.revoked++
            live.delete(key)
          }
        }
      }
      for (const [id, e] of [...expires].sort((x, y) => Number(x[0]) - Number(y[0]))) {
        if (e <= time && marked.get(id) !== e) {
          w.expiry.push(`${block.height} ${id}`)
          marked.set(id, e)
        }
      }
    }
  }
  return w
}

describe.each(SETS)('xr over the %s recording', (_name, dir) => {
  let t: TestDb
  let w: World
  const files = [path.join(dir, 'seg1.jsonl.gz'), path.join(dir, 'seg2.jsonl.gz')]

  beforeAll(async () => {
    const registry = await loadRegistry()
    t = await openTestDb({}, [...registry.entities.values()].flat())
    const results = await replayRecordings({ db: t.db, registry, files, commitBlocks: 500 })
    if (results.some((r) => r.status !== 'done')) throw new Error(`replay stopped: ${JSON.stringify(results)}`)
    w = await oracle(files)
  }, 300000)
  afterAll(async () => {
    await t.close()
  })

  test('every xr event of a successful transaction gives exactly one item of its entity, at its block', async () => {
    const rows = await t.db('activity_items').where('event_module', 'xr').whereIn('event_type', TYPES).orderBy('id')
    const got = rows.map((r) => `${r.height} ${r.event_type} ${r.entity_key}`).sort()
    expect(got).toEqual(w.events.map((e) => `${e.height} ${e.type} ${e.key}`).sort())
    for (const r of rows) {
      expect(r.entity_type).toBe(
        r.event_type.endsWith('authorization') ? 'EXCHANGE_RATE_AUTHORIZATION' : 'EXCHANGE_RATE'
      )
      expect(r).toMatchObject({ network: true, vs_ids: [], corporation_ids: expect.any(Array) })
    }
  })

  test('X17 the expiry items are those of the independent model: block, rate, once per value, END_BLOCK', async () => {
    const rows = await t.db('activity_items').where({ origin: 'END_BLOCK', entity_type: 'EXCHANGE_RATE' }).orderBy('id')
    expect(rows.map((r) => `${r.height} ${r.entity_key}`)).toEqual(w.expiry)
    for (const r of rows) {
      expect(r).toMatchObject({
        event_type: null,
        signer: null,
        tx_hash: null,
        msg: null,
        attributes: {},
        network: true,
      })
      expect(r.changes.expired).toBe(true)
    }
  })

  test('X12 one GENESIS item per seeded rate and authorization of the first segment', async () => {
    const rate = await t.db('activity_items').where({ origin: 'GENESIS', entity_type: 'EXCHANGE_RATE', height: '1' })
    const auth = await t
      .db('activity_items')
      .where({ origin: 'GENESIS', entity_type: 'EXCHANGE_RATE_AUTHORIZATION', height: '1' })
    expect(rate).toHaveLength(w.genesisRates)
    expect(auth).toHaveLength(w.genesisAuths)
  })

  test('X22 the rows ended by a grant over a live key and by a revoke are those the events say', async () => {
    const ended = await t
      .db('exchange_rate_authorization_v')
      .whereNull('valid_to')
      .where('deleted', true)
      .select('end_reason')
    const count = (reason: string) => ended.filter((r) => r.end_reason === reason).length
    expect(count('REPLACED')).toBe(w.replaced)
    expect(count('REVOKED')).toBe(w.revoked)
    expect(count('GENESIS_REMOVED')).toBe(0)
    const rows = await t.db('exchange_rate_authorization_v').whereNull('valid_to')
    expect(rows).toHaveLength(w.genesisAuths + w.grants)
  })

  test('the last event of a rate gives its stored updated and expires, a feeder only after an update', async () => {
    const last = new Map<string, { updated: string; expires: string; feeder: boolean }>()
    for (const file of files) {
      for await (const block of readBlocks(file) as AsyncIterable<RecordedBlock>) {
        for (const tx of block.block_results.txs_results ?? []) {
          if (tx.code !== 0) continue
          for (const ev of tx.events) {
            if (ev.type !== 'create_exchange_rate' && ev.type !== 'update_exchange_rate') continue
            const a = Object.fromEntries(ev.attributes.map((x) => [x.key, x.value]))
            const before = last.get(a.xr_id)
            last.set(a.xr_id, {
              updated: a.updated,
              expires: a.expires,
              feeder: ev.type === 'update_exchange_rate' || before?.feeder === true,
            })
          }
        }
      }
    }
    for (const [id, v] of last) {
      const row = await t.db('exchange_rate_v').where({ entry_id: id }).whereNull('valid_to').first()
      expect(row.updated).toBe(secondsOf(v.updated).toString())
      expect(row.expires).toBe(secondsOf(v.expires).toString())
      expect(row.last_feeder !== null).toBe(v.feeder)
    }
  })

  test('the closed world holds: no xr event is skipped', async () => {
    expect(await t.db('event_skips').where('event_module', 'xr')).toEqual([])
  })
})
