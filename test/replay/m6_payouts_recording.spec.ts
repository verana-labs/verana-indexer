import { existsSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { parseTimeNs } from '../../src/core/decode/time'
import { getConfigForEnv } from '../../src/knexfile'
import { EPOCH_EXTENSION } from '../../src/modules/ds/epoch_extension'
import { epochsWithStatus } from '../../src/modules/ds/payout_read'
import { canonicalAccount, valoperOf } from '../../src/modules/poa/keys'
import { syncRecording } from '../helper/api_harness'
import { M6_DIR, M6_SYNTHETIC_DIR, RECORDING_SETS } from '../helper/recordings'
import { type RecordedBlock, readBlocks } from './recording'

const attrsOf = (e: { attributes: { key: string; value: string }[] }): Record<string, string> =>
  Object.fromEntries(e.attributes.map((a) => [a.key, a.value]))

interface Ev {
  height: number
  timeNs: bigint
  type: string
  module: string
  a: Record<string, string>
}

async function eventsOf(files: string[]): Promise<Ev[]> {
  const out: Ev[] = []
  for (const file of files)
    for await (const b of readBlocks(file) as AsyncGenerator<RecordedBlock>) {
      const timeNs = parseTimeNs(b.block.block.header.time)
      for (const e of b.block_results.finalize_block_events ?? []) {
        const a = attrsOf(e)
        if (e.type === 'close_epoch' || e.type === 'pay_validator')
          out.push({ height: b.height, timeNs, type: e.type, module: a.module, a })
      }
    }
  return out
}

const dbs: Knex[] = []
const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  const db = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
  dbs.push(db)
  return db
}
afterAll(async () => {
  await Promise.all(dbs.map((d) => d.destroy()))
})

const baseName = (getConfigForEnv('test').connection as { database: string }).database

interface Chain {
  tag: string
  files: string[]
}

const chains: Chain[] = []
for (const [name, dir] of RECORDING_SETS) {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  if (files.every(existsSync)) chains.push({ tag: name, files })
}

// The m6 recording continued with the payout errors
{
  const seg1 = path.join(M6_DIR, 'seg1.jsonl.gz')
  const errors = path.join(M6_SYNTHETIC_DIR, 'blocks-payout-errors.jsonl.gz')
  if (existsSync(seg1) && existsSync(errors)) chains.push({ tag: 'm6_errors', files: [seg1, errors] })
}

const optional = (v: string | undefined): string | null => (v === undefined || v === '' ? null : v)
const coin = (v: string | undefined) => (v === undefined ? null : { denom: 'uvna', amount: v })

describe('there is a recording to replay', () => {
  test('at least the committed sets', () => {
    expect(chains.length).toBeGreaterThan(0)
  })
})

describe.each(chains)('the payouts of $tag', ({ tag, files }) => {
  let db: Knex
  let events: Ev[]
  const dsCloses = () => events.filter((e) => e.module === 'ds' && e.type === 'close_epoch')
  const pays = () => events.filter((e) => e.module === 'ds' && e.type === 'pay_validator')
  const tdCloses = () => events.filter((e) => e.module === 'td' && e.type === 'close_epoch')

  beforeAll(async () => {
    events = await eventsOf(files)
    const name = `${baseName}_m6_pay_${tag}`
    for (const f of files) await syncRecording(name, f)
    db = databaseOf(name)
  }, 900000)

  test('every ds close_epoch is one row of its epoch with the values of its event', async () => {
    const rows = (await db('epoch_payout_v').orderBy('entry_id')) as Record<string, unknown>[]
    expect(rows).toHaveLength(dsCloses().length)
    for (const [i, c] of dsCloses().entries()) {
      const r = rows[i]
      expect([r.entry_id, r.epoch, r.valid_from]).toEqual([c.a.epoch, c.a.epoch, String(c.height)])
      expect(r.skipped).toBe(c.a.skipped === 'true')
      expect(r.epoch_blocks).toBe(optional(c.a.epoch_blocks))
      for (const k of ['council_payout', 'foundation_payout', 'burned'])
        expect(r[k] === null ? null : String(r[k])).toBe(optional(c.a[k]))
      for (const k of ['council_payout_error', 'foundation_payout_error', 'burn_error'])
        expect(r[k]).toBe(optional(c.a[k]))
    }
  })

  test('every pay_validator is one row, ids in emission order, the account in lower case', async () => {
    const rows = (await db('validator_payout').orderBy('id')) as Record<string, unknown>[]
    expect(rows).toHaveLength(pays().length)
    for (const [i, p] of pays().entries()) {
      const r = rows[i]
      expect(r.id).toBe(String(i + 1))
      expect([r.epoch, r.height, r.time_ns]).toEqual([p.a.epoch, String(p.height), p.timeNs.toString()])
      expect(r.validator).toBe(canonicalAccount(p.a.validator))
      expect(valoperOf(r.validator as string)).toMatch(/^veranavaloper1/)
      expect([r.signed_blocks, r.member_blocks]).toEqual([p.a.signed_blocks, p.a.member_blocks])
      expect(r.seat_delay_blocks).toBe(p.a.seat_delay_blocks ?? '0')
      expect(String(r.validator_payout)).toBe(p.a.validator_payout)
      expect(r.payout_error).toBe(optional(p.a.payout_error))
    }
  })

  test('a ds close is one EPOCH item that changes the fields the event sets and never the status', async () => {
    const items = (await db('activity_items')
      .where({ entity_type: 'EPOCH', event_module: 'ds', event_type: 'close_epoch' })
      .orderBy('id')) as Record<string, unknown>[]
    expect(items).toHaveLength(dsCloses().length)
    for (const [i, c] of dsCloses().entries()) {
      const item = items[i]
      expect([item.entity_key, item.height, item.origin]).toEqual([c.a.epoch, String(c.height), 'END_BLOCK'])
      expect([item.msg, item.signer, item.corporation_id, item.tx_hash]).toEqual([null, null, null, null])
      expect([item.network, item.previous]).toEqual([true, {}])
      const want: Record<string, unknown> = { epoch: c.a.epoch }
      if (c.a.epoch_blocks !== undefined) want.epoch_blocks = c.a.epoch_blocks
      for (const k of ['council_payout', 'foundation_payout', 'burned'])
        if (c.a[k] !== undefined) want[k] = coin(c.a[k])
      for (const k of ['council_payout_error', 'foundation_payout_error', 'burn_error'])
        if (c.a[k] !== undefined) want[k] = c.a[k]
      expect(item.changes).toEqual(want)
    }
  })

  test('a pay_validator is an EPOCH item then a VALIDATOR item, both with no change', async () => {
    const items = (await db('activity_items')
      .where({ event_module: 'ds', event_type: 'pay_validator' })
      .orderBy('id')) as Record<string, unknown>[]
    expect(items).toHaveLength(pays().length * 2)
    for (const [i, p] of pays().entries()) {
      const [epoch, validator] = [items[2 * i], items[2 * i + 1]]
      expect([epoch.entity_type, epoch.entity_key]).toEqual(['EPOCH', p.a.epoch])
      expect([validator.entity_type, validator.entity_key]).toEqual(['VALIDATOR', canonicalAccount(p.a.validator)])
      for (const it of [epoch, validator]) {
        expect([it.changes, it.previous, it.origin, it.height]).toEqual([{}, {}, 'END_BLOCK', String(p.height)])
        expect(it.msg).toBeNull()
      }
    }
  })

  test('the ds items of an epoch come before its td item', async () => {
    const items = (await db('activity_items').where('entity_type', 'EPOCH').orderBy('id')) as Record<string, unknown>[]
    for (const td of items.filter((i) => i.event_module === 'td')) {
      const ds = items.filter((i) => i.event_module === 'ds' && i.entity_key === td.entity_key)
      for (const d of ds) expect(Number(d.id)).toBeLessThan(Number(td.id))
    }
  })

  test('the status of each epoch: PAID or SKIPPED by its ds close, FAILED without one', async () => {
    const closes = tdCloses()
    const epochs = closes.map((c) => Number(c.a.epoch))
    const last = closes.at(-1)?.height ?? 0
    const joined = await EPOCH_EXTENSION.join(db, epochs, last)
    for (const td of closes) {
      const ds = dsCloses().find((d) => d.a.epoch === td.a.epoch)
      const want = ds ? (ds.a.skipped === 'true' ? 'SKIPPED' : 'PAID') : 'FAILED'
      expect(joined.get(Number(td.a.epoch))).toEqual({ payout_status: want })
      if (ds === undefined) expect(optional(td.a.payout_error)).not.toBeNull()
    }
    for (const status of ['PAID', 'SKIPPED', 'FAILED']) {
      const got = (await epochsWithStatus(db, status, last)) as { entry_id: string }[]
      const want = closes
        .filter((td) => {
          const ds = dsCloses().find((d) => d.a.epoch === td.a.epoch)
          return (ds ? (ds.a.skipped === 'true' ? 'SKIPPED' : 'PAID') : 'FAILED') === status
        })
        .map((td) => td.a.epoch)
      expect(got.map((r) => r.entry_id).sort()).toEqual(want.sort())
    }
  })

  test('no epoch has a status before its block', async () => {
    const first = tdCloses()[0]
    if (!first) return
    const rows = (await epochsWithStatus(db, 'PAID', first.height - 1)) as unknown[]
    expect(rows).toHaveLength(0)
  })
})
