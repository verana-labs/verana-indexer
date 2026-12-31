import { existsSync } from 'node:fs'
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { parseTimeNs } from '../../src/core/decode/time'
import { encodeTimeNs } from '../../src/core/encode'
import { getConfigForEnv } from '../../src/knexfile'
import { scaledOf } from '../../src/modules/td/decimal'
import { gasPriceNative } from '../../src/modules/td/rounding'
import { syncRecording } from '../helper/api_harness'
import { M5A2_DIR, M5A2_SYNTHETIC_DIR, RECORDING_SETS } from '../helper/recordings'
import { type ChainEvent, type RecordedBlock, type RecordingHeader, readBlocks } from './recording'

const attrs = (e: ChainEvent): Record<string, string> => Object.fromEntries(e.attributes.map((a) => [a.key, a.value]))

interface Close {
  height: number
  timeNs: bigint
  a: Record<string, string>
}

interface Segment {
  header: RecordingHeader | null
  closes: Close[]
  blocks: number
}

async function read(file: string): Promise<Segment> {
  const seg: Segment = { header: null, closes: [], blocks: 0 }
  for await (const b of readBlocks(file, (h) => {
    seg.header = h
  }) as AsyncGenerator<RecordedBlock>) {
    seg.blocks++
    for (const e of b.block_results.finalize_block_events ?? []) {
      const a = attrs(e)
      if (e.type === 'close_epoch' && a.module === 'td')
        seg.closes.push({ height: b.height, timeNs: parseTimeNs(b.block.block.header.time), a })
    }
  }
  return seg
}

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5a2_ep_${tag}`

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

interface GenesisTd {
  params: Record<string, string>
  tu_peg_value: string
  network_gas_price_native: string | null
  last_closed_epoch: string | null
  epoch_origin: string | null
}

interface GenesisApp {
  td: GenesisTd
  xr: { exchange_rates: Record<string, string | number>[] }
}

// A header that carries a genesis; the continuation files of the kit do not
const genesisOf = (seg: Segment): { time: string; app: GenesisApp } | null => {
  const g = seg.header?.genesis as { genesis_time?: string; app_state?: GenesisApp } | undefined
  return g?.app_state ? { time: g.genesis_time as string, app: g.app_state } : null
}

const seconds = (text: string): string => (parseTimeNs(text) / BigInt(1_000_000_000)).toString()

const optional = (v: string | undefined): string | null => (v === undefined || v === '' ? null : v)
const sameDec = (a: unknown, b: unknown): boolean => scaledOf(a) === scaledOf(b)

// ceil(price / 2) at 18 digits, as the node's QuoRoundUp(2)
const halfUp = (price: string): bigint => (scaledOf(price) + BigInt(1)) / BigInt(2)

// The price after one close: the target kept within half and twice the ending price; an error repeats the ending price
function clampedPrice(before: string, a: Record<string, string>): bigint {
  if (optional(a.network_gas_price_error) !== null) return scaledOf(before)
  const target = scaledOf(a.network_gas_price_native_target)
  const floor = halfUp(before)
  const lifted = target > floor ? target : floor
  const ceiling = scaledOf(before) * BigInt(2)
  return lifted < ceiling ? lifted : ceiling
}

interface Chain {
  tag: string
  // the files in order; the first carries a genesis
  files: string[]
}

const chains: Chain[] = []
for (const [name, dir] of RECORDING_SETS) {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(dir, f))
  if (files.every(existsSync)) chains.push({ tag: name, files })
}
const seg = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M5A2_DIR, f))
for (const extra of ['blocks-close-errors', 'blocks-mint-zero'])
  if (existsSync(path.join(M5A2_SYNTHETIC_DIR, `${extra}.jsonl.gz`)))
    chains.push({
      tag: `m5a2_${extra.replace('blocks-', '').replace('-', '_')}`,
      files: [seg[0], path.join(M5A2_SYNTHETIC_DIR, `${extra}.jsonl.gz`)],
    })
for (const name of [
  'run-genesis-bars',
  'run-genesis-first-inexact-gasprice',
  'run-genesis-restart-bars-removed',
  'run-genesis-restart-peg-gas',
  'run-genesis-xr-expiring',
])
  if (existsSync(path.join(M5A2_SYNTHETIC_DIR, `${name}.jsonl.gz`)))
    chains.push({
      tag: name.replace('run-genesis-', 'g_').replace(/-/g, '_'),
      files: [path.join(M5A2_SYNTHETIC_DIR, `${name}.jsonl.gz`)],
    })

describe('there is a recording to replay', () => {
  test('at least the committed sets', () => {
    expect(chains.length).toBeGreaterThan(0)
  })
})

describe.each(chains)('the epochs of $tag', ({ tag, files }) => {
  let db: Knex
  let segs: Segment[]
  let closes: Close[]

  beforeAll(async () => {
    segs = []
    for (const f of files) segs.push(await read(f))
    closes = segs.flatMap((s) => s.closes)
    const name = nameOf(tag)
    for (const f of files) await syncRecording(name, f)
    db = databaseOf(name)
  }, 900000)

  test('P1 P5 every td close_epoch is one Epoch row with the values of its event, in order', async () => {
    const rows = (await db('epoch_v').orderBy('entry_id')) as Record<string, unknown>[]
    expect(rows).toHaveLength(closes.length)
    closes.forEach((c, i) => {
      const r = rows[i]
      expect(r.epoch).toBe(c.a.epoch)
      expect(r.entry_id).toBe(c.a.epoch)
      expect(r.valid_from).toBe(String(c.height))
      expect(r.valid_to).toBeNull()
      expect(r.closed_height).toBe(String(c.height))
      expect(r.closed_at).toBe(c.timeNs.toString())
      expect(sameDec(r.tu_peg_value, c.a.tu_peg_value)).toBe(true)
      expect(sameDec(r.tu_decay_rate, c.a.tu_decay_rate)).toBe(true)
      expect(sameDec(r.network_gas_price_native, c.a.network_gas_price_native)).toBe(true)
      for (const key of ['applied_tu_decay_rate', 'network_gas_price_native_target'] as const) {
        const want = optional(c.a[key])
        if (want === null) expect(r[key]).toBeNull()
        else expect(sameDec(r[key], want)).toBe(true)
      }
      expect(r.network_gas_price_error).toBe(optional(c.a.network_gas_price_error))
      expect(r.payout_error).toBe(optional(c.a.payout_error))
    })
  })

  test('P1 each close is one END_BLOCK item of the network with no message, signer or corporation, and an empty previous', async () => {
    const list = (await db('activity_items')
      .where({ entity_type: 'EPOCH', event_module: 'td' })
      .orderBy('id')) as Record<string, unknown>[]
    expect(list).toHaveLength(closes.length)
    closes.forEach((c, i) => {
      const item = list[i]
      expect(item.entity_key).toBe(c.a.epoch)
      expect(item.height).toBe(String(c.height))
      expect(item.time_ns).toBe(c.timeNs.toString())
      expect(item.origin).toBe('END_BLOCK')
      expect(item.msg).toBeNull()
      expect(item.signer).toBeNull()
      expect(item.corporation_id).toBeNull()
      expect(item.tx_hash).toBeNull()
      expect(item.network).toBe(true)
      expect(item.previous).toEqual({})
      expect(item.event_module).toBe('td')
      expect(item.event_type).toBe('close_epoch')
      const changes = item.changes as Record<string, unknown>
      expect(Object.keys(changes).sort()).toEqual(
        [
          'epoch',
          'closed_height',
          'closed_at',
          'tu_peg_value',
          'tu_decay_rate',
          'applied_tu_decay_rate',
          'network_gas_price_native',
          'network_gas_price_native_target',
          'network_gas_price_error',
          'payout_error',
        ].sort()
      )
      expect(changes.epoch).toBe(c.a.epoch)
      expect(changes.closed_height).toBe(String(c.height))
      expect(changes.closed_at).toBe(encodeTimeNs(c.timeNs, 'sub'))
      expect(changes.tu_peg_value).toBe(c.a.tu_peg_value)
      expect(changes.tu_decay_rate).toBe(c.a.tu_decay_rate)
      expect(changes.network_gas_price_native).toBe(c.a.network_gas_price_native)
      expect(changes.applied_tu_decay_rate).toBe(optional(c.a.applied_tu_decay_rate))
      expect(changes.network_gas_price_native_target).toBe(optional(c.a.network_gas_price_native_target))
      expect(changes.network_gas_price_error).toBe(optional(c.a.network_gas_price_error))
      expect(changes.payout_error).toBe(optional(c.a.payout_error))
    })
  })

  test('P14 the state row of a close block holds the last close of the block, one row a block', async () => {
    const rows = (await db('td_epoch_state').where('kind', 'CLOSE').orderBy('height')) as Record<string, unknown>[]
    const byHeight = new Map<number, Close>()
    for (const c of closes) byHeight.set(c.height, c)
    expect(rows.map((r) => r.height)).toEqual([...byHeight.keys()].map(String))
    for (const r of rows) {
      const last = byHeight.get(Number(r.height)) as Close
      expect(r.last_closed_epoch).toBe(last.a.epoch)
      expect(r.peg_epoch).toBe(last.a.epoch)
      expect(sameDec(r.peg, last.a.tu_peg_value)).toBe(true)
      expect(sameDec(r.gas, last.a.network_gas_price_native)).toBe(true)
      expect(r.time_ns).toBe(last.timeNs.toString())
      expect(r.peg_height).toBe(r.height)
    }
  })

  test('P2 the closes name the epochs in sequence, from the one after the last closed in the genesis', async () => {
    let next: number | null = null
    for (const seg of segs) {
      const g = genesisOf(seg)
      if (g) {
        const last = g.app.td.last_closed_epoch
        if (next === null || last !== null) next = last === null ? 0 : Number(last) + 1
      }
      for (const c of seg.closes) {
        expect(Number(c.a.epoch)).toBe(next)
        next = (next as number) + 1
      }
    }
  })

  test('P8 P9 P14 the price of every close follows from the price before it, from the genesis value', async () => {
    const states = (await db('td_epoch_state').orderBy('height')) as Record<string, unknown>[]
    let gas: string | null = null
    for (const seg of segs) {
      const g = genesisOf(seg)
      if (g) {
        const carried = g.app.td.network_gas_price_native
        const first = states[0].kind === 'GENESIS' ? String(states[0].gas) : null
        gas = carried ?? (gas === null ? first : gas)
      }
      for (const c of seg.closes) {
        if (gas !== null) expect(scaledOf(c.a.network_gas_price_native)).toBe(clampedPrice(gas, c.a))
        gas = c.a.network_gas_price_native
      }
    }
  })

  test('P9 P10 the first genesis is set from the params and the first rate, an exported one from its values', async () => {
    const g = genesisOf(segs[0])
    if (g === null) return
    const [row] = (await db('td_epoch_state').orderBy('height').limit(1)) as Record<string, unknown>[]
    const { td, xr } = g.app
    expect(row.height).toBe(String(segs[0].header?.initial_height))
    expect(row.epoch_origin).toBe(td.epoch_origin === null ? seconds(g.time) : seconds(td.epoch_origin))
    // a first block that closes epochs holds the state after them, the genesis one is only seen through the clamp
    if (row.kind === 'CLOSE') return
    expect(row.time_ns).toBe(parseTimeNs(g.time).toString())
    if (td.network_gas_price_native === null) {
      const e = xr.exchange_rates.find((r) => r.base_asset === 'USD' && r.quote_asset === 'uvna') as Record<
        string,
        string | number
      >
      expect(sameDec(row.gas, gasPriceNative(td.params.network_gas_price, e.rate, Number(e.rate_scale)))).toBe(true)
    } else expect(sameDec(row.gas, td.network_gas_price_native)).toBe(true)
    expect(sameDec(row.peg, td.tu_peg_value)).toBe(true)
    expect(row.last_closed_epoch).toBe(td.last_closed_epoch)
  })

  test('A17 a later genesis sets a row only when its singletons differ from the state held', async () => {
    const rows = (await db('td_epoch_state').orderBy('height')) as Record<string, unknown>[]
    let held: { peg: string; gas: string | null; last: string | null; origin: string } | null = null
    let genesisRows = 0
    for (const seg of segs) {
      const g = genesisOf(seg)
      if (g) {
        const td = g.app.td
        const origin = td.epoch_origin === null ? seconds(g.time) : seconds(td.epoch_origin)
        const differs =
          held === null ||
          td.network_gas_price_native === null ||
          !sameDec(held.peg, td.tu_peg_value) ||
          !sameDec(held.gas, td.network_gas_price_native) ||
          held.last !== td.last_closed_epoch ||
          held.origin !== origin
        const height = seg.header?.initial_height
        const closesFirst = seg.closes.some((c) => c.height === height)
        const row = rows.find((r) => r.height === String(height))
        expect(row !== undefined).toBe(differs || closesFirst)
        if (differs && !closesFirst) {
          expect(row?.kind).toBe('GENESIS')
          genesisRows++
        }
        held = { peg: td.tu_peg_value, gas: td.network_gas_price_native, last: td.last_closed_epoch, origin }
      }
      const last = seg.closes[seg.closes.length - 1]
      if (last && held)
        held = { ...held, peg: last.a.tu_peg_value, gas: last.a.network_gas_price_native, last: last.a.epoch }
    }
    expect(rows.filter((r) => r.kind === 'GENESIS')).toHaveLength(genesisRows)
  })

  test('P7 the rate in force after the last close is the last applied one', async () => {
    const applied = closes.filter((c) => optional(c.a.applied_tu_decay_rate) !== null)
    const last = applied[applied.length - 1]
    if (!last) return
    const params = (await db('module_params_td_v').whereNull('valid_to').first()) as Record<string, unknown>
    expect(sameDec(params.tu_decay_rate, last.a.applied_tu_decay_rate)).toBe(true)
  })
})
