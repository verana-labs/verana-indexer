import { existsSync } from 'node:fs'
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import { declinePeg, gasPriceNative, repayPrice, repayUnits } from '../../src/modules/td/rounding'
import { quoTruncate } from '../helper/m5a2_reads'
import { RECORDING_SETS } from '../helper/recordings'
import { type ChainEvent, type RecordedBlock, type RecordingHeader, readBlocks } from './recording'

const attrs = (e: ChainEvent): Record<string, string> => Object.fromEntries(e.attributes.map((a) => [a.key, a.value]))
const isTd = (e: ChainEvent): boolean => attrs(e).module === 'td'

interface Segment {
  header: RecordingHeader
  blocks: RecordedBlock[]
}

async function segment(file: string): Promise<Segment> {
  let header: RecordingHeader | undefined
  const blocks: RecordedBlock[] = []
  for await (const b of readBlocks(file, (h) => {
    header = h
  }))
    blocks.push(b)
  return { header: header as RecordingHeader, blocks }
}

const sets: [string, string][] = [...RECORDING_SETS]

const seen = { closes: 0, mints: 0, repays: 0, gas: 0 }

const segments = sets.flatMap(([name, dir]) =>
  ['seg1.jsonl.gz', 'seg2.jsonl.gz']
    .filter((f) => existsSync(path.join(dir, f)))
    .map((f): [string, string] => [`${name} ${f}`, path.join(dir, f)])
)

describe.each(segments)('the node values of %s against the shared rounding', (_name, file) => {
  let seg: Segment
  beforeAll(async () => {
    seg = await segment(file)
  })

  const endEvents = (): { height: number; event: ChainEvent }[] =>
    seg.blocks.flatMap((b) =>
      (b.block_results.finalize_block_events ?? []).map((event) => ({ height: b.height, event }))
    )
  const txEvents = (): ChainEvent[] =>
    seg.blocks.flatMap((b) => (b.block_results.txs_results ?? []).flatMap((r) => r.events))

  test('P6 each close declines the peg of the one before by the rate it names', () => {
    const td = (seg.header.genesis as { app_state: { td: Record<string, unknown> } }).app_state.td
    let peg = String(td.tu_peg_value ?? (td.params as Record<string, string>).tu_peg_value_genesis)
    let checked = 0
    for (const { event } of endEvents()) {
      if (event.type !== 'close_epoch' || !isTd(event)) continue
      const a = attrs(event)
      expect(a.tu_peg_value).toBe(declinePeg(peg, a.tu_decay_rate))
      peg = a.tu_peg_value
      checked++
      seen.closes++
    }
    if (endEvents().some(({ event }) => event.type === 'close_epoch')) expect(checked).toBeGreaterThan(0)
  })

  test('T4 each mint is the fiat over the peg of the event, cut down', () => {
    for (const event of txEvents()) {
      if (event.type !== 'mint_trust_units') continue
      const a = attrs(event)
      expect(quoTruncate(a.minted_fiat, a.tu_peg_value)).toBe(a.minted_tu)
      seen.mints++
    }
  })

  test('T16 each repayment amount is the debt over the price of the genesis rate, rounded up', () => {
    const genesis = (seg.header.genesis as { app_state: { xr: { exchange_rates: Record<string, string | number>[] } } })
      .app_state
    const entry = genesis.xr.exchange_rates.find((r) => r.base_asset === 'USD' && r.quote_asset === 'uvna')
    const rateMoved = txEvents().some((e) => e.type === 'update_exchange_rate')
    if (!entry || rateMoved) return
    const price = repayPrice(entry.rate, Number(entry.rate_scale)) as string
    for (const event of txEvents()) {
      if (event.type !== 'repay_slash') continue
      const a = attrs(event)
      if (a.repay_amount === undefined) continue
      expect(String(repayUnits(a.debt_fiat, price))).toBe(a.repay_amount)
      seen.repays++
    }
  })

  test('A14 the first epoch of a first genesis starts from the price of the genesis rate', () => {
    const state = (
      seg.header.genesis as {
        app_state: {
          td: { network_gas_price_native: string | null; params: Record<string, string> }
          xr: { exchange_rates: Record<string, string | number>[] }
        }
      }
    ).app_state
    if (state.td.network_gas_price_native) return
    const entry = state.xr.exchange_rates.find((r) => r.base_asset === 'USD' && r.quote_asset === 'uvna')
    const first = endEvents().find(({ event }) => event.type === 'close_epoch' && isTd(event))
    if (!entry || !first) return
    seen.gas++
    expect(attrs(first.event).network_gas_price_native).toBe(
      gasPriceNative(state.td.params.network_gas_price, entry.rate, Number(entry.rate_scale))
    )
  })
})

test('the committed recordings hold closes, mints and repayments to check', () => {
  expect(seen.closes).toBeGreaterThan(50)
  expect(seen.mints).toBeGreaterThan(50)
  expect(seen.repays).toBeGreaterThanOrEqual(3)
  expect(seen.gas).toBeGreaterThan(3)
})
