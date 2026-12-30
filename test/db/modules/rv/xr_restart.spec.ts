import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../../src/core/registry'
import xr from '../../../../src/modules/xr'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../../../src/modules/xr/entities'
import { XR_PARAMS_ENTITY } from '../../../../src/modules/xr/params'
import { emptyBlocks, exportDoc, genesisDoc, MemorySource, SEC, T0 } from '../../../fixtures/core/apply/blocks'
import { items, makeApplier, openStepDb } from '../../core/apply/helpers'
import type { TestDb } from '../../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION, XR_PARAMS_ENTITY])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / SEC) * 1000).toISOString().replace('.000Z', 'Z')

const rate = (id: number, over: Record<string, unknown> = {}) => ({
  id: String(id),
  base_asset_type: 'FIAT',
  base_asset: id === 1 ? 'EUR' : 'GBP',
  quote_asset_type: 'COIN',
  quote_asset: 'uvna',
  rate: '1670000',
  rate_scale: 6,
  validity_duration: '60s',
  expires: iso(at(1000)),
  state: true,
  updated: iso(at(-60)),
  ...over,
})
const app = (rates: unknown[]) => ({
  xr: {
    params: { twap_window: '3600s' },
    exchange_rates: rates,
    next_exchange_rate_id: String(rates.length),
    exchange_rate_authorizations: [],
  },
})
const registry = () => buildRegistry([xr])
const first = (state: object) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, at(-5), state), emptyBlocks(1, 9, T0)), {
    registry: registry(),
  }).run()
const restart = (state: object, time = at(60)) =>
  makeApplier(t, new MemorySource(exportDoc('test-2', 10, time, state), emptyBlocks(10, 3, time + SEC, 'test-2')), {
    registry: registry(),
  }).run()

describe('RV restart: a rate whose expires falls between the segments', () => {
  test('the same value reached at the restart gives the same outcome whether or not the export changed the rate', async () => {
    // both rates expire at(30): after the last block of segment 1 (at(8)), before the genesis of segment 2 (at(60))
    const base = [rate(1, { expires: iso(at(30)) }), rate(2, { expires: iso(at(30)) })]
    await first(app(base))
    expect(await items(t.db).then((r) => r.filter((i) => i.origin === 'END_BLOCK'))).toEqual([])
    // rate 2 differs in the export (a rate change), rate 1 is equal
    const changed = [rate(1, { expires: iso(at(30)) }), rate(2, { expires: iso(at(30)), rate: '1' })]
    expect((await restart(app(changed))).error).toBeNull()
    const expiry = (await items(t.db)).filter((i) => i.origin === 'END_BLOCK').map((i) => i.entity_key)
    // the spec: none for a value already reached when the rate is seeded from genesis: no item for either rate
    expect(expiry).toEqual([])
  })
})
