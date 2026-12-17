// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Behaviours the live recordings do not hold, from the synthetic fixtures: the first genesis price that is not exact,
// bars carried by a genesis, bars a genesis removes, a restart that changes the peg and the gas price, an expiring
// exchange rate, closes that fail and a mint of zero units.
import { epochJson, gasJson, keyHeights, pegAt, secs } from './_epochs'
import { barJson, expectLike, joinsAt, tdJson } from './_expected'
import {
  alive,
  blockItems,
  close,
  expectOk,
  type Fx,
  getAt,
  openFiles,
  probeHeights,
  shape,
  spread,
  tdParamsAt,
} from './_fixture'
import { World } from './_model'
import { dec, decOut, loadChain, NS, parseNs, renderNs, SYNTHETIC, type Synthetic, syntheticNamed } from './_recording'

jest.setTimeout(600_000)

const GAS = '/v5/trust-deposit/gas-price'
const PEG = '/v5/trust-deposit/tu-peg-value'
const EPOCHS = '/v5/trust-deposit/epochs'
const TD = '/v5/trust-deposit/get'
const BAR = '/v5/trust-deposit/bar'
const BARS = '/v5/trust-deposit/bars'
const PTD = '/v5/trust-deposit/participation'

// A scenario: its model and its API
function scenario(name: string, what: string, body: (ctx: { s: Synthetic; w: World; fx: () => Fx }) => void): void {
  const s = syntheticNamed(name)
  if (!s) throw new Error(`the synthetic fixture ${name} is missing (${what})`)
  describe(`synthetic ${name}`, () => {
    const w = new World(s.files.map((f) => loadChain(f)))
    let fx: Fx
    beforeAll(async () => {
      fx = await openFiles(`syn_${name}`, s.files, 'syn', w)
      await alive(fx, GAS)
    }, 900_000)
    afterAll(() => close(fx))
    body({ s, w, fx: () => fx })
  })
}

// The methods of the module against the model at the interesting heights of a scenario
function crossCheck(w: World, fx: () => Fx): void {
  it('gas price, peg, epochs and deposits are the model ones at the key heights', async () => {
    for (const h of keyHeights(w, 12)) {
      expectLike(expectOk(await getAt(fx(), GAS, h)), await gasJson(fx(), h), `gas@${h}`)
      const pg = await pegAt(fx(), w.timeNs(h))
      const body = expectOk(await getAt(fx(), `${PEG}?at=${encodeURIComponent(renderNs(w.timeNs(h)))}`, h))
      expect({ h, peg: body.tu_peg_value, next: body.next_tu_peg_value }).toEqual({ h, peg: pg.peg, next: pg.next })
      const rows = expectOk(await getAt(fx(), `${EPOCHS}?limit=1024`, h)).epochs
      const want = w.epochs.filter((e) => e.height <= h)
      expect(rows.length).toBe(want.length)
      for (const r of rows) {
        const e = want.find((x) => x.epoch === r.epoch)
        expectLike(r, await epochJson(fx(), e as any), `epoch ${r.epoch}@${h}`)
      }
    }
    for (const h of spread(probeHeights(w, 8), 6)) {
      for (const c of w.td.keys()) {
        if (w.tdOf(c, h) === undefined) continue
        expectLike(
          expectOk(await getAt(fx(), `${TD}/${c}`, h)).trust_deposit,
          tdJson(w, c, h, await joinsAt(fx(), h, [])),
          `td ${c}@${h}`
        )
      }
    }
  })
}

scenario('first_inexact_gas_price', 'a first genesis whose price is not exact', ({ w, fx }) => {
  it('the genesis price is network_gas_price x rate / 10^scale rounded down: ...007, not ...008', async () => {
    const body = expectOk(await getAt(fx(), GAS, w.firstHeight))
    expect(body.network_gas_price_native).toBe('0.000000000000000007')
    expect(body.epoch).toBe('0')
    expect(expectOk(await getAt(fx(), GAS)).block_height).toBe(String(w.lastHeight))
  })

  it('the price stands until the first close sets another one, and the first close row repeats the rule', async () => {
    const first = w.epochs[0]
    const before = expectOk(await getAt(fx(), GAS, first.height - 1))
    expect(before.network_gas_price_native).toBe('0.000000000000000007')
    const row = expectOk(await getAt(fx(), `${EPOCHS}?limit=1024&sort=id`)).epochs[0]
    expect(row.network_gas_price_native).toBe(decOut(dec(first.attrs.network_gas_price_native)))
    expect(first.attrs.network_gas_price_native).toBeDefined()
  })

  it('a first genesis has no epoch origin: it is the genesis time in whole seconds; no epoch is closed and the peg is the genesis one', async () => {
    const body = expectOk(await getAt(fx(), `${EPOCHS}?limit=1`, w.firstHeight))
    expect(body.epoch_origin).toBe(secs(w.epochState(w.firstHeight).origin))
    expect(parseNs(body.epoch_origin) % NS).toBe(0n)
    expect(body.epochs).toEqual([])
    const peg = expectOk(
      await getAt(fx(), `${PEG}?at=${encodeURIComponent(renderNs(w.timeNs(w.firstHeight)))}`, w.firstHeight)
    )
    expect(peg.last_closed_epoch).toBeNull()
    expect(peg.updated_height).toBe(String(w.firstHeight))
    expect(peg.updated_at).toBe(w.timeOf(w.firstHeight))
  })

  crossCheck(w, fx)
})

scenario('genesis_bars', 'a genesis that carries new bars and a changed one', ({ w, fx }) => {
  const seg = () => w.segStarts[w.segStarts.length - 1]
  it('the genesis adds bars: more live bars from the first block of the segment than before it', () => {
    expect(w.liveBars(seg()).length).toBeGreaterThan(w.liveBars(seg() - 1).length)
  })

  it('every live bar is served by Get Ecosystem Bar and List Ecosystem Bars as the model has it, at each side of the restart', async () => {
    for (const h of [seg() - 1, seg(), w.lastHeight]) {
      for (const b of w.liveBars(h)) {
        const got = expectOk(
          await getAt(fx(), `${BAR}?ecosystem_id=${b.eco}&corporation_id=${b.corp}`, h)
        ).ecosystem_bar
        shape('EcosystemBar', got)
        expectLike(
          got,
          barJson(
            w,
            b,
            h,
            await joinsAt(
              fx(),
              h,
              (b.parts.at(h) ?? []).map((p) => p.schema)
            )
          ),
          `${b.eco}/${b.corp}@${h}`
        )
      }
      const listed = expectOk(
        await getAt(fx(), `${BARS}?ecosystem_id=${w.bars[0].eco}&limit=1024&include_deleted=true`, h)
      )
      expect(listed.ecosystem_bars.length).toBe(w.barsAt(h).filter((b) => b.eco === w.bars[0].eco).length)
    }
  })

  it('each new or changed bar is a GENESIS item of the block of the restart with the full list of participations', async () => {
    const items = (await blockItems(fx(), seg())).filter((i) => i.entity_type === 'ECOSYSTEM_BAR')
    const want = w.items.filter((i) => i.entity_type === 'ECOSYSTEM_BAR' && i.height === seg())
    expect(items.map((i) => i.entity_key).sort()).toEqual(want.map((i) => i.entity_key).sort())
    for (const i of items) {
      expect(i.origin).toBe('GENESIS')
      expect(i.previous).toEqual({})
      expect(i.event).toBeNull()
    }
  })

  it('the participations the genesis bars are excluded or in debt, and the deposits say so', async () => {
    for (const b of w.liveBars(seg()).filter((x) => x.genesis)) {
      for (const p of b.parts.at(seg()) ?? []) {
        const d = expectOk(
          await getAt(fx(), `${PTD}?vs_id=${p.vs}&schema_id=${p.schema}&role=${p.role}`, seg())
        ).participation_trust_deposit
        expect(d.barred).toBe(true)
        expect(d.ecosystem_barred).toBe(true)
      }
    }
  })

  crossCheck(w, fx)
})

scenario('restart_bars_removed', 'a restart whose genesis carries fewer bars', ({ w, fx }) => {
  const seg = () => w.segStarts[w.segStarts.length - 1]
  const removed = () => w.bars.filter((b) => b.end?.reason === 'GENESIS_REMOVED')

  it('the bars the genesis does not carry end with GENESIS_REMOVED at the first block of the segment, with no transaction', async () => {
    expect(removed().length).toBeGreaterThan(0)
    for (const b of removed()) {
      const got = expectOk(await getAt(fx(), `${BAR}?ecosystem_id=${b.eco}&corporation_id=${b.corp}`)).ecosystem_bar
      expect(got.deleted).toBe(true)
      expect(got.end_reason).toBe('GENESIS_REMOVED')
      expect(got.deleted_height).toBe(String(seg()))
      expect(got.deleted_tx_hash).toBeNull()
      expect(got.deleted_at).toBe(w.timeOf(seg()))
      expect(got.participations.length).toBeGreaterThan(0)
      expectLike(got, barJson(w, b, w.lastHeight, await joinsAt(fx(), w.lastHeight, [])), `${b.eco}/${b.corp}`)
    }
  })

  it('a removed bar is live one block earlier and absent from the list unless include_deleted', async () => {
    for (const b of removed()) {
      const before = expectOk(
        await getAt(fx(), `${BAR}?ecosystem_id=${b.eco}&corporation_id=${b.corp}`, seg() - 1)
      ).ecosystem_bar
      expect(before.deleted).toBe(false)
      const live = expectOk(await getAt(fx(), `${BARS}?ecosystem_id=${b.eco}&limit=1024`)).ecosystem_bars
      expect(live.some((x: any) => x.corporation_id === b.corp)).toBe(false)
      const all = expectOk(
        await getAt(fx(), `${BARS}?ecosystem_id=${b.eco}&limit=1024&include_deleted=true`)
      ).ecosystem_bars
      expect(all.some((x: any) => x.corporation_id === b.corp && x.deleted)).toBe(true)
    }
  })

  it('each removal is a GENESIS item that carries the marker fields only', async () => {
    const items = (await blockItems(fx(), seg())).filter(
      (i) => i.entity_type === 'ECOSYSTEM_BAR' && i.changes.deleted === true
    )
    expect(items.length).toBe(removed().length)
    for (const i of items) {
      expect(i.origin).toBe('GENESIS')
      expect(i.changes.end_reason).toBe('GENESIS_REMOVED')
      expect(i.changes.deleted_tx_hash).toBeNull()
      expect(Object.hasOwn(i.changes, 'participations')).toBe(false)
    }
  })

  it('the deposits of a removed bar that were repaid have no debt from the first block of the segment', async () => {
    for (const b of removed()) {
      for (const p of b.parts.last) {
        const before = expectOk(
          await getAt(fx(), `${PTD}?vs_id=${p.vs}&schema_id=${p.schema}&role=${p.role}`, seg() - 1)
        ).participation_trust_deposit
        const after = expectOk(
          await getAt(fx(), `${PTD}?vs_id=${p.vs}&schema_id=${p.schema}&role=${p.role}`, seg())
        ).participation_trust_deposit
        expect(after.ecosystem_barred).toBe(false)
        expect(before.ecosystem_barred).toBe(true)
      }
    }
  })

  crossCheck(w, fx)
})

scenario(
  'restart_peg_gas',
  'a restart whose genesis changes the peg, the gas price and the pending rate',
  ({ w, fx }) => {
    const seg = () => w.segStarts[w.segStarts.length - 1]
    // the first block of the segment closes the epochs the exported origin is behind: the peg after the block is the one
    // the last of those closes sets, from the exported peg (L3282: the peg after the last block at or before the time)
    const firstCloses = () => w.epochs.filter((e) => e.height === seg())
    const FIRST_PEG = () => decOut(w.epochState(seg()).peg)

    it('the peg, the gas price and the pending rate are the exported ones from the first block of the segment', async () => {
      const peg = expectOk(await getAt(fx(), `${PEG}?at=${encodeURIComponent(w.timeOf(seg()))}`, seg()))
      expect(firstCloses().length).toBeGreaterThan(0)
      expect(peg.tu_peg_value).toBe(FIRST_PEG())
      expect(peg.tu_peg_value).not.toBe(decOut(w.epochState(seg() - 1).peg))
      // the price steps from the exported one at each of those closes
      expect(expectOk(await getAt(fx(), GAS, seg())).network_gas_price_native).toBe(decOut(w.epochState(seg()).gas))
      // the exported pending rate is applied by the first of those closes
      expect(decOut(dec(firstCloses()[0].attrs.applied_tu_decay_rate))).toBe('0.004000000000000000')
      const params = expectOk(await getAt(fx(), '/v5/trust-deposit/params', seg()))
      expect(params.pending_tu_decay_rate).toBeNull()
      expect(params.params.tu_decay_rate).toBe('0.004000000000000000')
    })

    it('the value before the restart is kept at the earlier blocks: the singleton is versioned', async () => {
      const before = expectOk(await getAt(fx(), GAS, seg() - 1))
      expect(before.network_gas_price_native).not.toBe('0.300000000000000000')
      const peg = expectOk(await getAt(fx(), `${PEG}?at=${encodeURIComponent(w.timeOf(seg() - 1))}`, seg() - 1))
      expect(peg.tu_peg_value).not.toBe('86.381290787066138277')
      expect(peg.tu_peg_value).toBe(decOut(w.epochState(seg() - 1).peg))
    })

    it('the first block of the segment is the source block, and the last epoch it closes the last closed epoch', async () => {
      const peg = expectOk(await getAt(fx(), `${PEG}?at=${encodeURIComponent(w.timeOf(seg()))}`, seg()))
      expect(peg.last_closed_epoch).toBe(firstCloses()[firstCloses().length - 1].epoch)
      expect(peg.updated_height).toBe(String(seg()))
      expect(peg.updated_at).toBe(w.timeOf(seg()))
    })

    it('a peg that changes at the restart changes the fiat_value of every deposit from that block, not the stored values', async () => {
      for (const c of w.td.keys()) {
        if (w.tdOf(c, seg() - 1) === undefined) continue
        const a = expectOk(await getAt(fx(), `${TD}/${c}`, seg() - 1)).trust_deposit
        const b = expectOk(await getAt(fx(), `${TD}/${c}`, seg())).trust_deposit
        expect(b.tu_peg_value).toBe(FIRST_PEG())
        expect(a.tu_peg_value).not.toBe(b.tu_peg_value)
      }
    })

    it('the restart adds no EPOCH item and no epoch row: the singleton is not an event', async () => {
      expect(
        (await blockItems(fx(), seg())).filter((i) => i.entity_type === 'EPOCH' && i.origin === 'GENESIS')
      ).toEqual([])
      const rows = expectOk(await getAt(fx(), `${EPOCHS}?limit=1024`, seg())).epochs
      expect(rows.length).toBe(w.epochs.filter((e) => e.height <= seg()).length)
    })

    crossCheck(w, fx)
  }
)

scenario('xr_expiring', 'a genesis exchange rate that expires inside the segment', ({ w, fx }) => {
  const expiry = parseNs('2026-12-16T14:04:13Z')
  const hExpiry = (): number => w.firstBlockAtOrAfter(expiry) as number

  it('the segment holds the expiry: blocks before it and a block at or after', () => {
    expect(hExpiry()).toBeGreaterThan(w.segStarts[w.segStarts.length - 1])
    expect(hExpiry()).toBeLessThanOrEqual(w.lastHeight)
  })

  it('repay_amount of a debt is the price of the rate before its expiry and null from the first block at or after it', async () => {
    const debtors = [...w.td.keys()].filter((c) => {
      const l = w.tdLedger(c, hExpiry() - 1)
      return l !== null && l.slash > 0n
    })
    expect(debtors.length).toBeGreaterThan(0)
    for (const c of debtors) {
      for (const h of [hExpiry() - 1, hExpiry(), hExpiry() + 1]) {
        if (h > w.lastHeight) continue
        const got = expectOk(await getAt(fx(), `${TD}/${c}`, h)).trust_deposit
        expectLike(got, tdJson(w, c, h, await joinsAt(fx(), h, [])), `td ${c}@${h}`)
        if (h >= hExpiry()) expect(got.repay_amount).toBeNull()
        else expect(got.repay_amount).not.toBeNull()
      }
    }
  })

  it('the rate the genesis carries has scale 0: the price of one uvna is 10^0 / rate rounded down', async () => {
    const r = (await tdParamsAt(fx(), w.lastHeight)).params
    expect(r.main_fiat_currency).toBeDefined()
    for (const c of [...w.td.keys()]) {
      const h = hExpiry() - 1
      const l = w.tdLedger(c, h)
      if (!l || l.slash === 0n) continue
      const got = expectOk(await getAt(fx(), `${TD}/${c}`, h)).trust_deposit
      expect(got.repay_amount.denom).toBe('uvna')
      expect(got.repay_amount.amount).toBe(((l.unrepaidFiat + 10n ** 12n - 1n) / 10n ** 12n).toString())
    }
  })

  crossCheck(w, fx)
})

scenario('close_errors', 'blocks whose epoch close reports errors and applies a pending rate', ({ w, fx }) => {
  const failed = () => w.epochs.filter((e) => e.attrs.network_gas_price_error !== undefined)
  const payout = () => w.epochs.filter((e) => e.attrs.payout_error !== undefined)

  it('the fixture closes epochs with a gas price error, a payout error and an applied rate', () => {
    expect(failed().length).toBeGreaterThan(0)
    expect(payout().length).toBeGreaterThan(0)
    expect(w.epochs.some((e) => e.attrs.applied_tu_decay_rate !== undefined)).toBe(true)
  })

  it('a close with a gas price error repeats the ending price, the row shows the error and a null target', async () => {
    for (const e of failed()) {
      const before = expectOk(await getAt(fx(), GAS, e.height - 1))
      const after = expectOk(await getAt(fx(), GAS, e.height))
      expect(after.network_gas_price_native).toBe(before.network_gas_price_native)
      const row = expectOk(await getAt(fx(), `${EPOCHS}?limit=1024`)).epochs.find((r: any) => r.epoch === e.epoch)
      expect(typeof row.network_gas_price_error).toBe('string')
      expectLike(row, await epochJson(fx(), e), `epoch ${e.epoch}`)
    }
  })

  it('a close with a payout error is a row with payout_error and no payout_status', async () => {
    for (const e of payout()) {
      const row = expectOk(await getAt(fx(), `${EPOCHS}?limit=1024`)).epochs.find((r: any) => r.epoch === e.epoch)
      expect(typeof row.payout_error).toBe('string')
      expect(Object.hasOwn(row, 'payout_status')).toBe(false)
    }
  })

  crossCheck(w, fx)
})

scenario('mint_zero', 'a mint whose units round to 0', ({ w, fx }) => {
  const zero = () => w.mints.filter((m) => dec(m.tu) === 0n)

  it('the fixture mints zero units with a positive cost basis', () => {
    expect(zero().length).toBeGreaterThan(0)
    for (const m of zero()) expect(dec(m.fiat) > 0n).toBe(true)
  })

  it('List Mints holds the row, the deposit stays live and its cost basis grows by the minted fiat', async () => {
    for (const m of zero()) {
      const rows = expectOk(
        await getAt(fx(), `/v5/trust-deposit/mints?limit=1024&vs_id=${m.vs}&schema_id=${m.schema}&role=${m.role}`)
      ).mints
      expect(rows.some((r: any) => r.height === String(m.height) && r.minted_tu === '0.000000000000000000')).toBe(true)
      const after = expectOk(
        await getAt(fx(), `${PTD}?vs_id=${m.vs}&schema_id=${m.schema}&role=${m.role}`, m.height)
      ).participation_trust_deposit
      expect(after.deleted).toBe(false)
      const before = await getAt(fx(), `${PTD}?vs_id=${m.vs}&schema_id=${m.schema}&role=${m.role}`, m.height - 1)
      const b0 = before.status === 200 ? dec(before.json.participation_trust_deposit.fiat_cost) : 0n
      expect(dec(after.fiat_cost) - b0).toBeGreaterThanOrEqual(dec(m.fiat))
    }
  })

  crossCheck(w, fx)
})

describe('synthetic fixtures', () => {
  it('lists which fixtures the run found', () => {
    if (SYNTHETIC.length === 0) return
    const known = [
      'close_errors',
      'mint_zero',
      'first_inexact_gas_price',
      'genesis_bars',
      'restart_bars_removed',
      'restart_peg_gas',
      'xr_expiring',
    ]
    for (const s of SYNTHETIC) expect(known).toContain(s.name)
  })
})
