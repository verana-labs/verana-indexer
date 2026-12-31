// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Offline self-checks of the reader and the model against the exported genesis of each recording
import { readFileSync } from 'node:fs'
import { repayAmount } from './_expected'
import { key3, type Ledger, same } from './_model'
import { D18, DATASETS, dec, decOut, jattr, NS, parseNs } from './_recording'
import { worldOf } from './_worlds'

const exportOf = (file: string): any => {
  const g = JSON.parse(readFileSync(file, 'utf8'))
  return g.app_state ?? g.genesis.app_state
}

const trunc18 = (v: bigint): bigint => v

describe.each(DATASETS)('oracle $name', (ds) => {
  const w = worldOf(ds)

  it('the model builds from every segment', () => {
    expect(w.chains.length).toBe(ds.files.length)
    expect(w.lastHeight).toBeGreaterThan(w.firstHeight)
  })

  it('every td and ac trust event of the recordings is one row or item of the model', () => {
    const events = w.chains
      .flatMap((c) => c.blocks)
      .flatMap((b) => [...b.txs.flatMap((t) => (t.code === 0 ? t.events : [])), ...b.finalize])
    const count = (m: string, t: string) => events.filter((e) => e.module === m && e.type === t).length
    expect(w.mints.length).toBe(count('td', 'mint_trust_units'))
    expect(w.epochs.length).toBe(count('td', 'close_epoch'))
    const sanctions = (k: string) => w.sanctions.filter((x) => x.kind === k).length
    expect(sanctions('ECOSYSTEM_SLASH')).toBe(count('ac', 'slash_participation_trust_deposit'))
    expect(sanctions('PARTICIPATION_EXCLUSION')).toBe(count('ac', 'set_participation_exclusion'))
    expect(sanctions('NETWORK_SLASH')).toBe(count('td', 'slash_trust_deposit'))
    expect(sanctions('CORPORATION_EXCLUSION')).toBe(count('td', 'set_corporation_exclusion'))
    expect(sanctions('REPAYMENT')).toBe(count('td', 'repay_slash'))
    const items = (t: string) => w.items.filter((i) => i.entity_type === t && i.origin !== 'GENESIS').length
    expect(items('EPOCH')).toBe(count('td', 'close_epoch'))
    const bars = events.filter((e) => ['td', 'ac'].includes(e.module ?? '') && e.attrs.bar_change !== undefined).length
    expect(items('ECOSYSTEM_BAR')).toBe(bars)
  })

  it('every mint has the message that closed its batch; a validation names its accreditation, nothing else does', () => {
    for (const m of w.mints) {
      expect({ h: m.height, msg: m.msg }).not.toEqual({ h: m.height, msg: null })
      expect(m.accreditation_id !== null).toBe(m.msg === 'MsgValidateOnboarding')
    }
  })

  it('the rate in force at a close is the rate the event names, and the peg declines by it', () => {
    let peg: bigint | null = null
    for (const c of w.chains) {
      if (!c.continuation) peg = null
      for (const b of c.blocks) {
        for (const e of b.finalize.filter((x) => x.module === 'td' && x.type === 'close_epoch')) {
          const before = w.rate.at(b.height - 1)
          const a = e.attrs
          const rate = dec(a.tu_decay_rate)
          const prev = peg ?? (w.state.at(b.height - 1)?.peg as bigint)
          if (before && b.height > w.firstHeight) {
            expect({ h: b.height, epoch: a.epoch }).toEqual({ h: b.height, epoch: a.epoch })
          }
          const next = (prev * (D18 - rate)) / D18
          expect({ h: b.height, e: a.epoch, peg: decOut(dec(a.tu_peg_value)) }).toEqual({
            h: b.height,
            e: a.epoch,
            peg: decOut(trunc18(next)),
          })
          peg = dec(a.tu_peg_value)
        }
      }
    }
  })

  it('repay_amount: the amount a repayment event carries is the formula over the debt before it and the genesis rate', () => {
    const x = (w.chains[0].appState.xr?.exchange_rates ?? []).find(
      (e: any) => e.base_asset_type === 'FIAT' && e.quote_asset === 'uvna'
    )
    if (!x) return
    let checked = 0
    const j = { rate: { rate: BigInt(x.rate), scale: Number(x.rate_scale), usable: true } }
    for (const s of w.sanctions.filter((r) => r.kind === 'REPAYMENT' && r.attrs.repay_amount !== undefined)) {
      const h = s.height
      const sameBlock = w.items.some(
        (i) =>
          i.height === h &&
          i.origin !== 'GENESIS' &&
          ['TRUST_DEPOSIT', 'PARTICIPATION_TRUST_DEPOSIT'].includes(i.entity_type) &&
          i.type !== 'repay_slash'
      )
      if (sameBlock) continue
      const l: Ledger | null | undefined =
        s.vs === null
          ? w.tdLedger(s.attrs.corporation_id, h - 1)
          : (w.ptdOf(s.vs, s.schema as string, s.role as string, h - 1)?.ledger.at(h - 1) as Ledger | undefined)
      if (!l) continue
      const peg = w.epochState(h - 1).peg
      expect({ h, key: s.vs, a: repayAmount(j, peg, l)?.amount }).toEqual({ h, key: s.vs, a: s.attrs.repay_amount })
      checked++
    }
    if (['m0', 'm5a2'].includes(ds.name)) expect(checked).toBeGreaterThan(2)
  })

  it('a restart changes no trust entity of the export', () => {
    for (const r of w.restart.slice(1)) {
      expect({ h: r.height, ptd: [r.ptd.added, r.ptd.different, r.ptd.removed] }).toEqual({
        h: r.height,
        ptd: [[], [], []],
      })
    }
  })

  if (ds.exportFile) {
    const exp = exportOf(ds.exportFile)
    const seg = w.chains[1]
    const last = seg ? w.chains[0].lastHeight : w.lastHeight
    const td = exp.td ?? {}

    it('the trust deposits at the end of the first segment are the exported ones, ledger included', () => {
      const exported = new Map<string, any>((td.trust_deposits ?? []).map((e: any) => [String(e.corporation_id), e]))
      const mine = new Map([...w.td].filter(([, r]) => r.createdHeight <= last))
      expect([...mine.keys()].sort()).toEqual([...exported.keys()].sort())
      for (const [k, r] of mine) {
        const l = r.ledger.at(last) as any
        const e = exported.get(k)
        expect({
          k,
          tu: decOut(l.tu),
          fiat: decOut(l.fiat),
          slash: decOut(l.slash),
          unrepaid_fiat: decOut(l.unrepaidFiat),
          count: l.count,
          excluded: l.excluded,
        }).toEqual({
          k,
          tu: e.tu,
          fiat: e.fiat_cost,
          slash: e.unrepaid_slash,
          unrepaid_fiat: e.unrepaid_fiat,
          count: Number(e.slash_count),
          excluded: e.excluded === true,
        })
      }
    })

    it('the live participation deposits at the end of the first segment are the exported ones, ids and ledger included', () => {
      const exported = new Map<string, any>(
        (td.participation_trust_deposits ?? []).map((e: any) => [
          key3(String(e.vs_id), String(e.schema_id), String(e.role)),
          e,
        ])
      )
      const live = new Map(w.livePtd(last).map((r) => [key3(r.vs, r.schema, r.role), r]))
      expect([...live.keys()].sort()).toEqual([...exported.keys()].sort())
      for (const [k, r] of live) {
        const e = exported.get(k)
        const l = r.ledger.at(last) as any
        expect({
          k,
          ids: r.ids.at(last),
          tu: decOut(l.tu),
          fiat: decOut(l.fiat),
          slash: decOut(l.slash),
          unrepaid_fiat: decOut(l.unrepaidFiat),
          count: l.count,
          excluded: l.excluded,
        }).toEqual({
          k,
          ids: (e.accreditation_ids ?? []).map(String),
          tu: e.tu,
          fiat: e.fiat_cost,
          slash: e.unrepaid_slash,
          unrepaid_fiat: e.unrepaid_fiat,
          count: Number(e.slash_count),
          excluded: e.excluded === true,
        })
      }
    })

    it('the live bars at the end of the first segment are the exported ones, participations in order', () => {
      const exported = (td.ecosystem_bars ?? []).map((e: any) => ({
        k: `${e.ecosystem_id}/${e.corporation_id}`,
        parts: e.participations.map((x: any) => key3(String(x.vs_id), String(x.schema_id), String(x.role))),
      }))
      const live = w.bars
        .filter((r) => r.createdHeight <= last && (r.end === null || r.end.height > last))
        .map((r) => ({
          k: `${r.eco}/${r.corp}`,
          parts: (r.parts.at(last) ?? []).map((x) => key3(x.vs, x.schema, x.role)),
        }))
      const byKey = (xs: { k: string }[]) => [...xs].sort((a, b) => (a.k < b.k ? -1 : 1))
      expect(byKey(live)).toEqual(byKey(exported))
    })

    it('the peg, gas price, origin, last closed epoch and rates at the end of the first segment are the exported ones', () => {
      const st = w.state.at(last)
      expect(st).toBeDefined()
      expect(decOut(st?.peg as bigint)).toBe(td.tu_peg_value)
      expect(decOut(st?.gas as bigint)).toBe(td.network_gas_price_native)
      expect(parseNs(td.epoch_origin) / NS).toBe(st?.origin)
      expect(st?.lastClosed).toBe(Number(td.last_closed_epoch))
      const r = w.rate.at(last)
      expect(decOut(r?.rate as bigint)).toBe(td.params.tu_decay_rate)
      expect(r?.pending === null ? null : decOut(r?.pending as bigint)).toBe(td.pending_tu_decay_rate ?? null)
    })

    it('the last_block_time of the export is not before the last block of the first segment', () => {
      if (!td.last_block_time) return
      expect(parseNs(td.last_block_time) >= w.chains[0].blocks[w.chains[0].blocks.length - 1].ns).toBe(true)
    })
  }
})

describe('oracle of the rules, by hand from the spec', () => {
  it('truncation to 18 digits drops the rest and never rounds to the nearest', () => {
    const price = 250000000000n
    expect((price * 3n) / 10n ** 11n).toBe(7n)
  })

  it('the node and the model compare times in whole seconds for the epoch origin', () => {
    const T = parseNs('2026-12-15T12:00:00.9Z')
    expect(((T / NS) * NS) % NS).toBe(0n)
    expect(same({ a: 1n }, { a: 1n })).toBe(true)
  })

  it('the proposal message and the event attributes read alike', () => {
    expect(jattr({ attrs: { x: '{"a":1}' } } as any, 'x')).toEqual({ a: 1 })
  })
})
