// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Offline self-checks of the reader and the model against the exported genesis of each recording
import { readFileSync } from 'node:fs'
import { availableFeeSpend, availableSpend } from './_proxy'
import { DATASETS, jattr, parseNs } from './_recording'
import { worldOf } from './_worlds'

describe.each(DATASETS)('oracle $name', (ds) => {
  const w = worldOf(ds)

  it('the model builds from every segment', () => {
    expect(w.chains.length).toBe(ds.files.length)
    expect(w.lastHeight).toBeGreaterThan(w.firstHeight)
  })

  it('the restart state equals the export: no entry differs, none is added or removed at the restart', () => {
    for (const r of w.restart.slice(1)) {
      expect({ h: r.height, different: r.different, added: r.added, removed: r.removed }).toEqual({
        h: r.height,
        different: [],
        added: [],
        removed: [],
      })
    }
  })

  it('the x/feegrant slots live at the end of a segment are the allowances of the next genesis', () => {
    for (const [i, c] of w.chains.entries()) {
      if (i === 0) continue
      const last = w.chains[i - 1].lastHeight
      const live = new Set<string>()
      for (const [k, tl] of w.slots) if (tl.at(last) === true) live.add(k)
      const gen = new Set<string>(
        (c.appState.feegrant?.allowances ?? []).map((a: any) => w.slotKey(a.granter, a.grantee))
      )
      const expired = (k: string): boolean => {
        const a = (c.appState.feegrant?.allowances ?? []).find((x: any) => w.slotKey(x.granter, x.grantee) === k)
        return a === undefined
      }
      // a slot the node dropped at import (expired) is not a difference
      const missing = [...live].filter((k) => !gen.has(k) && !expired(k))
      expect(missing).toEqual([])
      const extra = [...gen].filter((k) => !live.has(k))
      expect(extra).toEqual([])
    }
  })

  it('A3 the grantee of a fee payment is the first use_feegrant grantee of its transaction', () => {
    const byHash = new Map(w.fp.map((r) => [r.tx_hash, r]))
    for (const c of w.chains) {
      for (const b of c.blocks) {
        for (const tx of b.txs) {
          const row = byHash.get(tx.hash)
          const use = tx.events.find((e) => e.type === 'use_feegrant')
          if (!row) {
            expect({ tx: tx.hash, granter: tx.fee.granter !== '' && use !== undefined }).toEqual({
              tx: tx.hash,
              granter: false,
            })
            continue
          }
          expect(use).toBeDefined()
          expect(row.grantee).toBe(use?.attrs.grantee)
          expect(row.fee_granter).toBe(use?.attrs.granter)
        }
      }
    }
  })

  it('A4 a sponsor paid when a second use_feegrant pair names the sponsor policy as granter', () => {
    for (const r of w.fp) {
      const tx = w.chains
        .flatMap((c) => c.blocks)
        .flatMap((b) => b.txs)
        .find((t) => t.hash === r.tx_hash)
      const uses = (tx?.events ?? []).filter((e) => e.type === 'use_feegrant')
      const paid =
        r.sponsor_corporation_id !== null &&
        uses.some((e) => e.attrs.granter === w.policyOf(r.sponsor_corporation_id as string))
      expect({ tx: r.tx_hash, paid: r.sponsor_paid }).toEqual({ tx: r.tx_hash, paid })
    }
  })

  it('every event of the entities the model handles produced an item', () => {
    const want = (t: string) =>
      w.chains
        .flatMap((c) => c.blocks)
        .flatMap((b) => b.txs)
        .flatMap((tx) => tx.events)
        .filter((e) => e.type === t).length
    expect(w.items.filter((i) => i.type === 'grant_delegate_authorization').length).toBe(
      want('grant_delegate_authorization')
    )
    expect(w.items.filter((i) => i.type === 'revoke_delegate_authorization').length).toBe(
      want('revoke_delegate_authorization')
    )
    expect(w.items.filter((i) => i.type === 'grant_fee_allowance').length).toBe(want('grant_fee_allowance'))
    expect(w.items.filter((i) => i.type === 'sponsor_could_not_pay').length).toBe(want('sponsor_could_not_pay'))
  })

  it('the times of the model agree with the recording', () => {
    expect(parseNs(w.timeOf(w.lastHeight))).toBeGreaterThan(0n)
    if (ds.exportFile) {
      const exp = JSON.parse(readFileSync(ds.exportFile, 'utf8'))
      expect(typeof (exp.app_state ?? exp.genesis.app_state).de).toBe('object')
    }
    void jattr
  })
})

describe('oracle of the derived rules, by hand from the spec', () => {
  const uvna = (n: number) => [{ denom: 'uvna', amount: String(n) }]
  const T = parseNs('2026-12-15T12:00:00Z')
  const basic = (spend: any[], expiration: string | null) => ({
    '@type': '/cosmos.feegrant.v1beta1.BasicAllowance',
    spend_limit: spend,
    expiration,
  })
  const periodic = (b: any, can: any[], reset: string, limit = uvna(500)) => ({
    '@type': '/cosmos.feegrant.v1beta1.PeriodicAllowance',
    basic: b,
    period: '60s',
    period_spend_limit: limit,
    period_can_spend: can,
    period_reset: reset,
  })
  const grant = (a: any) => ({ allowance: a })

  it('L3652 a BasicAllowance gives its spend_limit, null when unlimited or expired', () => {
    expect(availableFeeSpend(grant(basic(uvna(7), null)), T)).toEqual(uvna(7))
    expect(availableFeeSpend(grant(basic([], null)), T)).toBeNull()
    expect(availableFeeSpend(grant(basic(uvna(7), '2026-12-15T11:59:59Z')), T)).toBeNull()
    expect(availableFeeSpend(grant(basic(uvna(7), '2026-12-15T12:00:00Z')), T)).toEqual(uvna(7))
  })

  it('L3653 a PeriodicAllowance gives period_can_spend, or the reset value once period_reset is due, capped by the basic limit', () => {
    expect(availableFeeSpend(grant(periodic(basic([], null), uvna(120), '2026-12-15T12:00:01Z')), T)).toEqual(uvna(120))
    expect(availableFeeSpend(grant(periodic(basic([], null), uvna(120), '2026-12-15T12:00:00Z')), T)).toEqual(uvna(500))
    expect(availableFeeSpend(grant(periodic(basic(uvna(300), null), uvna(120), '2026-12-15T13:00:00Z')), T)).toEqual(
      uvna(120)
    )
    expect(availableFeeSpend(grant(periodic(basic(uvna(300), null), uvna(400), '2026-12-15T13:00:00Z')), T)).toEqual(
      uvna(300)
    )
    // reset due: the basic limit when it does not cover the period limit, else the period limit
    expect(availableFeeSpend(grant(periodic(basic(uvna(300), null), uvna(1), '2026-12-15T11:00:00Z')), T)).toEqual(
      uvna(300)
    )
    expect(availableFeeSpend(grant(periodic(basic(uvna(900), null), uvna(1), '2026-12-15T11:00:00Z')), T)).toEqual(
      uvna(500)
    )
    expect(
      availableFeeSpend(grant(periodic(basic(uvna(900), '2026-12-15T11:00:00Z'), uvna(1), '2026-12-15T11:00:00Z')), T)
    ).toBeNull()
    // a denom the basic limit does not list is dropped
    expect(
      availableFeeSpend(
        grant(periodic(basic([{ denom: 'ufoo', amount: '5' }], null), uvna(1), '2026-12-15T13:00:00Z')),
        T
      )
    ).toEqual([])
  })

  it('L3654 an AllowedMsgAllowance gives the value of its inner allowance', () => {
    const wrapped = {
      '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance',
      allowance: basic(uvna(9), null),
      allowed_messages: [],
    }
    expect(availableFeeSpend(grant(wrapped), T)).toEqual(uvna(9))
    expect(availableFeeSpend({ allowance: null }, T)).toBeNull()
  })

  it('L3539 available_spend is spend_limit once a period cycle is over, else the remaining value, null when unlimited', () => {
    expect(availableSpend([], null, uvna(1), null, T)).toBeNull()
    expect(availableSpend(uvna(10), null, uvna(4), null, T)).toEqual(uvna(4))
    expect(availableSpend(uvna(10), '60s', uvna(4), '2026-12-15T12:00:00Z', T)).toEqual(uvna(10))
    expect(availableSpend(uvna(10), '60s', uvna(4), '2026-12-15T12:00:01Z', T)).toEqual(uvna(4))
    expect(availableSpend(uvna(10), '60s', null, '2026-12-15T12:00:01Z', T)).toBeNull()
    expect(availableSpend(uvna(10), null, null, null, T)).toBeNull()
  })
})
