// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Offline self-checks of the reader and the model against the exported genesis of each recording
import { readFileSync } from 'node:fs'
import { type AcState, key3, same } from './_model'
import { DATASETS, decOut, genTime, jattr, NS, parseNs } from './_recording'
import { worldOf } from './_worlds'

const exportOf = (file: string): any => {
  const g = JSON.parse(readFileSync(file, 'utf8'))
  return g.app_state ?? g.genesis.app_state
}

describe.each(DATASETS)('oracle $name', (ds) => {
  const w = worldOf(ds)

  it('the model builds from every segment', () => {
    expect(w.chains.length).toBe(ds.files.length)
    expect(w.lastHeight).toBeGreaterThan(w.firstHeight)
  })

  it('every ac event of the recordings produced an accreditation item, each trigger_resolver a service item', () => {
    const events = w.chains
      .flatMap((c) => c.blocks)
      .flatMap((b) => [...b.txs.flatMap((t) => (t.code === 0 ? t.events : [])), ...b.finalize])
      .filter((e) => e.module === 'ac' || e.type === 'expire_accreditation_skipped')
    const count = (t: string) => events.filter((e) => e.type === t).length
    for (const t of [
      'start_onboarding',
      'renew_onboarding',
      'validate_onboarding',
      'withdraw_onboarding_request',
      'create_root_accreditation',
      'self_create_accreditation',
      'set_accreditation_effective_until',
      'revoke_accreditation',
      'expire_accreditation',
      'expire_accreditation_skipped',
    ]) {
      expect({ t, n: w.items.filter((i) => i.entity_type === 'ACCREDITATION' && i.type === t).length }).toEqual({
        t,
        n: count(t),
      })
    }
    expect(w.items.filter((i) => i.type === 'trigger_resolver').length).toBe(count('trigger_resolver'))
  })

  it('every accreditation id of an event is a row, and ids are never reused', () => {
    const created = w.items.filter(
      (i) =>
        i.entity_type === 'ACCREDITATION' &&
        i.origin !== 'GENESIS' &&
        i.previous !== null &&
        Object.keys(i.previous).length === 0 &&
        i.height > 0
    )
    const ids = created.map((i) => i.entity_key)
    expect(new Set(ids).size).toBe(ids.length)
    for (const i of created) expect(w.ac.has(i.entity_key)).toBe(true)
  })

  it('a restart changes no entity of the export: none is added, different or removed', () => {
    for (const r of w.restart.slice(1)) {
      expect({ h: r.height, ac: [r.ac.added, r.ac.different, r.ac.removed] }).toEqual({
        h: r.height,
        ac: [[], [], []],
      })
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

    it('the accreditations live at the end of the first segment are the exported ones; a swept entry is not exported', () => {
      const exported = new Map<string, any>((exp.ac?.accreditations ?? []).map((e: any) => [String(e.id), e]))
      for (const r of w.acAt(last)) {
        const e = r.end
        const gone =
          e !== null &&
          e.height <= last &&
          (e.reason !== 'EXPIRED' ||
            (e.swept !== null && e.swept <= last) ||
            r.states.last.onboarding_state === 'PENDING')
        expect({ id: r.id, exported: exported.has(r.id) }).toEqual({ id: r.id, exported: !gone })
      }
      for (const id of exported.keys()) expect({ id, row: w.ac.has(id) }).toEqual({ id, row: true })
    })

    it('the stored fields of every exported accreditation equal the model state at the end of the first segment', () => {
      for (const e of exp.ac?.accreditations ?? []) {
        const r = w.ac.get(String(e.id))
        expect(r).toBeDefined()
        if (!r) continue
        const st = r.states.at(last) as AcState
        const want: AcState = {
          id: String(e.id),
          schema_id: String(e.schema_id),
          role: String(e.role),
          vs_id: String(e.vs_id),
          created: genTime(e.created) as string,
          effective_from: genTime(e.effective_from),
          effective_until: genTime(e.effective_until),
          validation_fees: String(e.validation_fees),
          issuance_fees: String(e.issuance_fees),
          verification_fees: String(e.verification_fees),
          validator_accreditation_id:
            String(e.validator_accreditation_id) === '0' ? null : String(e.validator_accreditation_id),
          onboarding_state: e.onboarding_state,
          onboarding_exp: genTime(e.onboarding_exp),
          onboarding_last_state_change: genTime(e.onboarding_last_state_change) as string,
          onboarding_fees: String(e.onboarding_fees),
          onboarding_deposit: String(e.onboarding_deposit),
          onboarding_funding_account: String(e.onboarding_funding_account ?? ''),
          onboarding_summary_digest: String(e.onboarding_summary_digest ?? ''),
          issuance_fee_discount: String(e.issuance_fee_discount),
          verification_fee_discount: String(e.verification_fee_discount),
          vua_reward_rate: e.vua_reward_rate ?? null,
        }
        expect({ id: want.id, st }).toEqual({ id: want.id, st: want })
      }
    })

    it('the live participation deposits at the end of the first segment are the exported ones, ids and ledger included', () => {
      const exported = new Map<string, any>(
        (exp.td?.participation_trust_deposits ?? []).map((e: any) => [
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

    it('the root lists of the schemas at the end of the first segment are the exported ones', () => {
      for (const s of exp.cs?.credential_schemas ?? []) {
        expect({ s: s.id, roots: w.rootsOf(String(s.id), last) }).toEqual({
          s: s.id,
          roots: (s.root_accreditation_ids ?? []).map(String),
        })
      }
    })

    it('next_accreditation_id is above every id the model holds', () => {
      const next = Number(exp.ac?.next_accreditation_id ?? 1)
      for (const r of w.acAt(last)) expect(Number(r.id)).toBeLessThan(next)
    })
  }
})

describe('oracle of the rules, by hand from the spec', () => {
  const T = parseNs('2026-12-15T12:00:00Z')

  it('rule 1: an entry is due when its end is at or before the block time', () => {
    expect(parseNs('2026-12-15T12:00:00Z') <= T).toBe(true)
    expect(parseNs('2026-12-15T12:00:01Z') <= T).toBe(false)
  })

  it('the model counts whole seconds: the node stores Unix seconds', () => {
    expect((T / NS) * NS).toBe(T)
    expect(same({ a: 1n }, { a: 1n })).toBe(true)
  })

  it('the model reads the proposal message and the event attributes alike', () => {
    expect(jattr({ attrs: { x: '{"a":1}' } } as any, 'x')).toEqual({ a: 1 })
  })
})
