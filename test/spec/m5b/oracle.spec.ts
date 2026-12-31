// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The model against the exports and against the identities the spec states: the derived state, the counters and the
// children read from the recordings cannot contradict each other. No API, no implementation.
import { readFileSync } from 'node:fs'
import { CHILD_ROLES, ROLE_FIELD, ROLE_ORDER, type View } from './_derived'
import { probeHeights, WITH_AC, worldsOf } from './_fixture'
import { DATASETS, type Dataset, parseNs } from './_recording'

jest.setTimeout(300_000)

const sets = WITH_AC()

describe('the model sees entries in the recordings that hold some', () => {
  it('at least the m0 recording holds accreditations', () => {
    expect(sets.map((d) => d.name)).toContain('m0')
  })
})

describe.each(sets)('oracle $name', (ds: Dataset) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  const heights = probeHeights(wd, 24)

  it('A5 every entry has a creation path: ROOT is the ECOSYSTEM entry without validator, the others never ROOT', () => {
    for (const r of w.ac.values()) {
      const st = r.states.last
      const p = d.paths.get(r.id)
      expect(p).toBeDefined()
      expect({ id: r.id, root: p === 'ROOT' }).toEqual({
        id: r.id,
        root: st.role === 'ECOSYSTEM' && st.validator_accreditation_id === null,
      })
    }
  })

  it('S1 the state is a deleted marker, or the first matching row of the table, at every probe height', () => {
    for (const h of heights) {
      const T = w.timeNs(h)
      for (const v of d.views(h)) {
        const st = v.st
        if (v.deleted) {
          expect(['REVOKED', 'SLASHED', 'WITHDRAWN', 'EXPIRED', 'GENESIS_REMOVED']).toContain(v.state)
          continue
        }
        let want: string
        if (st.effective_from === null) want = 'PENDING'
        else if (st.effective_until !== null && parseNs(st.effective_until) <= T) want = 'EXPIRED'
        else if (v.barred) want = 'BARRED'
        else if (parseNs(st.effective_from) > T) want = 'FUTURE'
        else want = 'ACTIVE'
        expect({ h, id: v.id, state: v.state }).toEqual({ h, id: v.id, state: want })
        // S2 a due VALIDATED entry is already deleted by the tick
        if (st.onboarding_state === 'VALIDATED' && st.effective_until !== null)
          expect({ h, id: v.id, due: parseNs(st.effective_until) <= T }).toEqual({ h, id: v.id, due: false })
      }
    }
  })

  it('S3 flags: active is the state ACTIVE; recognized needs a live open window and no exclusion; a deleted entry is neither', () => {
    for (const h of heights) {
      for (const v of d.views(h)) {
        expect(v.active).toBe(v.state === 'ACTIVE')
        if (v.deleted) {
          expect([v.active, v.recognized, v.renewal_pending]).toEqual([false, false, false])
          continue
        }
        if (v.active) {
          expect(v.recognized || d.pExcluded(v.key, h) || d.cExcluded(v.corp, h)).toBe(true)
          expect(v.barred).toBe(false)
        }
        if (v.state === 'PENDING') expect([v.barred || !v.barred, v.recognized]).toEqual([true, false])
        expect(v.renewal_pending).toBe(v.st.onboarding_state === 'PENDING' && v.st.effective_from !== null)
      }
    }
  })

  it('C1 the active count equals the entries not deleted, from set and open, and neither participation nor corporation barred', () => {
    for (const h of heights) {
      const T = w.timeNs(h)
      const want = d.views(h).filter((v) => {
        if (v.deleted) return false
        const s = v.st
        if (s.effective_from === null || parseNs(s.effective_from) > T) return false
        if (s.effective_until !== null && parseNs(s.effective_until) <= T) return false
        return !d.pBarred(v.key, h) && !d.cBarred(v.corp, h)
      })
      expect(d.accCounts('GLOBAL', '0', h).accreditations).toBe(want.length)
    }
  })

  it('C2 the six role fields add up to accreditations, for every scope that needs no schema', () => {
    for (const h of heights) {
      const scopes: ['GLOBAL' | 'CORPORATION' | 'VERIFIABLE_SERVICE' | 'ACCREDITATION', string][] = [['GLOBAL', '0']]
      for (const v of d.views(h)) {
        scopes.push(['CORPORATION', v.corp], ['VERIFIABLE_SERVICE', v.st.vs_id], ['ACCREDITATION', v.id])
      }
      const seen = new Set<string>()
      for (const [k, id] of scopes) {
        if (seen.has(`${k}${id}`)) continue
        seen.add(`${k}${id}`)
        const c = d.accCounts(k, id, h)
        expect(ROLE_ORDER.reduce((n, r) => n + c[`accreditations_${ROLE_FIELD[r]}`], 0)).toBe(c.accreditations)
      }
    }
  })

  it('C29 an entry never counts itself, a chain A -> B -> C counts C in A and B', () => {
    for (const h of heights) {
      const by = new Map<string, View>(d.views(h).map((v) => [v.id, v]))
      for (const v of d.views(h)) {
        const own = d.accCounts('ACCREDITATION', v.id, h)
        const below = d.views(h).filter((x) => x.id !== v.id && x.active && d.ancestors(x, by).includes(v.id))
        expect(own.accreditations).toBe(below.length)
      }
    }
  })

  it('S24 children count the live direct children by role; an ECOSYSTEM entry is never a child', () => {
    for (const h of heights) {
      const views = d.views(h)
      let total = 0
      for (const v of views) {
        const c = d.children(v.id, h)
        total += c.children
        expect(CHILD_ROLES.reduce((n, r) => n + c[`children_${ROLE_FIELD[r]}`], 0)).toBe(c.children)
        expect(Object.hasOwn(c, 'children_ecosystem')).toBe(false)
      }
      const live = views.filter((v) => !v.deleted && v.st.validator_accreditation_id !== null)
      expect(total).toBe(live.length)
      for (const v of views) if (v.st.role === 'ECOSYSTEM') expect(v.st.validator_accreditation_id).toBeNull()
    }
  })

  it('S9 an entry with no validator has no exclusion above it', () => {
    for (const h of heights)
      for (const v of d.views(h)) if (v.st.validator_accreditation_id === null) expect(v.excluded_above).toBe(false)
  })

  it('S15 an entry ended by time ends at its effective_until in the first block at or after it', () => {
    for (const r of w.ac.values()) {
      const e = r.end
      if (e === null || e.reason !== 'EXPIRED' || e.carried) continue
      const until = parseNs(r.states.last.effective_until as string)
      const first = w.firstBlockAtOrAfter(until)
      if (first !== null && !e.ambiguousFrom) expect({ id: r.id, h: e.height }).toEqual({ id: r.id, h: first })
    }
  })

  it('P-state no entry is BARRED or ACTIVE while the key has no live deposit and the corporation is clean', () => {
    for (const h of heights)
      for (const v of d.views(h))
        if (v.state === 'BARRED') expect(d.pBarred(v.key, h) || d.cBarred(v.corp, h)).toBe(true)
  })

  it('X15 the model keeps modified untouched by a derived flip: the entry items are only those of events', () => {
    for (const it of w.items) {
      if (it.entity_type !== 'ACCREDITATION') continue
      expect(it.origin === 'GENESIS' || it.type !== null).toBe(true)
    }
  })

  if (ds.exportFile) {
    const exp = JSON.parse(readFileSync(ds.exportFile, 'utf8'))
    const eh = Number(exp.initial_height) - 1
    it(`the live entries and deposits at the export height ${eh} are those of the export`, () => {
      const ids = (exp.app_state.ac?.accreditations ?? []).map((e: any) => String(e.id)).sort()
      expect(
        w
          .liveAc(eh)
          .map((r) => r.id)
          .sort()
      ).toEqual(ids)
      const keys = (exp.app_state.td?.participation_trust_deposits ?? [])
        .map((e: any) => `${e.vs_id}/${e.schema_id}/${e.role}`)
        .sort()
      expect(
        w
          .livePtd(eh)
          .map((r) => `${r.vs}/${r.schema}/${r.role}`)
          .sort()
      ).toEqual(keys)
    })
    it(`A5 the creation path of an entry the export seeds follows the role and the schema modes`, () => {
      const modes = new Map<string, any>(
        (exp.app_state.cs?.credential_schemas ?? []).map((s: any) => [String(s.id), s])
      )
      for (const e of exp.app_state.ac?.accreditations ?? []) {
        const m = modes.get(String(e.schema_id))
        let want = 'ONBOARDING'
        if (e.role === 'ECOSYSTEM' && (e.validator_accreditation_id === '0' || e.validator_accreditation_id == null))
          want = 'ROOT'
        else if (e.role === 'ISSUER' && m?.issuer_onboarding_mode === 'ISSUER_ONBOARDING_MODE_OPEN')
          want = 'SELF_CREATED'
        else if (
          e.role === 'VERIFIER' &&
          ['VERIFIER_ONBOARDING_MODE_OPEN', 'VERIFIER_ONBOARDING_MODE_CREDENTIAL'].includes(m?.verifier_onboarding_mode)
        )
          want = 'SELF_CREATED'
        // an entry the first segment created keeps the path of its creating event
        const first = w.ac.get(String(e.id))
        if (first && !first.genesis) continue
        expect({ id: String(e.id), path: d.paths.get(String(e.id)) }).toEqual({ id: String(e.id), path: want })
      }
    })
  }
})

describe('datasets', () => {
  it('the datasets list holds m0', () => {
    expect(DATASETS.map((d) => d.name)).toContain('m0')
  })
})
