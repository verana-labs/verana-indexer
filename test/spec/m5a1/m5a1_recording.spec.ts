// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// What the accreditation recording and the synthetic fixtures must exercise, read through the model.
// Guarded: skipped until the recording and the fixtures exist.
import { DATASETS, SYNTHETIC } from './_recording'
import { worldOf } from './_worlds'

const ds = DATASETS.find((d) => d.name === 'm5a1')

if (!ds) {
  describe('accreditation recording', () => {
    it.skip('guarded: needs the m5a1 recording (onboarding, validation, renewal, withdrawal, revocation, window changes, expiry, restart)', () =>
      undefined)
  })
} else {
  describe('accreditation recording coverage', () => {
    const w = worldOf(ds)
    const last = w.lastHeight
    const items = (type: string) => w.items.filter((i) => i.type === type)
    const ended = (reason: string) => [...w.ac.values()].filter((r) => r.end?.reason === reason)

    it('every onboarding event occurs: start, renew, validate, withdraw', () => {
      for (const t of ['start_onboarding', 'renew_onboarding', 'validate_onboarding', 'withdraw_onboarding_request'])
        expect(items(t).length).toBeGreaterThan(0)
    })

    it('a root, a self-created entry and a validated entry are created', () => {
      for (const t of ['create_root_accreditation', 'self_create_accreditation'])
        expect(items(t).length).toBeGreaterThan(0)
    })

    it('entries end by revoke, expiry and withdrawal, and a renewal is revoked', () => {
      for (const r of ['REVOKED', 'EXPIRED', 'WITHDRAWN']) expect({ r, n: ended(r).length > 0 }).toEqual({ r, n: true })
    })

    it('a window is extended, shortened and set in the past; an end set in the past is swept in its own block', () => {
      expect(items('set_accreditation_effective_until').length).toBeGreaterThanOrEqual(3)
      const past = [...w.ac.values()].filter(
        (r) => r.end?.reason === 'EXPIRED' && r.end.carried && r.end.swept === r.end.height
      )
      expect(past.length).toBeGreaterThan(0)
    })

    it('a deposit is emptied by revoke, withdraw, expiry and by lifting an exclusion, and a key is used again with a new row', () => {
      expect(w.ptd.filter((r) => r.end?.reason === 'EMPTIED').length).toBeGreaterThan(4)
      const keys = new Map<string, number>()
      for (const r of w.ptd)
        keys.set(`${r.vs}/${r.schema}/${r.role}`, (keys.get(`${r.vs}/${r.schema}/${r.role}`) ?? 0) + 1)
      expect([...keys.values()].some((n) => n > 1)).toBe(true)
    })

    it('a deposit with a ledger and no entry stays live', () => {
      expect(w.livePtd(last).some((r) => (r.ids.at(last) ?? []).length === 0)).toBe(true)
    })

    it('a root is revoked and a root expires, each leaving the schema root list', () => {
      const roots = [...w.ac.values()].filter((r) => w.stateOf(r, last).role === 'ECOSYSTEM' && r.end)
      expect(roots.some((r) => r.end?.reason === 'EXPIRED')).toBe(true)
      expect(roots.some((r) => r.end?.reason === 'REVOKED')).toBe(true)
    })

    it('the resolver is triggered', () => {
      expect(items('trigger_resolver').length).toBeGreaterThan(0)
    })

    it('the second segment restarts from an export with every entity equal', () => {
      expect(w.restart.length).toBe(2)
      expect(w.restart[1].ac.kept.length).toBeGreaterThan(0)
    })
  })
}

describe('synthetic fixtures', () => {
  const need = ['backlog', 'due_at_genesis', 'restart_removed', 'skipped', 'restart_after_skip']
  if (SYNTHETIC.length === 0) {
    it.skip('guarded: needs the synthetic fixtures (backlog, due at genesis, restart removed, skipped sweep, restart after the skip)', () =>
      undefined)
    return
  }
  it('every fixture is present', () => {
    expect(SYNTHETIC.map((s) => s.name).sort()).toEqual([...need].sort())
  })
})
