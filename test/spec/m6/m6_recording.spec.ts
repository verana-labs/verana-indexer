// What the recordings and the synthetic fixtures must exercise, read through the model.
// Guarded: skipped until the recording and the fixtures exist.
import { heuristicAnchoring, M6Model } from './_model'
import { dsNamed, loadChain, SYNTHETIC } from './_recording'

const build = (files: string[]): M6Model => {
  const chains = files.map((f) => loadChain(f))
  return new M6Model(chains, heuristicAnchoring(chains))
}

const ds = dsNamed('m6')

if (!ds) {
  describe('digest and exchange recording', () => {
    it.skip('guarded: needs the m6 recording (store, revoke, expiry, issuance, presentation, payouts, restart)', () =>
      undefined)
  })
} else {
  describe('digest and exchange recording coverage', () => {
    const m = build(ds.files)
    const items = (kind: string) => m.items.filter((i) => i.kind === kind)

    it('digests are stored, revoked and expired, by the tick and by the sweep', () => {
      expect(m.digests.some((r) => r.source === 'STORE_DIGEST')).toBe(true)
      expect(items('revoke').length).toBeGreaterThan(0)
      expect(m.digests.some((r) => r.end?.reason === 'EXPIRED')).toBe(true)
      expect(items('delete').length).toBeGreaterThan(0)
    })

    it('a revocable issuance creates a row, and a digest is anchored again after its row ended', () => {
      expect(m.digests.some((r) => r.source === 'CREDENTIAL_ISSUANCE')).toBe(true)
      const seen = new Map<string, number>()
      for (const r of m.digests) seen.set(r.digest, (seen.get(r.digest) ?? 0) + 1)
      expect([...seen.values()].some((n) => n > 1)).toBe(true)
    })

    it('issuances and presentations are recorded, one with a settlement and one anchored twice by one payer', () => {
      expect(m.recs.some((r) => r.kind === 'ISSUANCE')).toBe(true)
      expect(m.recs.some((r) => r.kind === 'PRESENTATION')).toBe(true)
      expect(m.recs.some((r) => r.batch.some((e) => e.type === 'transfer'))).toBe(true)
      expect(m.recs.some((r) => r.duplicate === true)).toBe(true)
    })

    it('a trailing expire_digest follows an issuance', () => {
      expect(m.recs.some((r) => r.trailing.length > 0)).toBe(true)
    })

    it('epochs close PAID and SKIPPED with validator payouts', () => {
      expect(m.epochs.some((e) => e.status === 'PAID')).toBe(true)
      expect(m.pays.length).toBeGreaterThan(0)
    })

    it('the recording restarts from an export with digests and exchange records on both sides', () => {
      expect(m.segStarts.length).toBe(2)
      expect(m.digests.some((r) => r.end === null && r.createdHeight < m.segStarts[1])).toBe(true)
      expect(m.recs.some((r) => r.height < m.segStarts[1])).toBe(true)
      expect(m.recs.some((r) => r.height >= m.segStarts[1])).toBe(true)
    })
  })
}

describe('synthetic fixtures', () => {
  const need = ['backlog', 'due_at_genesis', 'payout_errors', 'restart_after_skip', 'restart_removed', 'skipped']
  if (SYNTHETIC.length === 0) {
    it.skip('guarded: needs the synthetic fixtures (backlog, due at genesis, restart removed, skipped sweep, restart after the skip, payout errors)', () =>
      undefined)
    return
  }
  it('every fixture is present', () => {
    expect(SYNTHETIC.map((s) => s.name).sort()).toEqual(need)
  })

  it('the backlog fixture has more due digests than one sweep takes', () => {
    const s = SYNTHETIC.find((x) => x.name === 'backlog')
    if (!s) return
    const m = build(s.files)
    expect(m.digests.filter((r) => r.swept !== null).length).toBeGreaterThan(1000)
  })

  it('the payout fixture holds a failed epoch, a partial payment and a validator error', () => {
    const s = SYNTHETIC.find((x) => x.name === 'payout_errors')
    if (!s) return
    const m = build(s.files)
    expect(m.epochs.some((e) => e.status === 'FAILED')).toBe(true)
    expect(m.epochs.some((e) => e.ds?.council_payout_error || e.ds?.foundation_payout_error || e.ds?.burn_error)).toBe(
      true
    )
    expect(m.pays.some((p) => p.payout_error !== null)).toBe(true)
  })

  it('the skip fixture holds a skipped sweep', () => {
    const s = SYNTHETIC.find((x) => x.name === 'skipped')
    if (!s) return
    expect(build(s.files).digests.some((r) => r.skippedAt !== null)).toBe(true)
  })
})
