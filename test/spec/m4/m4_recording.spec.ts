// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// What the delegation recording must exercise, and the scenario heights read through the API. Guarded: skipped until the recording exists.
import { alive, close, expectOk, type Fx, getAt, open } from './_fixture'
import { DATASETS, parseNs } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

const ds = DATASETS.find((d) => d.name === 'm4')

if (!ds) {
  describe('delegation recording', () => {
    it.skip('guarded: needs the delegation recording (revoke, expiry, raise, sponsor_cleared, sponsor_could_not_pay, unpaid sponsored fee, exhaustion, prune, restart)', () =>
      undefined)
  })
} else {
  describe('delegation recording coverage', () => {
    const w = worldOf(ds)
    const last = w.lastHeight
    const lastNs = w.timeNs(last)
    const items = (type: string) => w.items.filter((i) => i.type === type)

    it('an authorization is revoked, and one is replaced keeping its accepted version', () => {
      expect(w.da.filter((r) => r.del?.reason === 'REVOKED').length).toBeGreaterThan(0)
      const carried = (r: (typeof w.da)[number]) =>
        w.da.some(
          (n) =>
            n !== r &&
            n.corporation_id === r.corporation_id &&
            n.delegate === r.delegate &&
            n.granted_height === r.del?.height &&
            (n.accepted.at(n.granted_height) ?? 0) === r.accepted.last
        )
      expect(w.da.some((r) => r.del?.reason === 'REPLACED' && r.accepted.last > 0 && carried(r))).toBe(true)
    })

    it('an authorization accepts the CGF, and one with a period exists', () => {
      expect(items('accept_corporation_governance_framework').length).toBeGreaterThan(0)
      expect(w.da.some((r) => r.period !== null)).toBe(true)
    })

    it('an authorization with no period is expired at the end, and one expires inside the recording', () => {
      const exp = w.da.filter((r) => r.period === null && r.expiration !== null && w.liveAt(r.del, last))
      expect(exp.some((r) => parseNs(r.expiration as string) <= lastNs)).toBe(true)
      expect(exp.some((r) => parseNs(r.expiration as string) > w.timeNs(r.granted_height))).toBe(true)
    })

    it('fee grants of the three kinds exist, a delegate grant and a sponsorship grant are revoked', () => {
      for (const k of ['DELEGATE', 'VS_ACCOUNT', 'SPONSORSHIP']) expect(w.fg.some((r) => r.kind === k)).toBe(true)
      expect(w.fg.some((r) => r.kind === 'DELEGATE' && r.del?.reason === 'REVOKED')).toBe(true)
      expect(w.fg.some((r) => r.kind === 'SPONSORSHIP' && r.del?.reason === 'REVOKED')).toBe(true)
    })

    it('a fee grant with a period and one with an expiration and no period exist', () => {
      expect(w.fg.some((r) => r.terms.last.period !== null)).toBe(true)
      expect(w.fg.some((r) => r.terms.last.period === null && r.terms.last.expiration !== null)).toBe(true)
    })

    it('a fee grant with an expiration and no period is pruned: live, expired, allowance absent at the end', () => {
      expect(
        w.fg.some(
          (r) =>
            w.liveAt(r.del, last) &&
            r.terms.last.period === null &&
            r.terms.last.expiration !== null &&
            parseNs(r.terms.last.expiration) <= lastNs &&
            !w.allowancePresent(r, last)
        )
      ).toBe(true)
    })

    it('an allowance is exhausted: a live grant with no period whose slot is empty before its expiration', () => {
      expect(
        w.fg.some(
          (r) =>
            w.liveAt(r.del, last) &&
            r.terms.last.period === null &&
            (r.terms.last.expiration === null || parseNs(r.terms.last.expiration) > lastNs) &&
            !w.allowancePresent(r, last)
        )
      ).toBe(true)
    })

    it('an own MsgGrantAllowance leaves a slot with no fee grant row', () => {
      const slots = new Set(w.fg.map((r) => w.slotKey(w.policyOf(r.grantor) as string, r.grantee)))
      expect([...w.slots.keys()].some((k) => !slots.has(k))).toBe(true)
    })

    it('a sponsorship is created, raised and revoked, and one has a period', () => {
      expect(w.sp.length).toBeGreaterThan(1)
      expect(w.sp.some((r) => r.raised.last !== null)).toBe(true)
      expect(w.sp.some((r) => r.del?.reason === 'REVOKED')).toBe(true)
      expect(w.sp.some((r) => r.terms.last.period !== null)).toBe(true)
    })

    it('a sponsorship with an expiration and no period is expired, so live and not active', () => {
      expect(
        w.sp.some(
          (r) =>
            w.liveAt(r.del, last) &&
            r.terms.last.period === null &&
            r.terms.last.expiration !== null &&
            parseNs(r.terms.last.expiration) <= lastNs
        )
      ).toBe(true)
    })

    it('set_sponsor and a sponsor-clearing revoke_sponsorship are items of the corporation', () => {
      expect(items('set_sponsor').length).toBeGreaterThan(0)
      expect(w.items.some((i) => i.type === 'revoke_sponsorship' && i.entity_type === 'CORPORATION')).toBe(true)
    })

    it('a sponsor could not pay: a sponsor failure with a message type', () => {
      expect(w.sf.length).toBeGreaterThan(0)
    })

    it('fee payments: a failed one, a sponsored one the sponsor paid, one it did not pay, and a failed sponsored one', () => {
      expect(w.fp.some((r) => r.failed)).toBe(true)
      expect(w.fp.some((r) => r.sponsor_corporation_id !== null && r.sponsor_paid)).toBe(true)
      expect(w.fp.some((r) => r.sponsor_corporation_id !== null && !r.sponsor_paid)).toBe(true)
      expect(w.fp.some((r) => r.failed && r.sponsor_corporation_id !== null)).toBe(true)
      expect(w.fp.some((r) => r.payer_corporation_id !== null)).toBe(true)
    })

    it('the restart changes none of the rows of the export (the edited genesis files cover added and removed rows)', () => {
      expect(w.restart.length).toBeGreaterThan(1)
      expect(
        w.restart
          .filter((r) => r.height !== w.firstHeight)
          .every((r) => r.added.length + r.removed.length + r.different.length === 0)
      ).toBe(true)
    })
  })

  describe('delegation recording scenarios through the API', () => {
    const w = worldOf(ds)
    let fx: Fx

    beforeAll(async () => {
      fx = await open(ds, 'rec')
      await alive(fx, '/v5/delegation/delegate-authorizations')
    }, 600_000)
    afterAll(() => close(fx))

    const firstAtOrAfter = (ns: bigint): number | null => {
      for (let h = w.firstHeight; h <= w.lastHeight; h++) if (w.timeNs(h) >= ns) return h
      return null
    }

    it('a revoked authorization is live at the block before and deleted REVOKED at the block of the revoke', async () => {
      for (const r of w.da.filter((x) => x.del?.reason === 'REVOKED').slice(0, 6)) {
        const d = r.del as NonNullable<typeof r.del>
        const q = `corporation_id=${r.corporation_id}&delegate=${r.delegate}`
        const before = expectOk(
          await getAt(fx, `/v5/delegation/delegate-authorization?${q}`, d.height - 1)
        ).delegate_authorization
        const after = expectOk(
          await getAt(fx, `/v5/delegation/delegate-authorization?${q}`, d.height)
        ).delegate_authorization
        expect(before.deleted).toBe(false)
        expect(after.deleted).toBe(true)
        expect(after.end_reason).toBe('REVOKED')
        expect(after.deleted_height).toBe(String(d.height))
        expect(after.deleted_tx_hash).toBe(d.tx_hash)
        expect(after.id).toBe(before.id)
      }
    })

    it('an authorization with no period turns expired at the first block at or after its expiration', async () => {
      for (const r of w.da
        .filter((x) => x.period === null && x.expiration !== null && w.liveAt(x.del, w.lastHeight))
        .slice(0, 6)) {
        const edge = firstAtOrAfter(parseNs(r.expiration as string))
        if (edge === null || edge <= r.granted_height) continue
        const q = `corporation_id=${r.corporation_id}&delegate=${r.delegate}`
        expect(
          expectOk(await getAt(fx, `/v5/delegation/delegate-authorization?${q}`, edge - 1)).delegate_authorization
            .expired
        ).toBe(false)
        const at = expectOk(await getAt(fx, `/v5/delegation/delegate-authorization?${q}`, edge)).delegate_authorization
        expect(at.expired).toBe(true)
        expect(at.delegate_status).toBe('EXPIRED')
        expect(at.deleted).toBe(false)
      }
    })

    it('a sponsored fee the sponsor did not pay is a row with sponsor_paid false, found by sponsor_corporation_id', async () => {
      const row = w.fp.find((r) => r.sponsor_corporation_id !== null && !r.sponsor_paid)
      if (!row) return
      const rows = expectOk(
        await getAt(fx, `/v5/delegation/fee-payments?sponsor_corporation_id=${row.sponsor_corporation_id}&limit=1024`)
      ).fee_payments
      expect(rows.some((r: any) => r.tx_hash === row.tx_hash && r.sponsor_paid === false)).toBe(true)
    })

    it('the sponsor failure is a row of the list and an event of the sponsored corporation', async () => {
      const sf = w.sf[0]
      if (!sf) return
      const rows = expectOk(
        await getAt(fx, `/v5/delegation/sponsor-failures?sponsored_corporation_id=${sf.sponsored}&limit=1024`)
      ).sponsor_failures
      expect(rows.some((r: any) => r.tx_hash === sf.tx_hash && r.msg_type === sf.msg_type)).toBe(true)
    })
  })
}
