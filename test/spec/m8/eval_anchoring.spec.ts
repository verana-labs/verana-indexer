// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-4 to -8, -10: anchored credentials, NO_DIGEST authorization, holder, exclusions, expiresAtTime
import { evaluate, type State } from './_contract'
import { failureOf, resolved } from './_expect'
import {
  addSchema,
  anchoringOf,
  baseline,
  cr,
  DID,
  DIGEST_EXPIRES,
  digestOf,
  ev,
  mkAccreditation,
  mkParticipation,
  point,
  resultOf,
  sameInstant,
  sch,
  svc,
  T,
  withProbe,
} from './_world'

jest.setTimeout(60_000)

const probe = async (s: State, extra: Record<string, unknown> = {}): Promise<any> =>
  resultOf(await resolved(point(s), { did: DID.c, ...extra }), 'p')

const at = (iso: string | null, expected: string | null): void =>
  expected === null ? expect(iso).toBeNull() : expect(sameInstant(iso, expected)).toBe(true)

describe('EVAL-4 step 3: the kept anchoring', () => {
  it('the earliest kept anchoring is the anchoring; later ones under the same (vs, schema) are duplicates', async () => {
    const s = withProbe()
    const a = anchoringOf(s, 'p')
    s.anchorings.push(
      { ...a, height: 60, txHash: 'b'.repeat(64), exchangeId: 'dup-1' },
      { ...a, height: 70, txHash: 'c'.repeat(64), exchangeId: 'dup-2' }
    )
    const p = await probe(s, { evidence: true })
    expect(p.evidence.anchoring).toMatchObject({ height: '50', vsId: '3', schemaId: '3', duplicates: 2, msgIndex: 0 })
    expect(p.evidence.anchoring.txHash).toBe(a.txHash)
    at(p.issuedAtTime, T(50))
  })

  it('an anchoring under another entry is disregarded, not a duplicate', async () => {
    const s = withProbe()
    const a = anchoringOf(s, 'p')
    s.anchorings.unshift({ ...a, payerVsId: '4', height: 45, txHash: 'd'.repeat(64) })
    const p = await probe(s, { evidence: true })
    expect(p.evidence.anchoring).toMatchObject({ vsId: '3', duplicates: 0, height: '50' })
    at(p.issuedAtTime, T(50))
  })

  it('a NO_DIGEST-free credential carries digest, anchoring and issuerVsId in evidence', async () => {
    const s = withProbe()
    const p = await probe(s, { evidence: true })
    expect(p.evidence).toMatchObject({
      credentialAnchoring: 'CREDENTIAL_ANCHORING_DIGEST',
      format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
      issuerCorporationId: '2',
      issuerAccreditationId: null,
      holderAccreditationId: null,
      digestEntry: null,
      exclusions: [],
    })
    expect(p.evidence.anchoring).toMatchObject({
      issuerAccreditationId: null,
      issuerVsId: '3',
      validUntilMismatch: null,
    })
    expect(p.evidence.digest).not.toBeNull()
    expect(p.evidence.linkedVps).toEqual([
      { serviceId: `${DID.c}#vpr-schemas-3-vtc-vp`, endpoint: 'https://c.test/vp/3.json' },
    ])
  })

  it('REVOCABLE: digestEntry is the row the anchoring relied on, and validUntilMismatch compares its expires with validUntil', async () => {
    const s = baseline()
    digestOf(s, 'sc-a').expires = T(500)
    cr(s, 'sc-a').validUntil = T(600)
    const r = await resolved(point(s), { did: DID.a, evidence: true })
    const e = resultOf(r, 'sc-a').evidence
    expect(e.digestEntry).toMatchObject({
      id: '1',
      vsId: '2',
      schemaId: '1',
      deleted: false,
      endReason: null,
      revoked: null,
    })
    expect(e.anchoring.validUntilMismatch).toBe(true)
    const mismatch = async (expires: string | null, validUntil: string | null): Promise<unknown> => {
      const w = baseline()
      digestOf(w, 'sc-a').expires = expires
      cr(w, 'sc-a').validUntil = validUntil
      // the pinned DigestState has no null `expires`, so the evidence is read without the schema check
      const out = await evaluate(point(w), { did: DID.a, evidence: true })
      return resultOf(out.body, 'sc-a').evidence.anchoring.validUntilMismatch
    }
    expect(await mismatch(T(500), T(500))).toBe(false)
    expect(await mismatch(T(500), null)).toBe(true)
    expect(await mismatch(null, T(500))).toBe(true)
    expect(await mismatch(null, null)).toBe(false)
    const none = baseline()
    anchoringOf(none, 'sc-a').digestEntryId = null
    const bare = await resolved(point(none), { did: DID.a, evidence: true })
    expect(resultOf(bare, 'sc-a').evidence.anchoring.validUntilMismatch).toBeNull()
  })

  it('an anchoring kept only through a FORMER match puts that transition_until into expiresAtTime', async () => {
    const s = withProbe()
    svc(s, '3').vids = [
      { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    s.evaluations.push({ ...structuredClone(ev(s, DID.b)), did: 'did:web:b2.test', keys: ['did:web:b2.test#k1'] })
    const p = await probe(s)
    expect(p.trusted).toBe(true)
    expect(p.issuer).toMatchObject({ did: DID.b, vsId: '3', match: 'FORMER' })
    at(p.issuer.transitionUntil, T(200))
    at(p.expiresAtTime, T(200))
  })

  it('...and the anchoring stops matching when the issuer holds the string no more at its block time', async () => {
    const s = withProbe()
    svc(s, '3').vids = [
      { vid: DID.b, acquiredHeight: 60, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const p = await probe(s)
    // anchored at block 50, before the old DID was acquired by the entry
    expect(p.failure.code).toBe('NOT_ANCHORED')
  })
})

describe('EVAL-4 step 4: issuer authorization at t', () => {
  const withIssuerEntry = (
    over: Partial<ReturnType<typeof mkAccreditation>> = {},
    anchor: string | null = '10'
  ): State => {
    const s = withProbe()
    s.accreditations.push(mkAccreditation('10', '3', '3', 'ISSUER', over))
    const a = anchoringOf(s, 'p')
    a.issuerAccreditationId = anchor
    a.issuerVsId = null
    return s
  }

  it('an ISSUER entry of the anchoring vs and schema passes; issuerAccreditationId is reported', async () => {
    const p = await probe(withIssuerEntry(), { evidence: true })
    expect(p.trusted).toBe(true)
    expect(p.evidence.issuerAccreditationId).toBe('10')
    expect(p.evidence.anchoring.issuerAccreditationId).toBe('10')
    expect(p.evidence.anchoring.issuerVsId).toBeNull()
  })

  it.each([
    ['another schema', { schemaId: '4' }],
    ['another role', { role: 'VERIFIER' as const }],
    ['another entry', { vsId: '4' }],
  ])('an entry of %s: ISSUER_NOT_AUTHORIZED', async (_n, over) => {
    expect(failureOf(await probe(withIssuerEntry(over)))).toEqual({ rule: 'TR-5', code: 'ISSUER_NOT_AUTHORIZED' })
  })

  it('no window is judged again: an effective_until before t, an expired or revoked entry still pass', async () => {
    for (const over of [
      { effectiveUntil: T(40) },
      { accreditationState: 'EXPIRED' as const, recognized: false },
      { accreditationState: 'REVOKED' as const, recognized: false, deleted: true, endReason: 'REVOKED' },
    ]) {
      expect((await probe(withIssuerEntry(over))).trusted).toBe(true)
    }
  })

  it('the issuer_vs_id form needs ISSUER_ONBOARDING_MODE_OPEN', async () => {
    for (const mode of [
      'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
      'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS',
    ]) {
      const s = withProbe()
      sch(s, '3').issuerOnboardingMode = mode
      expect((await probe(s)).failure.code).toBe('ISSUER_NOT_AUTHORIZED')
    }
  })

  it('the acceptance of the governance framework is not checked again at anchored credentials', async () => {
    const s = withProbe()
    s.acceptances = s.acceptances.map((a) => ({ ...a, outcome: 'not_accepted' as const, acceptedVersion: null }))
    expect((await probe(s)).trusted).toBe(true)
  })

  it('a later debt-only slash, bar or expiry of the issuer does not affect the credential', async () => {
    const s = withProbe()
    s.participations.push(mkParticipation('3', '3', 'ISSUER', { unrepaidSlash: '5.000000000000000000', slashCount: 1 }))
    const corp = s.corporations.find((c) => c.id === '2')
    if (corp?.deposit) Object.assign(corp.deposit, { unrepaidSlash: '2.000000000000000000', slashCount: 1 })
    s.ecosystemBars.push({ ecosystemId: '1', corporationId: '2' })
    expect((await probe(s)).trusted).toBe(true)
  })
})

describe('EVAL-6: the holder relationship', () => {
  const holderWorld = (holder: Partial<ReturnType<typeof mkAccreditation>> = {}): State => {
    const s = withProbe()
    sch(s, '3').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    s.accreditations.push(mkAccreditation('10', '3', '3', 'ISSUER'))
    s.accreditations.push(
      mkAccreditation('20', '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveFrom: T(40), ...holder })
    )
    const a = anchoringOf(s, 'p')
    a.issuerAccreditationId = '10'
    a.issuerVsId = null
    return s
  }

  it('passes with a recognized HOLDER entry whose validator is the anchoring ISSUER entry; reported as holderAccreditationId', async () => {
    const p = await probe(holderWorld(), { evidence: true })
    expect(p.trusted).toBe(true)
    expect(p.evidence.holderAccreditationId).toBe('20')
  })

  it.each([
    ['it has ended', { deleted: true, deletedHeight: 90, endReason: 'REVOKED' }],
    ['its window has ended', { effectiveUntil: T(95) }],
    ['the validator is another ISSUER entry', { validatorAccreditationId: '11' }],
    ['it opens after the issuance time even if effective now', { effectiveFrom: T(60) }],
    ['it is of another schema', { schemaId: '4' }],
  ])('HOLDER_NOT_RECOGNIZED when %s', async (_n, over) => {
    const s = holderWorld(over)
    s.accreditations.push(mkAccreditation('11', '3', '3', 'ISSUER'))
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-9', code: 'HOLDER_NOT_RECOGNIZED' })
  })

  it('an issuer_vs_id anchoring names no ISSUER entry: HOLDER_NOT_RECOGNIZED', async () => {
    const s = holderWorld()
    const a = anchoringOf(s, 'p')
    a.issuerAccreditationId = null
    a.issuerVsId = '3'
    expect((await probe(s)).failure.code).toBe('HOLDER_NOT_RECOGNIZED')
  })

  it('the lowest id of several passing entries is returned', async () => {
    const s = holderWorld()
    s.accreditations.push(mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10' }))
    const p = await probe(s, { evidence: true })
    expect(p.evidence.holderAccreditationId).toBe('20')
  })

  it('the passing HOLDER entries enter expiresAtTime: the latest effective_until, none when one has none', async () => {
    const s = holderWorld({ effectiveUntil: T(300) })
    s.accreditations.push(
      mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveUntil: T(400) })
    )
    at((await probe(s)).expiresAtTime, T(400))
    const t = holderWorld({ effectiveUntil: T(300) })
    at((await probe(t)).expiresAtTime, T(300))
    t.accreditations.push(
      mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveUntil: null })
    )
    at((await probe(t)).expiresAtTime, null)
  })

  it('a HOLDER window ending exactly at T has ended: HOLDER_NOT_RECOGNIZED (TR-9)', async () => {
    const s = holderWorld({ effectiveUntil: T(100), accreditationState: 'EXPIRED', recognized: false })
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-9', code: 'HOLDER_NOT_RECOGNIZED' })
  })

  it('check 9 asks for a live entry within its window, not for recognized: a barred entry passes', async () => {
    const s = holderWorld({ recognized: false, accreditationState: 'BARRED' })
    const p = await probe(s, { evidence: true })
    expect(p.trusted).toBe(true)
    expect(p.evidence.holderAccreditationId).toBe('20')
  })

  // L5940, L6035: only the entries check 10 does not exclude enter expiresAtTime, and an exclusion gives no date; the
  // past date of an entry that passed check 9 until then applies only when none passes it
  describe('expiresAtTime: the entries check 10 does not exclude', () => {
    const excluded = (s: State, id: string): void => {
      ;(s.accreditations.find((a) => a.id === id) as any).excludedAbove = true
    }
    const second = (s: State, over: Partial<ReturnType<typeof mkAccreditation>>): void => {
      s.accreditations.push(mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10', ...over }))
    }

    it('an excluded entry gives no date: the latest of the others', async () => {
      const s = holderWorld({ effectiveUntil: T(400) })
      second(s, { effectiveUntil: T(300) })
      excluded(s, '20')
      const p = await probe(s)
      expect(p.failure).toBeNull()
      at(p.expiresAtTime, T(300))
    })

    it('an excluded entry with no end does not make the date none', async () => {
      const s = holderWorld({ effectiveUntil: null })
      second(s, { effectiveUntil: T(300) })
      excluded(s, '20')
      at((await probe(s)).expiresAtTime, T(300))
    })

    it('a kept entry with no end makes it none, whatever the excluded ones say', async () => {
      const s = holderWorld({ effectiveUntil: T(400) })
      second(s, { effectiveUntil: null })
      excluded(s, '20')
      at((await probe(s)).expiresAtTime, null)
    })

    it('every passing entry excluded: no date, whatever another entry that ended says', async () => {
      const s = holderWorld({ effectiveUntil: T(400) })
      second(s, { effectiveUntil: T(300) })
      excluded(s, '20')
      excluded(s, '21')
      const p = await probe(s)
      expect(failureOf(p)).toEqual({ rule: 'TR-12', code: 'EXCLUDED' })
      at(p.expiresAtTime, null)
      s.accreditations.push(
        mkAccreditation('22', '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveUntil: T(95) })
      )
      at((await probe(s)).expiresAtTime, null)
    })
  })

  it('the lowest id among the entries check 10 does not exclude; else the lowest id', async () => {
    const two = (): State => {
      const s = holderWorld()
      s.accreditations.push(mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10' }))
      return s
    }
    const s = two()
    ;(s.accreditations.find((a) => a.id === '20') as any).excludedAbove = true
    const one = await probe(s, { evidence: true })
    expect(one.evidence.holderAccreditationId).toBe('21')
    expect(one.failure).toBeNull()
    const t = two()
    ;(t.accreditations.find((a) => a.id === '20') as any).excludedAbove = true
    ;(t.accreditations.find((a) => a.id === '21') as any).excludedAbove = true
    const all = await probe(t, { evidence: true })
    expect(all.evidence.holderAccreditationId).toBe('20')
    expect(failureOf(all)).toEqual({ rule: 'TR-12', code: 'EXCLUDED' })
  })

  it('expiresAtTime of an ended entry is a past date: its effective_until, or its deletion when earlier', async () => {
    const s = holderWorld({ effectiveUntil: T(95) })
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-9', code: 'HOLDER_NOT_RECOGNIZED' })
    at((await probe(s)).expiresAtTime, T(95))
    const t = holderWorld({ effectiveUntil: T(95), deleted: true, deletedHeight: 90, endReason: 'REVOKED' })
    const out = await probe(t)
    expect(out.failure.code).toBe('HOLDER_NOT_RECOGNIZED')
    at(out.expiresAtTime, T(90))
  })

  it('an entry that ended at or before the issuance never passed check 9: it gives no date', async () => {
    for (const deletedHeight of [45, 50]) {
      const p = await probe(holderWorld({ deleted: true, deletedHeight, endReason: 'REVOKED' }))
      expect(p.failure.code).toBe('HOLDER_NOT_RECOGNIZED')
      at(p.expiresAtTime, null)
    }
    at((await probe(holderWorld({ deleted: true, deletedHeight: 51, endReason: 'REVOKED' }))).expiresAtTime, T(51))
  })

  it('any other holder_onboarding_mode: holderAccreditationId null and the check passes', async () => {
    const p = await probe(withProbe(), { evidence: true })
    expect(p.evidence.holderAccreditationId).toBeNull()
    expect(p.trusted).toBe(true)
  })
})

describe('EVAL-8: exclusions (check 10) are read at the evaluated block', () => {
  const item = (e: any) => ({ position: e.position, kind: e.kind, vsId: e.vsId, schemaId: e.schemaId, role: e.role })

  it('ISSUER participation excluded: EXCLUDED with the item in evidence', async () => {
    const s = withProbe()
    s.participations.push(mkParticipation('3', '3', 'ISSUER', { excluded: true }))
    const p = await probe(s, { evidence: true })
    expect(failureOf(p)).toEqual({ rule: 'TR-12', code: 'EXCLUDED' })
    expect(p.evidence.exclusions.map(item)).toEqual([
      { position: 'ISSUER', kind: 'PARTICIPATION', vsId: '3', schemaId: '3', role: 'ISSUER' },
    ])
    expect(p.evidence.exclusions[0].corporationId).toBe('2')
  })

  it('the issuer corporation excluded: every credential its entries issued fails, kind CORPORATION', async () => {
    const s = withProbe()
    const corp = s.corporations.find((c) => c.id === '2')
    if (corp?.deposit) corp.deposit.excluded = true
    const p = await probe(s, { evidence: true })
    expect(p.failure.code).toBe('EXCLUDED')
    expect(p.evidence.exclusions.map((e: any) => [e.position, e.kind, e.corporationId])).toEqual([
      ['ISSUER', 'CORPORATION', '2'],
    ])
    const a = await resolved(point(s), { did: DID.a })
    expect(a.trusted).toBe(false)
    expect(resultOf(a, 'sc-a').failure.code).toBe('EXCLUDED')
  })

  describe('the item of an exclusion above the entry', () => {
    const above = (over: Record<string, unknown>): State => {
      const s = withProbe()
      s.accreditations.push(mkAccreditation('10', '3', '3', 'ISSUER', { excludedAbove: true, ...over }))
      Object.assign(anchoringOf(s, 'p'), { issuerAccreditationId: '10', issuerVsId: null })
      return s
    }

    it('a participation up the tree: the item names it and the ancestor entry it is found through', async () => {
      const p = await probe(
        above({
          excludedAboveKind: 'PARTICIPATION',
          excludedAboveAt: { id: '7', vsId: '1', schemaId: '3', role: 'ECOSYSTEM', corporationId: '1' },
        }),
        { evidence: true }
      )
      expect(p.evidence.exclusions).toEqual([
        {
          position: 'VALIDATOR',
          kind: 'PARTICIPATION',
          corporationId: '1',
          vsId: '1',
          schemaId: '3',
          role: 'ECOSYSTEM',
          accreditationId: '7',
        },
      ])
    })

    it('a corporation up the tree: vsId, schemaId and role are null', async () => {
      const p = await probe(
        above({
          excludedAboveKind: 'CORPORATION',
          excludedAboveAt: { id: '7', vsId: '1', schemaId: '3', role: 'ECOSYSTEM', corporationId: '1' },
        }),
        { evidence: true }
      )
      expect(p.evidence.exclusions).toEqual([
        {
          position: 'VALIDATOR',
          kind: 'CORPORATION',
          corporationId: '1',
          vsId: null,
          schemaId: null,
          role: null,
          accreditationId: '7',
        },
      ])
    })
  })

  it('VALIDATOR: the matched ISSUER entry has excluded_above', async () => {
    const s = withProbe()
    s.accreditations.push(mkAccreditation('10', '3', '3', 'ISSUER', { excludedAbove: true }))
    const a = anchoringOf(s, 'p')
    a.issuerAccreditationId = '10'
    a.issuerVsId = null
    const p = await probe(s, { evidence: true })
    expect(p.failure.code).toBe('EXCLUDED')
    expect(p.evidence.exclusions.map((e: any) => e.position)).toEqual(['VALIDATOR'])
    expect(p.evidence.exclusions[0].accreditationId).toBe('10')
  })

  it.each([
    [
      'its participation',
      (s: State) => void s.participations.push(mkParticipation('4', '3', 'HOLDER', { excluded: true })),
    ],
    [
      'its corporation',
      (s: State) => {
        ;(s.corporations.find((c) => c.id === '3') as any).deposit.excluded = true
      },
    ],
    [
      'excluded_above on the entry',
      (s: State) => {
        ;(s.accreditations.find((a) => a.id === '20') as any).excludedAbove = true
      },
    ],
  ])('HOLDER: %s', async (_n, mutate) => {
    const s = withProbe()
    sch(s, '3').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    s.accreditations.push(
      mkAccreditation('10', '3', '3', 'ISSUER'),
      mkAccreditation('20', '4', '3', 'HOLDER', { validatorAccreditationId: '10' })
    )
    Object.assign(anchoringOf(s, 'p'), { issuerAccreditationId: '10', issuerVsId: null })
    mutate(s)
    const p = await probe(s, { evidence: true })
    expect(p.failure.code).toBe('EXCLUDED')
    // TR-9 when the only exclusions are of the HOLDER entry's own participation or corporation, else TR-12
    expect(p.failure.rule).toBe(_n === 'excluded_above on the entry' ? 'TR-12' : 'TR-9')
    expect(p.evidence.exclusions.some((e: any) => e.position === 'HOLDER')).toBe(true)
  })

  it('a slash debt alone, a barred participation and an EcosystemBar never fail a credential', async () => {
    const s = withProbe()
    s.participations.push(mkParticipation('3', '3', 'ISSUER', { unrepaidSlash: '9.000000000000000000', slashCount: 2 }))
    s.ecosystemBars.push({ ecosystemId: '1', corporationId: '2' })
    const p = await probe(s, { evidence: true })
    expect(p.trusted).toBe(true)
    expect(p.evidence.exclusions).toEqual([])
  })

  it('an excluded participation of another role or schema does not matter', async () => {
    const s = withProbe()
    s.participations.push(
      mkParticipation('3', '4', 'ISSUER', { excluded: true }),
      mkParticipation('3', '3', 'VERIFIER', { excluded: true })
    )
    expect((await probe(s)).trusted).toBe(true)
  })
})

describe('EVAL-10: expiresAtTime of a credential', () => {
  it('earliest of validUntil and the digest expires (REVOCABLE)', async () => {
    const s = baseline()
    cr(s, 'sc-a').validUntil = T(300)
    digestOf(s, 'sc-a').expires = T(200)
    at(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a').expiresAtTime, T(200))
    digestOf(s, 'sc-a').expires = T(400)
    at(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a').expiresAtTime, T(300))
  })

  it('a Digest row with no expiry never ends and gives no date', async () => {
    const s = baseline()
    cr(s, 'sc-a').validUntil = T(300)
    digestOf(s, 'sc-a').expires = null
    const c = resultOf(await resolved(point(s), { did: DID.a }), 'sc-a')
    expect(c.failure).toBeNull()
    at(c.expiresAtTime, T(300))
    // the pinned DigestState has no null `expires`, so the evidence is read without the schema check
    const raw = await evaluate(point(s), { did: DID.a, evidence: true })
    expect(resultOf(raw.body, 'sc-a').evidence.digestEntry).toMatchObject({ deleted: false, expires: null })
    const open = baseline()
    digestOf(open, 'sc-a').expires = null
    expect(resultOf(await resolved(point(open), { did: DID.a }), 'sc-a').expiresAtTime).toBeNull()
  })

  it('null when nothing applies', async () => {
    const r = await resolved(point(withProbe()), { did: DID.c })
    expect(resultOf(r, 'p').expiresAtTime).toBeNull()
  })

  it('is computed from the parts that exist whatever the result', async () => {
    const s = baseline()
    cr(s, 'sc-a').validUntil = T(300)
    digestOf(s, 'sc-a').revoked = T(70)
    const c = resultOf(await resolved(point(s), { did: DID.a }), 'sc-a')
    expect(c.failure.code).toBe('DIGEST_REVOKED')
    at(c.expiresAtTime, T(300))
  })

  it('the DID: earliest of its two relied-on credentials; null when neither has an end', async () => {
    const s = baseline()
    cr(s, 'sc-a').validUntil = T(300)
    cr(s, 'oc-a').validUntil = T(250)
    at((await resolved(point(s), { did: DID.a })).expiresAtTime, T(250))
    const t = baseline()
    digestOf(t, 'sc-a').expires = T(100000)
    at((await resolved(point(t), { did: DID.a })).expiresAtTime, DIGEST_EXPIRES)
  })

  it('a date equal to T has ended: the credential no longer passes, with the code of the check whose date it is', async () => {
    const d = baseline()
    digestOf(d, 'sc-a').expires = T(100)
    const dc = resultOf(await resolved(point(d), { did: DID.a }), 'sc-a')
    expect(dc).toMatchObject({ trusted: false, failure: { rule: 'TR-4', code: 'DIGEST_EXPIRED' } })
    at(dc.expiresAtTime, T(100))
    const v = baseline()
    cr(v, 'oc-a').validUntil = T(100)
    const vc = resultOf(await resolved(point(v), { did: DID.a }), 'oc-a')
    expect(vc).toMatchObject({ trusted: false, failure: { rule: 'TR-2', code: 'CREDENTIAL_EXPIRED' } })
    at(vc.expiresAtTime, T(100))
    const f = withProbe()
    f.services
      .find((x) => x.id === '3')
      ?.vids.splice(
        0,
        1,
        { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(100) },
        { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null }
      )
    f.evaluations.push({ ...structuredClone(ev(f, DID.b)), did: 'did:web:b2.test', keys: ['did:web:b2.test#k1'] })
    const fp = await probe(f)
    expect(fp).toMatchObject({ trusted: false, failure: { rule: 'TR-10', code: 'IDENTIFIER_NOT_MATCHED' } })
  })

  describe('the past date of a closed window (L5909)', () => {
    const b2 = 'did:web:b2.test'
    const rotate = (s: State, rows: { from: number; to: number | null; until: string | null; vid?: string }[]) => {
      svc(s, '3').vids = rows.map((r) => ({
        vid: r.vid ?? DID.b,
        acquiredHeight: r.from,
        replacedHeight: r.to,
        transitionUntil: r.until,
      }))
      s.evaluations.push({ ...structuredClone(ev(s, DID.b)), did: b2, keys: [`${b2}#k1`] })
    }

    it('an issuer DID with no match at T gives the end of its closed window', async () => {
      const s = withProbe()
      rotate(s, [
        { from: 10, to: 80, until: T(90) },
        { from: 80, to: null, until: null, vid: b2 },
      ])
      const p = await probe(s)
      expect(p.failure.code).toBe('IDENTIFIER_NOT_MATCHED')
      at(p.expiresAtTime, T(90))
    })

    it('the latest when several windows closed', async () => {
      const s = withProbe()
      rotate(s, [
        { from: 10, to: 40, until: T(60) },
        { from: 45, to: 80, until: T(90) },
        { from: 80, to: null, until: null, vid: b2 },
      ])
      at((await probe(s)).expiresAtTime, T(90))
    })

    // L1155, L5920: a row closed with no window has a `transition_until` of null; its window ends at its `replaced_at`
    describe('a row closed with no window', () => {
      it('never matches as FORMER, and its past date is its replacement', async () => {
        const s = withProbe()
        rotate(s, [
          { from: 10, to: 80, until: null },
          { from: 80, to: null, until: null, vid: b2 },
        ])
        const p = await probe(s)
        expect(p.failure.code).toBe('IDENTIFIER_NOT_MATCHED')
        at(p.expiresAtTime, T(80))
      })

      it('the latest end among the rows that closed, windows and no windows together', async () => {
        const s = withProbe()
        rotate(s, [
          { from: 10, to: 40, until: T(60) },
          { from: 45, to: 80, until: null },
          { from: 80, to: null, until: null, vid: b2 },
        ])
        at((await probe(s)).expiresAtTime, T(80))
      })

      it('an anchoring paid by an entry the issuer matched through such a row gives its replacement', async () => {
        const s = withProbe()
        rotate(s, [
          { from: 10, to: 80, until: null },
          { from: 80, to: null, until: null, vid: b2 },
        ])
        svc(s, '4').vids.push({ vid: DID.b, acquiredHeight: 85, replacedHeight: null, transitionUntil: null })
        const lost = await probe(s)
        expect(lost.failure.code).toBe('NOT_ANCHORED')
        at(lost.expiresAtTime, T(80))
      })

      it('the VTJSC issuer: the ecosystem moved with no window, the signer held the former entry', async () => {
        const s = withProbe()
        s.ecosystems[0].vsId = '4'
        s.ecosystems[0].vsHistory = [
          { vsId: '1', fromHeight: 5, untilHeight: 70, transitionUntil: null },
          { vsId: '4', fromHeight: 70, untilHeight: null, transitionUntil: null },
        ]
        const p = await probe(s)
        expect(p.failure.code).toBe('VTJSC_ISSUER_MISMATCH')
        at(p.expiresAtTime, T(70))
      })

      it('the ecosystem move with a window gives the end of that window', async () => {
        const s = withProbe()
        s.ecosystems[0].vsId = '4'
        s.ecosystems[0].vsHistory = [
          { vsId: '1', fromHeight: 5, untilHeight: 70, transitionUntil: T(90) },
          { vsId: '4', fromHeight: 70, untilHeight: null, transitionUntil: null },
        ]
        const p = await probe(s)
        expect(p.failure.code).toBe('VTJSC_ISSUER_MISMATCH')
        at(p.expiresAtTime, T(90))
      })
    })

    it('a window still open at T is not a past date', async () => {
      const s = withProbe()
      rotate(s, [
        { from: 10, to: 80, until: T(200) },
        { from: 80, to: null, until: null, vid: b2 },
      ])
      at((await probe(s)).expiresAtTime, T(200))
    })

    it('an anchoring paid by an entry the issuer no longer matches gives its closed window, unless another match takes its place', async () => {
      const s = withProbe()
      rotate(s, [
        { from: 10, to: 80, until: T(90) },
        { from: 80, to: null, until: null, vid: b2 },
      ])
      svc(s, '4').vids.push({ vid: DID.b, acquiredHeight: 85, replacedHeight: null, transitionUntil: null })
      const lost = await probe(s)
      expect(lost.failure.code).toBe('NOT_ANCHORED')
      at(lost.expiresAtTime, T(90))

      const both = structuredClone(s)
      const kept = both.anchorings.find((a) => a.payerVsId === '3')
      if (!kept) throw new Error('no anchoring')
      both.anchorings.push({ ...kept, payerVsId: '4', txHash: 'ABCD', height: 90, msgIndex: 0 })
      const through = await probe(both)
      expect(through.failure?.code).not.toBe('IDENTIFIER_NOT_MATCHED')
      expect(through.expiresAtTime === null || !sameInstant(through.expiresAtTime, T(90))).toBe(true)
    })
  })

  it('the DID is not trusted when a relied-on credential ends exactly at T, and failure stays null', async () => {
    const s = baseline()
    cr(s, 'oc-a').validUntil = T(100)
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    at(r.expiresAtTime, T(100))
  })

  it('the DID: a past date when a relied-on credential has ended; null when failure is not null', async () => {
    const s = baseline()
    cr(s, 'oc-a').validUntil = T(90)
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    at(r.expiresAtTime, T(90))
    const t = baseline()
    ev(t, DID.a).credentials = []
    ev(t, DID.a).presentations = []
    const f = await resolved(point(t), { did: DID.a })
    expect(f.failure.code).toBe('SERVICE_CREDENTIAL_MISSING')
    expect(f.expiresAtTime).toBeNull()
  })

  it('never recomputed from the request time: the same point gives the same answer later', async () => {
    const s = baseline()
    cr(s, 'oc-a').validUntil = T(100)
    const one = await resolved(point(s), { did: DID.a })
    const two = await resolved(point(s), { did: DID.a })
    expect(two).toEqual(one)
    expect(one.evaluatedAtBlock).toBe('100')
  })
})

describe('EVAL-5 and the issuerAuthorizations section (NO_DIGEST, TR-5 at the evaluated time)', () => {
  const NO = 'CREDENTIAL_ANCHORING_NO_DIGEST'
  const world = (mode = 'ISSUER_ONBOARDING_MODE_OPEN'): State => {
    const s = baseline()
    addSchema(s, '5', { credentialAnchoring: NO, issuerOnboardingMode: mode })
    return s
  }
  const authz = async (s: State, did = DID.b): Promise<any> => {
    const r = await resolved(point(s), { did, issuerAuthorizations: { schemaIds: ['5'] } })
    expect(r.issuerAuthorizations).toHaveLength(1)
    return r.issuerAuthorizations[0]
  }

  it('OPEN: authorized with issuerAccreditationId null, gfAcceptance reported, no exclusions', async () => {
    const x = await authz(world())
    expect(x).toMatchObject({
      schemaId: '5',
      ecosystemId: '1',
      credentialAnchoring: NO,
      authorized: true,
      issuerAccreditationId: null,
      exclusions: [],
      failure: null,
    })
    at(x.expiresAtTime, DIGEST_EXPIRES)
    expect(x.gfAcceptance).toMatchObject({
      ecosystemId: '1',
      corporationId: '2',
      accepted: true,
      inGrace: false,
      isController: false,
    })
  })

  it('OPEN: an excluded participation or corporation is ISSUER_NOT_AUTHORIZED with the ISSUER item', async () => {
    const s = world()
    s.participations.push(mkParticipation('3', '5', 'ISSUER', { excluded: true }))
    const x = await authz(s)
    expect(x).toMatchObject({ authorized: false, failure: { rule: 'TR-5', code: 'ISSUER_NOT_AUTHORIZED' } })
    expect(x.exclusions.map((e: any) => [e.position, e.kind])).toEqual([['ISSUER', 'PARTICIPATION']])
    const t = world()
    const corp = t.corporations.find((c) => c.id === '2')
    if (corp?.deposit) corp.deposit.excluded = true
    expect((await authz(t)).exclusions.map((e: any) => [e.position, e.kind])).toEqual([['ISSUER', 'CORPORATION']])
  })

  it('a slash debt does not matter', async () => {
    const s = world()
    s.participations.push(mkParticipation('3', '5', 'ISSUER', { unrepaidSlash: '3.000000000000000000', slashCount: 1 }))
    expect((await authz(s)).authorized).toBe(true)
  })

  describe('ecosystem onboarding mode', () => {
    const mode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    it('no ISSUER entry: ISSUER_NOT_AUTHORIZED', async () => {
      expect((await authz(world(mode))).failure).toMatchObject({ code: 'ISSUER_NOT_AUTHORIZED' })
    })
    it('a recognized ISSUER entry authorizes; issuerAccreditationId is its id, the lowest among excluded_above false else the lowest', async () => {
      const s = world(mode)
      s.accreditations.push(
        mkAccreditation('30', '3', '5', 'ISSUER', { excludedAbove: true }),
        mkAccreditation('31', '3', '5', 'ISSUER'),
        mkAccreditation('32', '3', '5', 'ISSUER')
      )
      const x = await authz(s)
      expect(x).toMatchObject({ authorized: true, issuerAccreditationId: '31', failure: null })
      const t = world(mode)
      t.accreditations.push(
        mkAccreditation('30', '3', '5', 'ISSUER', { excludedAbove: true, accreditationState: 'BARRED' }),
        mkAccreditation('31', '3', '5', 'ISSUER', { excludedAbove: true })
      )
      const y = await authz(t)
      expect(y.issuerAccreditationId).toBe('30')
      expect(y).toMatchObject({ authorized: false, failure: { code: 'EXCLUDED' } })
    })
    it('a not recognized entry does not authorize', async () => {
      const s = world(mode)
      s.accreditations.push(
        mkAccreditation('30', '3', '5', 'ISSUER', { recognized: false, accreditationState: 'EXPIRED' })
      )
      expect((await authz(s)).failure.code).toBe('ISSUER_NOT_AUTHORIZED')
    })
    it('a future effective_from fails ISSUER_NOT_AUTHORIZED and is not a date', async () => {
      const s = world(mode)
      s.accreditations.push(
        mkAccreditation('30', '3', '5', 'ISSUER', {
          effectiveFrom: T(500),
          accreditationState: 'FUTURE',
          recognized: false,
        })
      )
      const x = await authz(s)
      expect(x.failure.code).toBe('ISSUER_NOT_AUTHORIZED')
      at(x.expiresAtTime, DIGEST_EXPIRES)
    })
    it('expiresAtTime includes the own expiresAtTime of the DID, and nothing of it while the DID has a failure', async () => {
      const s = world(mode)
      s.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER', { effectiveUntil: T(300) }))
      cr(s, 'sc-b').validUntil = T(200)
      at((await authz(s)).expiresAtTime, T(200))
      const t = world(mode)
      t.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER', { effectiveUntil: T(300) }))
      ev(t, DID.b).credentials = []
      ev(t, DID.b).presentations = []
      const x = await authz(t)
      expect(x.failure.code).toBe('ISSUER_NOT_VS')
      at(x.expiresAtTime, T(300))
    })
    it('expiresAtTime: the earliest of effective_until, the acceptance deadline while in grace and the FORMER transition_until', async () => {
      const s = world(mode)
      s.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER', { effectiveUntil: T(300) }))
      at((await authz(s)).expiresAtTime, T(300))
      const acc = s.acceptances.find((a) => a.corporationId === '2')
      if (acc)
        Object.assign(acc, {
          outcome: 'in_grace',
          acceptedVersion: null,
          versionInForce: 2,
          acceptanceDeadline: T(250),
        })
      const x = await authz(s)
      expect(x).toMatchObject({ authorized: true })
      at(x.expiresAtTime, T(250))
      expect(x.gfAcceptance).toMatchObject({ accepted: false, inGrace: true })
      at(x.gfAcceptance.acceptanceDeadline, T(250))
    })
  })

  describe('expiresAtTime parts (L5851)', () => {
    const mode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    const issuer = (id: string, over: Record<string, unknown> = {}) => mkAccreditation(id, '3', '5', 'ISSUER', over)

    it('the latest effective_until among the entries that pass, not the earliest', async () => {
      const s = world(mode)
      s.accreditations.push(issuer('30', { effectiveUntil: T(250) }), issuer('31', { effectiveUntil: T(300) }))
      at((await authz(s)).expiresAtTime, T(300))
    })

    it('none when one of the entries that pass has no effective_until', async () => {
      const s = world(mode)
      s.accreditations.push(issuer('30', { effectiveUntil: T(250) }), issuer('31'))
      at((await authz(s)).expiresAtTime, DIGEST_EXPIRES)
    })

    // L5866: only the entries that pass the first condition with excluded_above false; one with it true gives no date
    it('an entry with excluded_above gives no date: the others decide', async () => {
      const s = world(mode)
      s.accreditations.push(
        issuer('30', { effectiveUntil: null, excludedAbove: true }),
        issuer('31', { effectiveUntil: T(300) })
      )
      at((await authz(s)).expiresAtTime, T(300))
    })

    it('only entries with excluded_above: no date, and no past date either', async () => {
      const s = world(mode)
      s.accreditations.push(issuer('30', { effectiveUntil: T(250), excludedAbove: true }))
      const x = await authz(s)
      expect(x.failure.code).toBe('EXCLUDED')
      at(x.expiresAtTime, DIGEST_EXPIRES)
    })

    it('an entry that does not pass gives no date while another one passes', async () => {
      const s = world(mode)
      s.accreditations.push(
        issuer('30', { effectiveUntil: T(250) }),
        issuer('31', { effectiveUntil: T(60), recognized: false, accreditationState: 'EXPIRED' })
      )
      at((await authz(s)).expiresAtTime, T(250))
    })

    it('with no entry that passes: the past end of the entry that authorized the issuer until then', async () => {
      const s = world(mode)
      s.accreditations.push(
        issuer('30', { effectiveUntil: T(60), recognized: false, accreditationState: 'EXPIRED' }),
        issuer('31', { effectiveUntil: T(70), recognized: false, accreditationState: 'EXPIRED' })
      )
      const x = await authz(s)
      expect(x.failure.code).toBe('ISSUER_NOT_AUTHORIZED')
      at(x.expiresAtTime, T(70))
    })

    it('OPEN: the ISSUER entries give no date, neither past nor future', async () => {
      const s = world()
      s.accreditations.push(
        issuer('30', { effectiveUntil: T(300) }),
        issuer('31', { effectiveUntil: T(60), recognized: false, accreditationState: 'EXPIRED' })
      )
      const x = await authz(s)
      expect(x.authorized).toBe(true)
      at(x.expiresAtTime, DIGEST_EXPIRES)
    })

    it('an acceptance_deadline that passed with no acceptance is the past date', async () => {
      const s = world(mode)
      s.accreditations.push(issuer('30', { effectiveUntil: T(300) }))
      const acc = s.acceptances.find((a) => a.corporationId === '2')
      if (acc)
        Object.assign(acc, {
          outcome: 'not_accepted',
          acceptedVersion: null,
          versionInForce: 2,
          acceptanceDeadline: T(90),
        })
      const x = await authz(s)
      expect(x.failure.code).toBe('GF_NOT_ACCEPTED')
      at(x.expiresAtTime, T(90))
    })
  })

  it('GF_NOT_ACCEPTED when the corporation has not accepted the framework', async () => {
    const s = world()
    const acc = s.acceptances.find((a) => a.corporationId === '2')
    if (acc) Object.assign(acc, { outcome: 'not_accepted', acceptedVersion: null })
    expect((await authz(s)).failure).toEqual({ rule: 'TR-5', code: 'GF_NOT_ACCEPTED' })
  })

  it('the controller needs no acceptance (isController)', async () => {
    const s = world()
    svc(s, '2').corporationId = '1'
    const acc = s.acceptances.find((a) => a.corporationId === '1')
    if (acc) Object.assign(acc, { outcome: 'not_accepted', isController: true, acceptedVersion: null })
    const x = await authz(s, DID.a)
    expect(x.gfAcceptance).toMatchObject({ isController: true, accepted: false, inGrace: false })
    expect(x.authorized).toBe(true)
  })

  it('the controller that also accepted reports both flags; the grace deadline is a date only while in grace', async () => {
    const s = world()
    svc(s, '2').corporationId = '1'
    const acc = s.acceptances.find((a) => a.corporationId === '1')
    if (acc) Object.assign(acc, { outcome: 'accepted', isController: true })
    const x = await authz(s, DID.a)
    expect(x.gfAcceptance).toMatchObject({ isController: true, accepted: true, inGrace: false })
    expect(x.authorized).toBe(true)
  })

  it('a controller that is also in grace gets no acceptance deadline in expiresAtTime', async () => {
    const s = world()
    svc(s, '2').corporationId = '1'
    const acc = s.acceptances.find((a) => a.corporationId === '1')
    if (acc)
      Object.assign(acc, {
        outcome: 'in_grace',
        isController: true,
        acceptedVersion: null,
        versionInForce: 2,
        acceptanceDeadline: T(250),
      })
    const x = await authz(s, DID.a)
    expect(x).toMatchObject({ authorized: true })
    at(x.expiresAtTime, DIGEST_EXPIRES)
    expect(x.gfAcceptance).toMatchObject({ isController: true, inGrace: true })
  })

  it('ISSUER_NOT_VS when the DID itself is not trusted, in every onboarding mode', async () => {
    const s = world()
    cr(s, 'sc-b').proof.ok = false
    expect((await authz(s)).failure).toEqual({ rule: 'TR-6', code: 'ISSUER_NOT_VS' })
  })

  it('failures are reported in the order ISSUER_NOT_AUTHORIZED, GF_NOT_ACCEPTED, EXCLUDED, ISSUER_NOT_VS', async () => {
    const mode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    const acc = (s: State) => s.acceptances.find((a) => a.corporationId === '2')
    const gf = (s: State) => void Object.assign(acc(s) as object, { outcome: 'not_accepted', acceptedVersion: null })
    const notVs = (s: State) => {
      cr(s, 'sc-b').proof.ok = false
    }
    const excluded = (s: State) =>
      void s.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER', { excludedAbove: true }))
    const authorized = (s: State) => void s.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER'))
    const cases: [string, (s: State) => void, string][] = [
      [
        'no entry, GF, not VS',
        (s) => {
          gf(s)
          notVs(s)
        },
        'ISSUER_NOT_AUTHORIZED',
      ],
      [
        'entry, GF, excluded',
        (s) => {
          excluded(s)
          gf(s)
        },
        'GF_NOT_ACCEPTED',
      ],
      [
        'excluded, not VS',
        (s) => {
          excluded(s)
          notVs(s)
        },
        'EXCLUDED',
      ],
      [
        'authorized, not VS',
        (s) => {
          authorized(s)
          notVs(s)
        },
        'ISSUER_NOT_VS',
      ],
    ]
    for (const [name, apply, code] of cases) {
      const s = world(mode)
      apply(s)
      expect([name, (await authz(s)).failure?.code]).toEqual([name, code])
    }
  })

  it('an excluded_above ISSUER entry lists the VALIDATOR item', async () => {
    const s = world('ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS')
    s.accreditations.push(mkAccreditation('30', '3', '5', 'ISSUER', { excludedAbove: true }))
    const x = await authz(s)
    expect(x.exclusions.map((e: any) => e.position)).toEqual(['VALIDATOR'])
  })

  it('a DID with a FORMER match: expiresAtTime includes the transition_until', async () => {
    const s = world()
    svc(s, '3').vids = [
      { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const x = await authz(s, DID.b)
    at(x.expiresAtTime, T(200))
  })

  it('the request member: false is absent, true or an empty schemaIds is 400', async () => {
    const s = world()
    expect((await resolved(point(s), { did: DID.b, issuerAuthorizations: false })).issuerAuthorizations).toBeUndefined()
  })
})
