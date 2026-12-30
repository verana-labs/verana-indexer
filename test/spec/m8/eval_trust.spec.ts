// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-2, -9, -13: matching, pair choice, qualification of a DID, trust as a reachability fixpoint
import { type CredentialSpec, evaluate, type State } from './_contract'
import { failureOf, resolved } from './_expect'
import {
  anchoringOf,
  baseline,
  clone,
  cr,
  DID,
  DIGEST_EXPIRES,
  ev,
  mkCred,
  mkEvaluation,
  mkService,
  point,
  resultOf,
  sameInstant,
  svc,
  T,
  withNonEcsProbe,
} from './_world'

jest.setTimeout(60_000)

const dropCred = (s: State, did: string, key: string): void => {
  const e = ev(s, did)
  e.credentials = e.credentials.filter((c) => c.key !== key)
  for (const p of e.presentations) p.credentialKeys = p.credentialKeys.filter((k) => k !== key)
  e.presentations = e.presentations.filter((p) => p.credentialKeys.length > 0)
}

const brokeIn = (s: State, did: string, key: string): void => {
  const c = ev(s, did).credentials.find((x) => x.key === key)
  if (!c) throw new Error(`no credential ${key} in ${did}`)
  c.proof.ok = false
}

const addCred = (s: State, did: string, c: CredentialSpec, payer: string, schema: string, n: number): void => {
  const e = ev(s, did)
  e.credentials.push(c)
  e.presentations.push({
    serviceId: `${did}#vpr-schemas-${schema}-vtc-vp-${c.key}`,
    endpoint: `https://x.test/vp/${c.key}.json`,
    fetched: true,
    signatureValid: true,
    error: null,
    credentialKeys: [c.key],
  })
  s.anchorings.push({
    txHash: n.toString(16).padStart(64, '0'),
    height: 50,
    msgIndex: 0,
    exchangeId: `ex-${c.key}`,
    payerVsId: payer,
    schemaId: schema,
    digest: c.digests?.sha384 ?? '',
    issuerAccreditationId: null,
    issuerVsId: payer,
    credentialValidUntil: c.validUntil,
    digestEntryId: schema === '1' ? String(100 + n) : null,
  })
  if (schema === '1')
    s.digests.push({
      id: String(100 + n),
      digest: c.digests?.sha384 ?? '',
      vsId: payer,
      schemaId: '1',
      createdHeight: 50,
      revoked: null,
      expires: '2026-03-07T22:40:00Z',
      deleted: false,
      deletedHeight: null,
      endReason: null,
    })
}

describe('EVAL-9: failure codes of the DID', () => {
  it('NOT_A_DID: the identifier of an entry that is not a DID', async () => {
    const s = baseline()
    s.services.push(mkService('5', '2', 'urn:uuid:1234'))
    const r = await resolved(point(s), { did: 'urn:uuid:1234' })
    expect(r).toMatchObject({
      vsId: '5',
      trusted: false,
      failure: { rule: 'VS-REQ-1', code: 'NOT_A_DID' },
      expiresAtTime: null,
    })
    expect(r.credentials).toEqual([])
  })

  it('DID_DOCUMENT_NOT_FETCHED: no DID Document in force', async () => {
    const s = baseline()
    Object.assign(ev(s, DID.a), { didDocumentFetchedAtBlock: null, didDocumentError: 'UNREACHABLE', keys: [] })
    const r = await resolved(point(s), { did: DID.a, evidence: true })
    expect(r).toMatchObject({
      trusted: false,
      failure: { rule: 'VS-REQ-1', code: 'DID_DOCUMENT_NOT_FETCHED' },
      expiresAtTime: null,
    })
    expect(r.evidence).toMatchObject({
      didDocumentFetchedAtBlock: null,
      didDocumentError: 'UNREACHABLE',
      verificationMethods: [],
      vtjscs: [],
    })
  })

  it('a DID of a method outside VT-SIG-1 with no stored evaluation fails DID_METHOD_NOT_ALLOWED', async () => {
    const s = baseline()
    s.services.push(mkService('5', '2', 'did:example:abc'))
    const r = await resolved(point(s), { did: 'did:example:abc' })
    expect(r).toMatchObject({
      vsId: '5',
      trusted: false,
      failure: { rule: 'VS-REQ-1', code: 'DID_METHOD_NOT_ALLOWED' },
    })
    expect(r.credentials).toEqual([])
    const withEvidence = await resolved(point(s), { did: 'did:example:abc', evidence: true })
    expect(withEvidence.evidence).toMatchObject({
      didDocumentFetchedAtBlock: null,
      didDocumentError: null,
      verificationMethods: [],
    })
  })

  it('SERVICE_CREDENTIAL_MISSING: no credential classified SERVICE', async () => {
    const s = baseline()
    dropCred(s, DID.a, 'sc-a')
    expect(failureOf(await resolved(point(s), { did: DID.a }))).toEqual({
      rule: 'VS-REQ-2',
      code: 'SERVICE_CREDENTIAL_MISSING',
    })
  })

  it('SERVICE_CREDENTIAL_NOT_UNIQUE, also when all but one fail', async () => {
    const s = baseline()
    const dup = mkCred({ key: 'sc-a2', issuer: DID.a, subject: DID.a, schema: '1' })
    dup.proof.ok = false
    addCred(s, DID.a, dup, '2', '1', 31)
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: { rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_NOT_UNIQUE' } })
    expect(r.credentials).toHaveLength(3)
  })

  it('step 2 (self-issued Service credential): IDENTITY_CREDENTIAL_MISSING and NOT_UNIQUE, rule VS-REQ-3', async () => {
    const s = baseline()
    dropCred(s, DID.a, 'oc-a')
    expect(failureOf(await resolved(point(s), { did: DID.a }))).toEqual({
      rule: 'VS-REQ-3',
      code: 'IDENTITY_CREDENTIAL_MISSING',
    })
    const t = baseline()
    addCred(t, DID.a, mkCred({ key: 'pc-a', issuer: DID.a, subject: DID.a, schema: '3' }), '2', '3', 32)
    expect(failureOf(await resolved(point(t), { did: DID.a }))).toEqual({
      rule: 'VS-REQ-3',
      code: 'IDENTITY_CREDENTIAL_NOT_UNIQUE',
    })
  })

  it('identity credentials of two ECS ecosystems are NOT_UNIQUE even when one ecosystem is not listed', async () => {
    const s = baseline()
    s.ecsWhitelist = ['1']
    addCred(s, DID.a, mkCred({ key: 'pc-a', issuer: DID.a, subject: DID.a, schema: '3' }), '2', '3', 32)
    expect((await resolved(point(s), { did: DID.a })).failure.code).toBe('IDENTITY_CREDENTIAL_NOT_UNIQUE')
  })

  it('step 3 (VS-REQ-4): IDENTITY_CREDENTIAL_NOT_ALLOWED when d presents an identity credential too', async () => {
    const s = baseline()
    addCred(s, DID.b, mkCred({ key: 'oc-b', issuer: DID.b, subject: DID.b, schema: '2' }), '3', '2', 33)
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_NOT_ALLOWED',
    })
  })

  it('step 3: A has no counted identity credential, or no DID Document: IDENTITY_CREDENTIAL_MISSING (VS-REQ-4)', async () => {
    const s = baseline()
    dropCred(s, DID.a, 'oc-a')
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_MISSING',
    })
    const t = baseline()
    Object.assign(ev(t, DID.a), { didDocumentFetchedAtBlock: null, didDocumentError: 'TIMEOUT', keys: [] })
    expect((await resolved(point(t), { did: DID.b })).failure).toMatchObject({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_MISSING',
    })
  })

  it('step 3: more than one identity credential at A: IDENTITY_CREDENTIAL_NOT_UNIQUE (VS-REQ-4)', async () => {
    const s = baseline()
    addCred(s, DID.a, mkCred({ key: 'pc-a', issuer: DID.a, subject: DID.a, schema: '3' }), '2', '3', 32)
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_NOT_UNIQUE',
    })
  })

  it('step 3 order: A missing is reported before d presenting its own identity credential; A not unique too', async () => {
    const s = baseline()
    addCred(s, DID.b, mkCred({ key: 'oc-b', issuer: DID.b, subject: DID.b, schema: '2' }), '3', '2', 34)
    dropCred(s, DID.a, 'oc-a')
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_MISSING',
    })
    addCred(s, DID.a, mkCred({ key: 'oc-a1', issuer: DID.a, subject: DID.a, schema: '2' }), '2', '2', 35)
    addCred(s, DID.a, mkCred({ key: 'pc-a1', issuer: DID.a, subject: DID.a, schema: '3' }), '2', '3', 36)
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'IDENTITY_CREDENTIAL_NOT_UNIQUE',
    })
  })

  it('step 3 order: CORPORATION_MISMATCH comes before every identity code', async () => {
    const s = baseline()
    svc(s, '2').corporationId = '3'
    dropCred(s, DID.a, 'oc-a')
    addCred(s, DID.b, mkCred({ key: 'oc-b', issuer: DID.b, subject: DID.b, schema: '2' }), '3', '2', 34)
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'CORPORATION_MISMATCH',
    })
  })

  it('step 2 counts in the own document of d: a second identity credential of d is NOT_UNIQUE (VS-REQ-3), never NOT_ALLOWED', async () => {
    const s = baseline()
    addCred(s, DID.a, mkCred({ key: 'oc-a2', issuer: DID.a, subject: DID.a, schema: '2' }), '2', '2', 37)
    expect(failureOf(await resolved(point(s), { did: DID.a }))).toEqual({
      rule: 'VS-REQ-3',
      code: 'IDENTITY_CREDENTIAL_NOT_UNIQUE',
    })
  })

  it('CORPORATION_MISMATCH: the issuer entry belongs to another corporation, or matches no entry', async () => {
    const s = baseline()
    svc(s, '2').corporationId = '3'
    expect(failureOf(await resolved(point(s), { did: DID.b }))).toEqual({
      rule: 'VS-REQ-4',
      code: 'CORPORATION_MISMATCH',
    })
    const t = baseline()
    cr(t, 'sc-b').issuerDid = 'did:web:ghost.test'
    const r = await resolved(point(t), { did: DID.b })
    expect(r.failure.code).toBe('CORPORATION_MISMATCH')
    expect(resultOf(r, 'sc-b').failure.code).toBe('IDENTIFIER_NOT_MATCHED')
  })
})

describe('EVAL-9 counting: what is counted whether or not it passes', () => {
  it.each([
    [
      'its subject does not match',
      (s: State) => {
        cr(s, 'sc-a').subjectId = DID.b
      },
    ],
    [
      'its VTJSC record does not resolve',
      (s: State) => {
        s.vtjsc[0].resolves = false
      },
    ],
    [
      'its record names a schema of another VPR',
      (s: State) => {
        s.vtjsc[0].vprRef = 'vpr:verana:other:cs:1'
      },
    ],
    [
      'the digestSRI of its record differs',
      (s: State) => {
        s.vtjsc[0].digestSri = 'sha384-x'
      },
    ],
    [
      'its schema is not PUBLIC',
      (s: State) => {
        s.schemas[0].presentationMode = 'PRESENTATION_MODE_ON_REQUEST'
      },
    ],
    [
      'it is in another container',
      (s: State) => void Object.assign(cr(s, 'sc-a'), { container: 'OTHER', digests: null }),
    ],
  ])('not counted when %s', async (_n, mutate) => {
    const s = baseline()
    mutate(s)
    expect((await resolved(point(s), { did: DID.a })).failure).toMatchObject({ code: 'SERVICE_CREDENTIAL_MISSING' })
  })

  it.each([
    [
      'its signature fails',
      (s: State) => {
        cr(s, 'sc-a').proof.ok = false
      },
    ],
    [
      'it is expired',
      (s: State) => {
        cr(s, 'sc-a').validUntil = T(90)
      },
    ],
    [
      'its digest is revoked',
      (s: State) => {
        s.digests[0].revoked = T(70)
      },
    ],
    [
      'its ecosystem is not listed',
      (s: State) => {
        s.ecsWhitelist = []
      },
    ],
  ])('counted and relied on when %s: the DID is untrusted with failure null', async (_n, mutate) => {
    const s = baseline()
    mutate(s)
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
  })

  it('one result per distinct credential however many Linked VPs carry it; evidence.linkedVps lists them', async () => {
    const s = baseline()
    ev(s, DID.a).presentations.push({
      serviceId: `${DID.a}#vpr-schemas-1-vtc-vp-copy`,
      endpoint: 'https://a.test/vp/copy.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: ['sc-a'],
    })
    const r = await resolved(point(s), { did: DID.a, evidence: true })
    expect(r.credentials).toHaveLength(2)
    expect(resultOf(r, 'sc-a').evidence.linkedVps).toHaveLength(2)
  })

  it('a presentation not signed by the controller is ignored and reported with signatureValid false', async () => {
    const s = baseline()
    const p = ev(s, DID.a).presentations.find((x) => x.credentialKeys.includes('sc-a'))
    if (!p) throw new Error('no presentation')
    p.signatureValid = false
    const r = await resolved(point(s), { did: DID.a, presentations: true })
    expect(r.failure).toMatchObject({ code: 'SERVICE_CREDENTIAL_MISSING' })
    expect(r.credentials.map((c: any) => c.id)).not.toContain('https://creds.test/sc-a.json')
    expect(r.presentations.find((x: any) => x.serviceId === p.serviceId)).toMatchObject({
      presentedBy: DID.a,
      fetched: true,
      signatureValid: false,
    })
  })
})

describe('EVAL-13: trust is a reachability fixpoint over the issuers relied on', () => {
  it('B depends on A: a failure of A makes B untrusted with failure null; resolvesAsVs follows', async () => {
    const s = baseline()
    cr(s, 'oc-a').proof.ok = false
    const r = await resolved(point(s), { did: DID.b })
    expect(r).toMatchObject({ trusted: false, failure: null })
    expect(resultOf(r, 'sc-b').issuer.resolvesAsVs).toBe(false)
    expect(resultOf(r, 'sc-b').trusted).toBe(false)
  })

  it('A does not depend on B', async () => {
    const s = baseline()
    cr(s, 'sc-b').proof.ok = false
    expect((await resolved(point(s), { did: DID.a })).trusted).toBe(true)
  })

  const mutual = (): State => {
    const s = baseline()
    for (const [did, key] of [
      [DID.a, 'oc-a'],
      [DID.b, 'oc-b'],
    ] as const) {
      const other = did === DID.a ? DID.b : DID.a
      const payer = did === DID.a ? '3' : '2'
      if (did === DID.a) dropCred(s, DID.a, 'oc-a')
      const c = mkCred({ key, issuer: other, subject: did, schema: '2', claims: { legalName: `Org of ${did}` } })
      addCred(s, did, c, payer, '2', 40 + payer.length + Number(payer))
    }
    // B presents its own Service credential issued by A earlier; make it self-issued so it may present an identity
    cr(s, 'sc-b').issuerDid = DID.b
    cr(s, 'sc-b').proof = { ok: true, verificationMethod: `${DID.b}#k1`, key: `${DID.b}#k1` }
    anchoringOf(s, 'sc-b').payerVsId = '3'
    anchoringOf(s, 'sc-b').issuerVsId = '3'
    const row = s.digests.find((d) => d.digest === cr(s, 'sc-b').digests?.sha384)
    if (row) row.vsId = '3'
    return s
  }

  it('two services issuing each other their identity credentials are both trusted when each passes its own checks', async () => {
    const s = mutual()
    const a = await resolved(point(s), { did: DID.a })
    const b = await resolved(point(s), { did: DID.b })
    expect([a.trusted, b.trusted, a.failure, b.failure]).toEqual([true, true, null, null])
    expect(resultOf(a, 'oc-a').issuer).toEqual({ did: DID.b, vsId: '3', resolvesAsVs: true })
    expect(resultOf(b, 'oc-b').issuer).toEqual({ did: DID.a, vsId: '2', resolvesAsVs: true })
  })

  it('...and both are untrusted when one of them fails locally', async () => {
    const s = mutual()
    cr(s, 'sc-b').proof.ok = false
    const a = await resolved(point(s), { did: DID.a })
    expect(a.trusted).toBe(false)
    expect(resultOf(a, 'oc-a').issuer.resolvesAsVs).toBe(false)
  })

  it('a failing credential that is not relied on does not remove its issuer from nor add it to the set (TR-8)', async () => {
    const s = withNonEcsProbe()
    cr(s, 'oc-a').proof.ok = false
    const r = await resolved(point(s), { did: DID.c })
    expect(r.trusted).toBe(true)
  })
})

describe('EVAL-13: issuer.resolvesAsVs and self-issued credentials', () => {
  it('absent on the self-issued Service and Organization credentials of the presenting DID, present on any other credential it issued to itself', async () => {
    const s = baseline()
    addCred(s, DID.a, mkCred({ key: 'n-self', issuer: DID.a, subject: DID.a, schema: '4' }), '2', '4', 50)
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a').issuer.resolvesAsVs).toBeUndefined()
    expect(resultOf(r, 'oc-a').issuer.resolvesAsVs).toBeUndefined()
    expect(resultOf(r, 'n-self').issuer.resolvesAsVs).toBe(true)
    cr(s, 'oc-a').proof.ok = false
    expect(resultOf(await resolved(point(s), { did: DID.a }), 'n-self').issuer.resolvesAsVs).toBe(false)
  })

  it('an issuer DID that matches no entry has resolvesAsVs false', async () => {
    const s = withNonEcsProbe()
    cr(s, 'n').issuerDid = 'did:web:ghost.test'
    expect(resultOf(await resolved(point(s), { did: DID.a }), 'n').issuer).toEqual({
      did: 'did:web:ghost.test',
      vsId: null,
      resolvesAsVs: false,
    })
  })

  it('the Ecosystem DID is the trust root: it is not tested as a Verifiable Service', async () => {
    const s = baseline()
    const r = await resolved(point(s), { did: DID.a })
    expect(r.trusted).toBe(true)
    expect(ev(s, DID.ecs).credentials).toEqual([])
  })
})

// Entry 3 rotated from DID.b to b2 at height 80 with a window to T(200); b2 carries the same credentials
const rotated = (): State => {
  const s = baseline()
  svc(s, '3').vids = [
    { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
    { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
  ]
  const copy = clone(ev(s, DID.b))
  copy.did = 'did:web:b2.test'
  copy.keys = ['did:web:b2.test#k1']
  s.evaluations.push(copy)
  return s
}

describe('EVAL-2: matching, pair choice and former identifiers', () => {
  it('a former identifier resolves FORMER with transitionUntil, for the entry it identified', async () => {
    const r = await resolved(point(rotated()), { did: DID.b, evidence: true })
    expect(r).toMatchObject({ did: DID.b, vsId: '3', corporationId: '2', match: 'FORMER' })
    expect(sameInstant(r.transitionUntil, T(200))).toBe(true)
    expect(r.evidence.identifiers).toHaveLength(1)
    expect(r.evidence.identifiers[0]).toMatchObject({
      vid: DID.b,
      vsId: '3',
      currentVid: 'did:web:b2.test',
      match: 'FORMER',
      acquiredHeight: '10',
      replacedHeight: '80',
    })
  })

  it('the current identifier of the same entry resolves CURRENT with no match member, and relies on the former subject', async () => {
    const r = await resolved(point(rotated()), { did: 'did:web:b2.test' })
    expect(r).toMatchObject({ vsId: '3', trusted: true })
    expect(r.match).toBeUndefined()
    const sc = resultOf(r, 'sc-b')
    expect(sc.subject).toMatchObject({ match: 'FORMER' })
    expect(sameInstant(sc.subject.transitionUntil, T(200))).toBe(true)
    expect(sameInstant(r.expiresAtTime, T(200))).toBe(true)
  })

  it('after the window the former identifier matches no entry: match null, last entry named, identifiers empty, SERVICE_CREDENTIAL_MISSING', async () => {
    const s = rotated()
    svc(s, '3').vids[0].transitionUntil = T(90)
    const r = await resolved(point(s), { did: DID.b, evidence: true })
    expect(r).toMatchObject({
      vsId: '3',
      corporationId: '2',
      match: null,
      trusted: false,
      failure: { rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_MISSING' },
    })
    expect(r.evidence.identifiers).toEqual([])
    expect(r.transitionUntil).toBeUndefined()
    // the subject match ended when its window closed: the credential keeps the date of that window, a past date
    expect(sameInstant(resultOf(r, 'sc-b').expiresAtTime, T(90))).toBe(true)
    // check 1 reads the entry d matches at T: the closed window leaves none, so its credentials fail it
    expect(failureOf(resultOf(r, 'sc-b'))).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SUBJECT_MISMATCH' })
  })

  describe('check 1 for a credential whose subject is another identifier of the entry', () => {
    // b presents the Service credential issued to b2, the identifier entry 3 rotated to; it is anchored after the rotation
    const toCurrent = (until: number): State => {
      const s = rotated()
      svc(s, '3').vids[0].transitionUntil = T(until)
      cr(s, 'sc-b').subjectId = 'did:web:b2.test'
      anchoringOf(s, 'sc-b').height = 85
      return s
    }

    it('fails once the window of the presenter has ended, for a presenter that no longer matches its entry', async () => {
      const r = await resolved(point(toCurrent(90)), { did: DID.b })
      expect(r).toMatchObject({
        vsId: '3',
        match: null,
        trusted: false,
        failure: { rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_MISSING' },
      })
      expect(failureOf(resultOf(r, 'sc-b'))).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SUBJECT_MISMATCH' })
    })

    it('passes while the window of the presenter is open, and for the current identifier', async () => {
      const former = await resolved(point(toCurrent(200)), { did: DID.b })
      expect(former).toMatchObject({ vsId: '3', match: 'FORMER', trusted: true })
      expect(resultOf(former, 'sc-b').failure).toBeNull()
      const s = toCurrent(200)
      const copy = clone(ev(s, DID.b))
      copy.did = 'did:web:b2.test'
      copy.keys = ['did:web:b2.test#k1']
      s.evaluations = s.evaluations.filter((e) => e.did !== copy.did).concat(copy)
      const current = await resolved(point(s), { did: 'did:web:b2.test' })
      expect(current).toMatchObject({ vsId: '3', trusted: true })
      expect(resultOf(current, 'sc-b').failure).toBeNull()
    })

    it('ends no later than the window of a former presenter', async () => {
      const r = await resolved(point(toCurrent(200)), { did: DID.b })
      expect(sameInstant(resultOf(r, 'sc-b').expiresAtTime, T(200))).toBe(true)
    })

    it('keeps the past end of the window of a presenter that no longer matches', async () => {
      const r = await resolved(point(toCurrent(90)), { did: DID.b })
      expect(sameInstant(resultOf(r, 'sc-b').expiresAtTime, T(90))).toBe(true)
    })

    it('gives the same dates when the subject is the presenter', async () => {
      for (const until of [200, 90]) {
        const s = rotated()
        svc(s, '3').vids[0].transitionUntil = T(until)
        const r = await resolved(point(s), { did: DID.b })
        expect(sameInstant(resultOf(r, 'sc-b').expiresAtTime, T(until))).toBe(true)
      }
    })

    it('has no end from the presenter that is the current identifier', async () => {
      const s = toCurrent(200)
      const copy = clone(ev(s, DID.b))
      copy.did = 'did:web:b2.test'
      copy.keys = ['did:web:b2.test#k1']
      s.evaluations = s.evaluations.filter((e) => e.did !== copy.did).concat(copy)
      const r = await resolved(point(s), { did: 'did:web:b2.test' })
      expect(sameInstant(resultOf(r, 'sc-b').expiresAtTime, DIGEST_EXPIRES)).toBe(true)
    })
  })

  it('a string that is CURRENT for one entry and FORMER for another: the CURRENT entry, unless vsId names the other', async () => {
    const s = rotated()
    s.services.push({
      ...mkService('6', '3', DID.b),
      vids: [{ vid: DID.b, acquiredHeight: 85, replacedHeight: null, transitionUntil: null }],
    })
    const def = await resolved(point(s), { did: DID.b, evidence: true })
    expect(def).toMatchObject({ vsId: '6', corporationId: '3' })
    expect(def.match).toBeUndefined()
    expect(def.evidence.identifiers.map((i: any) => [i.vsId, i.match]).sort()).toEqual([
      ['3', 'FORMER'],
      ['6', 'CURRENT'],
    ])
    const former = await resolved(point(s), { did: DID.b, vsId: '3' })
    expect(former).toMatchObject({ vsId: '3', match: 'FORMER' })
  })

  it('two FORMER matches: the earliest replaced_at; on a tie the one replaced first in event order', async () => {
    const s = baseline()
    s.services.push(
      {
        ...mkService('6', '3', DID.b),
        vids: [
          { vid: 'did:web:shared.test', acquiredHeight: 10, replacedHeight: 70, transitionUntil: T(200) },
          { vid: 'did:web:x6.test', acquiredHeight: 70, replacedHeight: null, transitionUntil: null },
        ],
      },
      {
        ...mkService('7', '3', DID.b),
        vids: [
          { vid: 'did:web:shared.test', acquiredHeight: 12, replacedHeight: 60, transitionUntil: T(200) },
          { vid: 'did:web:x7.test', acquiredHeight: 60, replacedHeight: null, transitionUntil: null },
        ],
      }
    )
    s.evaluations.push(mkEvaluation('did:web:shared.test', []))
    expect((await resolved(point(s), { did: 'did:web:shared.test' })).vsId).toBe('7')
  })

  it('vsId must be an entry the DID matches at T: otherwise 400', async () => {
    const out = await evaluate(point(baseline()), { did: DID.a, vsId: '3' })
    expect(out.status).toBe(400)
  })

  it('a credential issued to a former subject identifier is self-issued when issuer and subject match the same entry', async () => {
    const s = rotated()
    const e = ev(s, 'did:web:b2.test')
    dropCred(s, 'did:web:b2.test', 'sc-b')
    const self = mkCred({ key: 'sc-self', issuer: DID.b, subject: DID.b, schema: '1' })
    const org = mkCred({ key: 'oc-self', issuer: DID.b, subject: DID.b, schema: '2' })
    addCred(s, e.did, self, '3', '1', 60)
    addCred(s, e.did, org, '3', '2', 61)
    const r = await resolved(point(s), { did: 'did:web:b2.test' })
    expect(r).toMatchObject({ trusted: true, failure: null })
    expect(resultOf(r, 'sc-self').issuer.resolvesAsVs).toBeUndefined()
    expect(resultOf(r, 'sc-self').issuer).toMatchObject({ did: DID.b, vsId: '3', match: 'FORMER' })
  })
})

describe('choice 8: an issuer that matches the presenting pair entry uses that pair own trusted', () => {
  it('d evaluated as the former identifier: a credential it issued itself reflects the trust of that pair, not of the current identifier', async () => {
    const s = rotated()
    addCred(s, DID.b, mkCred({ key: 'n-former', issuer: DID.b, subject: DID.b, schema: '4' }), '3', '4', 70)
    // the former identifier's own evaluation fails, the current identifier's holds
    brokeIn(s, DID.b, 'sc-b')
    const former = await resolved(point(s), { did: DID.b })
    expect(former).toMatchObject({ match: 'FORMER', trusted: false })
    expect(resultOf(former, 'n-former').issuer.resolvesAsVs).toBe(false)
    const current = await resolved(point(s), { did: 'did:web:b2.test' })
    expect(current.trusted).toBe(true)
  })

  it('the current identifier presenting a credential issued by the former identifier of its entry: its own trusted', async () => {
    const s = rotated()
    addCred(
      s,
      'did:web:b2.test',
      mkCred({ key: 'n-b2', issuer: DID.b, subject: 'did:web:b2.test', schema: '4' }),
      '3',
      '4',
      71
    )
    const ok = await resolved(point(s), { did: 'did:web:b2.test' })
    expect(resultOf(ok, 'n-b2').issuer).toMatchObject({ did: DID.b, vsId: '3', match: 'FORMER', resolvesAsVs: true })
    brokeIn(s, 'did:web:b2.test', 'sc-b')
    const bad = await resolved(point(s), { did: 'did:web:b2.test' })
    expect(resultOf(bad, 'n-b2').issuer.resolvesAsVs).toBe(false)
  })

  it('the DID Document of a former issuer DID is read for keys only', async () => {
    const s = rotated()
    addCred(s, DID.c, mkCred({ key: 'n-c', issuer: DID.b, subject: DID.c, schema: '4' }), '3', '4', 72)
    const r = await resolved(point(s), { did: DID.c })
    expect(resultOf(r, 'n-c')).toMatchObject({ trusted: true })
    expect(resultOf(r, 'n-c').issuer).toMatchObject({ match: 'FORMER', resolvesAsVs: true })
  })
})

describe('TR-6 (verifiable-trust-spec#93): an issuer DID that is a former identifier is verified through the current one', () => {
  // C presents a credential issued by DID.b, the former identifier of entry 3, anchored by entry 3 before the rotation
  const issuedByFormer = (): State => {
    const s = rotated()
    addCred(s, DID.c, mkCred({ key: 'n-c', issuer: DID.b, subject: DID.c, schema: '4' }), '3', '4', 72)
    return s
  }
  const issuer = async (s: State): Promise<any> => resultOf(await resolved(point(s), { did: DID.c }), 'n-c')

  it('inside its window the issuer is the entry through its current identifier: it resolves as a Verifiable Service', async () => {
    expect(await issuer(issuedByFormer())).toMatchObject({
      trusted: true,
      issuer: { did: DID.b, vsId: '3', match: 'FORMER', resolvesAsVs: true },
    })
  })

  it('...and what is read is the current identifier: a broken current identifier fails it, a broken former one does not', async () => {
    const current = issuedByFormer()
    brokeIn(current, 'did:web:b2.test', 'sc-b')
    expect(await issuer(current)).toMatchObject({
      trusted: false,
      failure: { rule: 'TR-6', code: 'ISSUER_NOT_VS' },
      issuer: { vsId: '3', resolvesAsVs: false },
    })
    const former = issuedByFormer()
    brokeIn(former, DID.b, 'sc-b')
    expect(await issuer(former)).toMatchObject({ trusted: true, issuer: { resolvesAsVs: true } })
  })

  it('after the window the former identifier matches no entry: IDENTIFIER_NOT_MATCHED, not a Verifiable Service', async () => {
    const s = issuedByFormer()
    svc(s, '3').vids[0].transitionUntil = T(95)
    expect(await issuer(s)).toMatchObject({
      trusted: false,
      failure: { rule: 'TR-10', code: 'IDENTIFIER_NOT_MATCHED' },
      issuer: { did: DID.b, vsId: null, resolvesAsVs: false },
    })
    // the issuer match ended when its window closed: its date stays, a past date
    expect(sameInstant((await issuer(s)).expiresAtTime, T(95))).toBe(true)
  })

  it('the DID under resolution is not verified through the current identifier: it is the pair itself', async () => {
    const s = rotated()
    addCred(s, DID.b, mkCred({ key: 'n-former', issuer: DID.b, subject: DID.b, schema: '4' }), '3', '4', 70)
    brokeIn(s, DID.b, 'sc-b')
    const r = await resolved(point(s), { did: DID.b })
    expect(r).toMatchObject({ match: 'FORMER', trusted: false })
    expect(resultOf(r, 'n-former').issuer).toMatchObject({ vsId: '3', resolvesAsVs: false })
    expect((await resolved(point(s), { did: 'did:web:b2.test' })).trusted).toBe(true)
  })
})

describe('IDX-VT-EVAL-3: the credentials of A under VS-REQ-4, and the code a failed proof keeps', () => {
  const idsOf = (r: any): string[] => r.credentials.map((c: any) => c.id)

  it('B lists the identity credential of A, presented by A; its own credential has no presentedBy', async () => {
    const r = await resolved(point(baseline()), { did: DID.b })
    expect(resultOf(r, 'oc-a')).toMatchObject({ presentedBy: DID.a })
    expect(resultOf(r, 'sc-b').presentedBy).toBeUndefined()
  })

  it("a credential that B presents as well as A is listed twice: B's copy as it stands, A's presented by A", async () => {
    const s = baseline()
    const b = ev(s, DID.b)
    b.credentials.push(structuredClone(cr(s, 'oc-a')))
    b.presentations.push({
      serviceId: `${DID.b}#vpr-schemas-2-vtc-vp`,
      endpoint: 'https://b.test/vp/2.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: ['oc-a'],
    })
    const r = await resolved(point(s), { did: DID.b })
    expect(r).toMatchObject({ trusted: true, failure: null })
    const copies = r.credentials.filter((c: any) => c.id === 'https://creds.test/oc-a.json')
    expect(copies).toHaveLength(2)
    expect(copies.filter((c: any) => c.presentedBy === undefined)).toMatchObject([
      { trusted: false, failure: { code: 'SUBJECT_MISMATCH' } },
    ])
    expect(copies.filter((c: any) => c.presentedBy === DID.a)).toMatchObject([{ trusted: true, failure: null }])
  })

  it('every identity credential counted for A is listed however many there are, with IDENTITY_CREDENTIAL_NOT_UNIQUE', async () => {
    const s = baseline()
    addCred(s, DID.a, mkCred({ key: 'pc-a', issuer: DID.a, subject: DID.a, schema: '3' }), '2', '3', 32)
    const r = await resolved(point(s), { did: DID.b })
    expect(failureOf(r)).toEqual({ rule: 'VS-REQ-4', code: 'IDENTITY_CREDENTIAL_NOT_UNIQUE' })
    expect(resultOf(r, 'oc-a')).toMatchObject({ presentedBy: DID.a })
    expect(resultOf(r, 'pc-a')).toMatchObject({ presentedBy: DID.a })
  })

  it('the credentials of A are listed once step 3 reaches A, also under NOT_ALLOWED', async () => {
    const s = baseline()
    addCred(s, DID.b, mkCred({ key: 'oc-b', issuer: DID.b, subject: DID.b, schema: '2' }), '3', '2', 33)
    const r = await resolved(point(s), { did: DID.b })
    expect(r.failure.code).toBe('IDENTITY_CREDENTIAL_NOT_ALLOWED')
    expect(resultOf(r, 'oc-a')).toMatchObject({ presentedBy: DID.a })
    expect(resultOf(r, 'oc-b').presentedBy).toBeUndefined()
  })

  it('under CORPORATION_MISMATCH none of the credentials of A is listed', async () => {
    const s = baseline()
    svc(s, '2').corporationId = '3'
    const r = await resolved(point(s), { did: DID.b })
    expect(r.failure.code).toBe('CORPORATION_MISMATCH')
    expect(idsOf(r)).toEqual(['https://creds.test/sc-b.json'])
  })

  it('a credential of A that fails its checks is listed and counted', async () => {
    const s = baseline()
    brokeIn(s, DID.a, 'oc-a')
    const r = await resolved(point(s), { did: DID.b })
    expect(resultOf(r, 'oc-a')).toMatchObject({ presentedBy: DID.a, trusted: false })
  })

  const failedAt = (s: State, did: string, key: string, error: string | null): void => {
    const c = ev(s, did).credentials.find((x) => x.key === key)
    if (!c) throw new Error(`no credential ${key}`)
    Object.assign(c.proof, { ok: false, error })
  }

  it('a proof that failed with no DID Document of its signer keeps DID_DOCUMENT_NOT_FETCHED (TR-2), else SIGNATURE_INVALID', async () => {
    const s = baseline()
    failedAt(s, DID.a, 'sc-a', 'DID_DOCUMENT_NOT_FETCHED')
    expect(failureOf(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a'))).toEqual({
      rule: 'TR-2',
      code: 'DID_DOCUMENT_NOT_FETCHED',
    })
    const t = baseline()
    failedAt(t, DID.a, 'sc-a', 'BAD_SIGNATURE')
    expect(failureOf(resultOf(await resolved(point(t), { did: DID.a }), 'sc-a'))).toEqual({
      rule: 'TR-2',
      code: 'SIGNATURE_INVALID',
    })
    const u = baseline()
    failedAt(u, DID.a, 'sc-a', null)
    expect(failureOf(resultOf(await resolved(point(u), { did: DID.a }), 'sc-a'))?.code).toBe('SIGNATURE_INVALID')
  })

  it('the same for the proof of a VTJSC: DID_DOCUMENT_NOT_FETCHED (TR-3), else VTJSC_SIGNATURE_INVALID', async () => {
    const s = baseline()
    const record = s.vtjsc.find((v) => v.url === cr(s, 'sc-a').vtjscUrl)
    if (!record) throw new Error('no record')
    Object.assign(record.proof, { ok: false, error: 'DID_DOCUMENT_NOT_FETCHED' })
    expect(failureOf(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a'))).toEqual({
      rule: 'TR-3',
      code: 'DID_DOCUMENT_NOT_FETCHED',
    })
    Object.assign(record.proof, { error: 'BAD_SIGNATURE' })
    expect(failureOf(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a'))).toEqual({
      rule: 'TR-3',
      code: 'VTJSC_SIGNATURE_INVALID',
    })
  })
})
