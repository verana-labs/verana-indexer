// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-3: the eleven checks of Credential evaluation, their failure codes, rules and order (spec L5783-5801)
import type { State } from './_contract'
import { failureOf, resolved } from './_expect'
import {
  anchoringOf,
  baseline,
  cr,
  DID,
  DIGEST_EXPIRES,
  ev,
  point,
  resultOf,
  sameInstant,
  sch,
  T,
  VPR,
  vtj,
  withNonEcsProbe,
  withProbe,
} from './_world'

jest.setTimeout(60_000)

const probe = async (s: State, extra: Record<string, unknown> = {}, did = DID.c): Promise<any> =>
  resultOf(await resolved(point(s), { did, ...extra }), 'p')

// A schema the credentials of the worlds do not conform to
const REQUIRES_MISSING_MEMBER =
  '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["noSuchMember"]}'

interface Breaker {
  check: number | string
  code: string
  rule: string
  apply: (s: State) => void
}

// Each breaker fails exactly one check of the Persona credential `p` that C presents (issued by B, anchored by B)
const BREAKERS: Breaker[] = [
  {
    check: 1,
    code: 'SUBJECT_MISMATCH',
    rule: 'VT-CRED-W3C-LINKED-VP',
    apply: (s) => {
      cr(s, 'p').subjectId = 'did:web:nobody.test'
    },
  },
  {
    check: 2,
    code: 'SIGNATURE_INVALID',
    rule: 'TR-2',
    apply: (s) => {
      cr(s, 'p').proof.ok = false
    },
  },
  {
    check: 3,
    code: 'SCHEMA_NOT_RESOLVED',
    rule: 'TR-3',
    apply: (s) => {
      vtj(s, '3').resolves = false
    },
  },
  {
    check: '3 conformance',
    code: 'CREDENTIAL_NOT_CONFORMANT',
    rule: 'TR-3',
    apply: (s) => {
      sch(s, '3').jsonSchema = REQUIRES_MISSING_MEMBER
    },
  },
  {
    check: 4,
    code: 'VTJSC_ISSUER_MISMATCH',
    rule: 'TR-3',
    apply: (s) => {
      vtj(s, '3').signerDid = DID.a
    },
  },
  {
    check: 5,
    code: 'ECOSYSTEM_NOT_WHITELISTED',
    rule: 'TR-7',
    apply: (s) => {
      s.ecsWhitelist = []
    },
  },
  {
    check: 6,
    code: 'CREDENTIAL_EXPIRED',
    rule: 'TR-2',
    apply: (s) => {
      cr(s, 'p').validUntil = T(90)
    },
  },
  {
    check: 7,
    code: 'NOT_ANCHORED',
    rule: 'TR-4',
    apply: (s) => {
      s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'p').digests?.sha384)
    },
  },
  {
    check: 8,
    code: 'ISSUER_NOT_AUTHORIZED',
    rule: 'TR-5',
    apply: (s) => {
      sch(s, '3').issuerOnboardingMode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    },
  },
  {
    check: 9,
    code: 'HOLDER_NOT_RECOGNIZED',
    rule: 'TR-9',
    apply: (s) => {
      sch(s, '3').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    },
  },
  {
    check: 10,
    code: 'EXCLUDED',
    rule: 'TR-12',
    apply: (s) =>
      void s.participations.push({
        vsId: '3',
        schemaId: '3',
        role: 'ISSUER',
        tu: '1.000000000000000000',
        fiatCost: '1.000000000000000000',
        unrepaidSlash: '0.000000000000000000',
        slashCount: 0,
        excluded: true,
      }),
  },
  {
    check: 11,
    code: 'ISSUER_NOT_VS',
    rule: 'TR-6',
    apply: (s) => {
      cr(s, 'sc-b').proof.ok = false
    },
  },
]

const breaker = (check: number): Breaker => BREAKERS.find((b) => b.check === check) as Breaker

describe('IDX-VT-EVAL-3 baseline worlds', () => {
  it('A: self-issued Service and Organization credentials, trusted, no failure', async () => {
    const r = await resolved(point(baseline()), { did: DID.a })
    expect(r).toMatchObject({ did: DID.a, vsId: '2', corporationId: '2', trusted: true, failure: null })
    expect(sameInstant(r.expiresAtTime, DIGEST_EXPIRES)).toBe(true)
    expect(r.evaluatedAtBlock).toBe('100')
    expect(sameInstant(r.evaluatedAtTime, T(100))).toBe(true)
    expect(r.match).toBeUndefined()
    expect(r.transitionUntil).toBeUndefined()
    expect(r.credentials).toHaveLength(2)
    for (const key of ['sc-a', 'oc-a']) {
      const c = resultOf(r, key)
      expect(c).toMatchObject({ trusted: true, failure: null, ecosystemId: '1' })
      expect(key === 'oc-a' ? c.expiresAtTime === null : sameInstant(c.expiresAtTime, DIGEST_EXPIRES)).toBe(true)
      expect(c.issuer).toEqual({ did: DID.a, vsId: '2' })
      expect(c.presentedBy).toBeUndefined()
      expect(sameInstant(c.issuedAtTime, T(50))).toBe(true)
    }
    expect(resultOf(r, 'sc-a')).toMatchObject({ schemaId: '1', ecsKind: 'SERVICE' })
    expect(resultOf(r, 'oc-a')).toMatchObject({ schemaId: '2', ecsKind: 'ORGANIZATION' })
  })

  it('B: Service credential issued by A (VS-REQ-4), the identity credential is A, presented by A', async () => {
    const r = await resolved(point(baseline()), { did: DID.b })
    expect(r).toMatchObject({ vsId: '3', corporationId: '2', trusted: true, failure: null })
    expect(r.credentials).toHaveLength(2)
    const sc = resultOf(r, 'sc-b')
    expect(sc.issuer).toEqual({ did: DID.a, vsId: '2', resolvesAsVs: true })
    expect(sc.presentedBy).toBeUndefined()
    const id = resultOf(r, 'oc-a')
    expect(id.presentedBy).toBe(DID.a)
    expect(id.trusted).toBe(true)
    expect(id.issuer.resolvesAsVs).toBeUndefined()
  })

  it('the probe passes all eleven checks and C with it is still evaluated', async () => {
    const p = await probe(withProbe())
    expect(p).toMatchObject({ trusted: true, failure: null, schemaId: '3', ecsKind: 'PERSONA' })
    expect(p.issuer).toEqual({ did: DID.b, vsId: '3', resolvesAsVs: true })
  })
})

describe('each check fails with its code and rule', () => {
  it.each(BREAKERS)('check $check -> $code ($rule)', async (b) => {
    const s = withProbe()
    b.apply(s)
    const p = await probe(s)
    expect(failureOf(p)).toEqual({ rule: b.rule, code: b.code })
    expect(p.trusted).toBe(false)
  })

  it('a failing credential that is not relied on leaves the DID trusted with failure null (TR-8)', async () => {
    const s = withNonEcsProbe()
    cr(s, 'n').proof.ok = false
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: true, failure: null })
    expect(resultOf(r, 'n')).toMatchObject({ trusted: false, failure: { rule: 'TR-2', code: 'SIGNATURE_INVALID' } })
  })
})

describe('the failure reported is that of the first failing check', () => {
  const pairs: [Breaker, Breaker][] = []
  for (let i = 0; i < BREAKERS.length; i++)
    for (let j = i + 1; j < BREAKERS.length; j++) pairs.push([BREAKERS[i], BREAKERS[j]])
  it.each(
    pairs.map(([a, b]) => [a.check, b.check, a, b] as const)
  )('checks %s and %s fail: the first is reported', async (_i, _j, a, b) => {
    const s = withProbe()
    a.apply(s)
    b.apply(s)
    const p = await probe(s)
    expect(failureOf(p)).toEqual({ rule: a.rule, code: a.code })
  })
})

describe('check 1: the subject', () => {
  it('a credential without credentialSubject.id fails SUBJECT_MISMATCH (A10)', async () => {
    const s = withProbe()
    cr(s, 'p').subjectId = null
    expect(failureOf(await probe(s))).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SUBJECT_MISMATCH' })
  })

  it('a subject that matches another entry fails', async () => {
    const s = withProbe()
    cr(s, 'p').subjectId = DID.a
    expect((await probe(s)).failure.code).toBe('SUBJECT_MISMATCH')
  })

  it('a credential whose subject does not match is not counted: the Service credential gone gives SERVICE_CREDENTIAL_MISSING', async () => {
    const s = baseline()
    cr(s, 'sc-a').subjectId = 'did:web:nobody.test'
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: { rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_MISSING' } })
    expect(resultOf(r, 'sc-a').failure.code).toBe('SUBJECT_MISMATCH')
  })
})

describe('check 2: the proof and the issuer DID Document', () => {
  it('an issuer DID that matches no entry fails IDENTIFIER_NOT_MATCHED (TR-10) with vsId null and resolvesAsVs false', async () => {
    const s = withProbe()
    cr(s, 'p').issuerDid = 'did:web:ghost.test'
    const p = await probe(s)
    expect(failureOf(p)).toEqual({ rule: 'TR-10', code: 'IDENTIFIER_NOT_MATCHED' })
    expect(p.issuer).toEqual({ did: 'did:web:ghost.test', vsId: null, resolvesAsVs: false })
  })

  it('...whether or not its material was fetched', async () => {
    const s = withProbe()
    cr(s, 'p').issuerDid = 'did:web:ghost.test'
    s.evaluations.push({ ...ev(s, DID.b), did: 'did:web:ghost.test', keys: ['did:web:ghost.test#k1'] })
    expect((await probe(s)).failure.code).toBe('IDENTIFIER_NOT_MATCHED')
  })

  it('a signer with no DID Document in force fails DID_DOCUMENT_NOT_FETCHED at check 2 (TR-2)', async () => {
    const s = withProbe()
    const b = ev(s, DID.b)
    Object.assign(b, { didDocumentFetchedAtBlock: null, didDocumentError: 'UNREACHABLE', keys: [] })
    cr(s, 'p').proof = { ok: null, verificationMethod: null, key: null }
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-2', code: 'DID_DOCUMENT_NOT_FETCHED' })
  })

  it('a proof that failed keeps its code whatever the signer DID Document at H (L5817)', async () => {
    const s = withProbe()
    Object.assign(ev(s, DID.b), { didDocumentFetchedAtBlock: null, didDocumentError: 'UNREACHABLE', keys: [] })
    cr(s, 'p').proof = { ok: false, error: 'SIGNATURE_INVALID', verificationMethod: null, key: null }
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-2', code: 'SIGNATURE_INVALID' })
    cr(s, 'p').proof = { ok: false, error: 'DID_DOCUMENT_NOT_FETCHED', verificationMethod: null, key: null }
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-2', code: 'DID_DOCUMENT_NOT_FETCHED' })
    const restored = withProbe()
    cr(restored, 'p').proof = { ok: false, error: 'SIGNATURE_INVALID', verificationMethod: null, key: null }
    expect(failureOf(await probe(restored))).toEqual({ rule: 'TR-2', code: 'SIGNATURE_INVALID' })
  })

  it('a key the signer removed fails SIGNATURE_INVALID from the block of the fetch that removed it', async () => {
    const s = withProbe()
    ev(s, DID.b).keys = []
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-2', code: 'SIGNATURE_INVALID' })
  })

  it('another key listed in the signer DID Document does not save a proof made with a removed one', async () => {
    const s = withProbe()
    ev(s, DID.b).keys = ['did:web:b.test#k2']
    expect((await probe(s)).failure.code).toBe('SIGNATURE_INVALID')
  })

  it('a credential signed with a method the signer still lists passes', async () => {
    const s = withProbe()
    ev(s, DID.b).keys = ['did:web:b.test#k1', 'did:web:b.test#k2']
    expect((await probe(s)).trusted).toBe(true)
  })
})

describe('check 3: the VTJSC record and the schema', () => {
  it.each([
    [
      'the digestSRI of the record differs from the schema',
      (s: State) => {
        vtj(s, '3').digestSri = 'sha384-other'
      },
    ],
    [
      'the vpr: reference names another VPR',
      (s: State) => {
        vtj(s, '3').vprRef = 'vpr:verana:other-vpr:cs:3'
      },
    ],
    [
      'the vpr: reference names a schema that does not exist',
      (s: State) => {
        vtj(s, '3').vprRef = `vpr:verana:vna-test-1:cs:99`
      },
    ],
    [
      'the record has no vpr: reference',
      (s: State) => {
        vtj(s, '3').vprRef = null
      },
    ],
    [
      'the credential names no VTJSC',
      (s: State) => {
        cr(s, 'p').vtjscUrl = null
      },
    ],
    [
      'the credential names a URL with no record',
      (s: State) => {
        cr(s, 'p').vtjscUrl = 'https://ecs.test/vtjsc/404.json'
      },
    ],
  ])('%s: SCHEMA_NOT_RESOLVED, schemaId, ecosystemId and ecsKind null', async (_n, mutate) => {
    const s = withProbe()
    mutate(s)
    const p = await probe(s)
    expect(failureOf(p)).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
    expect(p).toMatchObject({ schemaId: null, ecosystemId: null, ecsKind: null })
  })

  it('a record that meets the other conditions but names a schema that is not PUBLIC fails SCHEMA_NOT_PUBLIC', async () => {
    const s = withProbe()
    sch(s, '3').presentationMode = 'PRESENTATION_MODE_ON_REQUEST'
    const p = await probe(s)
    expect(failureOf(p)).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SCHEMA_NOT_PUBLIC' })
    expect(p).toMatchObject({ schemaId: '3', ecosystemId: '1' })
  })

  it('a credential in another container is not checked: trusted false, SCHEMA_NOT_PUBLIC', async () => {
    const s = withProbe()
    Object.assign(cr(s, 'p'), { container: 'OTHER', digests: null })
    const p = await probe(s)
    expect(p.trusted).toBe(false)
    expect(failureOf(p)).toEqual({ rule: 'VT-CRED-W3C-LINKED-VP', code: 'SCHEMA_NOT_PUBLIC' })
  })

  it('a credential in another container has issuer.resolvesAsVs false', async () => {
    const s = withProbe()
    Object.assign(cr(s, 'p'), { container: 'OTHER', digests: null })
    expect((await probe(s)).issuer.resolvesAsVs).toBe(false)
  })
})

describe('check 4: the VTJSC signer', () => {
  it('a signer with no DID Document in force fails DID_DOCUMENT_NOT_FETCHED at check 4 (TR-3)', async () => {
    const s = withProbe()
    Object.assign(ev(s, DID.ecs), { didDocumentFetchedAtBlock: null, didDocumentError: 'TIMEOUT', keys: [] })
    vtj(s, '3').proof = { ok: null, verificationMethod: null, key: null }
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'DID_DOCUMENT_NOT_FETCHED' })
  })

  it('a VTJSC proof that failed keeps its code whatever the Ecosystem DID at H (L5817)', async () => {
    const s = withProbe()
    Object.assign(ev(s, DID.ecs), { didDocumentFetchedAtBlock: null, didDocumentError: 'TIMEOUT', keys: [] })
    vtj(s, '3').proof = { ok: false, error: 'VTJSC_SIGNATURE_INVALID', verificationMethod: null, key: null }
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'VTJSC_SIGNATURE_INVALID' })
  })

  it('a VTJSC whose stored proof failed fails VTJSC_SIGNATURE_INVALID', async () => {
    const s = withProbe()
    vtj(s, '3').proof.ok = false
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'VTJSC_SIGNATURE_INVALID' })
  })

  it('a key the Ecosystem DID removed fails VTJSC_SIGNATURE_INVALID', async () => {
    const s = withProbe()
    ev(s, DID.ecs).keys = []
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'VTJSC_SIGNATURE_INVALID' })
  })

  it('a former identifier of Ecosystem.vs_id signs within its window, and the credential expires with the window', async () => {
    const s = withProbe()
    const e = s.services.find((x) => x.id === '1')
    if (!e) throw new Error('no entry 1')
    e.vids = [
      { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:ecs2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    s.evaluations.push({ ...ev(s, DID.ecs), did: 'did:web:ecs2.test', keys: ['did:web:ecs2.test#k1'] })
    const p = await probe(s)
    expect(p).toMatchObject({ trusted: true, failure: null })
    expect(sameInstant(p.expiresAtTime, T(200))).toBe(true)
  })

  it('...and fails VTJSC_ISSUER_MISMATCH once the window has closed', async () => {
    const s = withProbe()
    const e = s.services.find((x) => x.id === '1')
    if (!e) throw new Error('no entry 1')
    e.vids = [
      { vid: DID.ecs, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(90) },
      { vid: 'did:web:ecs2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const p = await probe(s)
    expect(p.failure.code).toBe('VTJSC_ISSUER_MISMATCH')
    // the match ended when its window closed: the credential keeps the date of that window, a past date
    expect(sameInstant(p.expiresAtTime, T(90))).toBe(true)
  })

  it('within the window of an ecosystem move the identifier the former entry held at the block of the move signs', async () => {
    const s = withProbe()
    s.services.push({
      ...JSON.parse(JSON.stringify(s.services[0])),
      id: '5',
      vids: [{ vid: 'did:web:ecs5.test', acquiredHeight: 12, replacedHeight: null, transitionUntil: null }],
    })
    s.ecosystems[0].vsId = '5'
    s.ecosystems[0].vsHistory = [
      { vsId: '1', fromHeight: 5, untilHeight: 80, transitionUntil: T(200) },
      { vsId: '5', fromHeight: 80, untilHeight: null, transitionUntil: null },
    ]
    const p = await probe(s)
    expect(p).toMatchObject({ trusted: true, failure: null })
    expect(sameInstant(p.expiresAtTime, T(200))).toBe(true)
    // once that window has closed the move no longer matches, and its date is a past date
    s.ecosystems[0].vsHistory[0].transitionUntil = T(90)
    const closed = await probe(s)
    expect(closed.failure.code).toBe('VTJSC_ISSUER_MISMATCH')
    expect(sameInstant(closed.expiresAtTime, T(90))).toBe(true)
  })
})

describe('check 5: essential schemas and the WL-ECS version in force', () => {
  it('a credential of an unlisted ECS ecosystem keeps its ecsKind and is counted: the DID is untrusted with failure null', async () => {
    const s = baseline()
    s.ecsWhitelist = []
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    expect(resultOf(r, 'sc-a')).toMatchObject({
      ecsKind: 'SERVICE',
      failure: { rule: 'TR-7', code: 'ECOSYSTEM_NOT_WHITELISTED' },
    })
  })

  it('the list names Ecosystems by id: the DID of the Ecosystem on it matches nothing ([WL-ECS], L2869)', async () => {
    const s = baseline()
    s.ecsWhitelist = [DID.ecs, 'did:web:ecs.test']
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    expect(resultOf(r, 'sc-a')).toMatchObject({ failure: { rule: 'TR-7', code: 'ECOSYSTEM_NOT_WHITELISTED' } })
  })

  it('another Ecosystem on the list does not whitelist this one; the id alone does, whatever its DID is', async () => {
    const s = baseline()
    s.ecsWhitelist = ['2', '10']
    expect(resultOf(await resolved(point(s), { did: DID.a }), 'sc-a')).toMatchObject({
      failure: { rule: 'TR-7', code: 'ECOSYSTEM_NOT_WHITELISTED' },
    })
    s.ecsWhitelist = ['2', '1']
    expect(await resolved(point(s), { did: DID.a })).toMatchObject({ trusted: true, failure: null })
  })

  it('a schema that is not essential is not tested against the list', async () => {
    const s = withProbe()
    const q = {
      ...cr(s, 'p'),
      key: 'q',
      id: 'https://creds.test/q.json',
      vtjscUrl: 'https://ecs.test/vtjsc/4.json',
      digests: { sha384: 'sha384:q', sha512: 'sha512:q' },
    }
    ev(s, DID.c).credentials.push(q)
    ev(s, DID.c).presentations.push({
      serviceId: `${DID.c}#vpr-schemas-4-vtc-vp`,
      endpoint: 'https://c.test/vp/4.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: ['q'],
    })
    s.anchorings.push({ ...anchoringOf(s, 'p'), digest: 'sha384:q', schemaId: '4', txHash: `${'0'.repeat(63)}e` })
    s.ecsWhitelist = []
    const r = await resolved(point(s), { did: DID.c })
    expect(resultOf(r, 'q')).toMatchObject({
      trusted: false,
      ecsKind: null,
      schemaId: '4',
      failure: { rule: 'TR-6', code: 'ISSUER_NOT_VS' },
    })
  })

  it('evidence reports the WL-ECS version in force', async () => {
    const s = baseline()
    s.ecsWhitelist = ['1']
    s.ecsWhitelistFromHeight = 60
    const at = point(s, { height: 100 })
    expect((await resolved(at, { did: DID.a, evidence: true })).evidence.ecsWhitelist).toEqual(['1'])
  })
})

describe('check 6: validFrom and validUntil at T', () => {
  const at = (mutate: (p: any) => void) => async () => {
    const s = withProbe()
    mutate(cr(s, 'p'))
    return probe(s)
  }
  it('a credential read before its validFrom has no result and no failure code (L5795, L5814)', async () => {
    const s = withProbe()
    const holder = ev(s, DID.c)
    const probeCredential = cr(s, 'p')
    probeCredential.validFrom = T(110)
    holder.credentials = holder.credentials.filter((c) => c.key !== 'p')
    const listed = holder.presentations.find((x) => x.credentialKeys.includes('p'))
    if (!listed) throw new Error('no presentation')
    listed.credentialIds = [probeCredential.id]
    listed.credentialKeys = []
    listed.notYetValid = [{ id: probeCredential.id, validFrom: T(110) }]
    const body = await resolved(point(s), { did: DID.c, presentations: true })
    expect(body.credentials.some((c: any) => c.id === probeCredential.id)).toBe(false)
    expect(JSON.stringify(body)).not.toContain('CREDENTIAL_NOT_YET_VALID')
    const presentation = body.presentations.find((x: any) => x.serviceId === listed.serviceId)
    expect(presentation).toMatchObject({
      credentialIds: [probeCredential.id],
      notYetValid: [{ id: probeCredential.id }],
    })
    expect(sameInstant(presentation.notYetValid[0].validFrom, T(110))).toBe(true)
  })
  it('validFrom equal to T passes', async () => {
    expect((await at((c) => (c.validFrom = T(100)))()).trusted).toBe(true)
  })
  it('validUntil equal to T fails: after T is required', async () => {
    expect((await at((c) => (c.validUntil = T(100)))()).failure.code).toBe('CREDENTIAL_EXPIRED')
  })
  it('validUntil one second after T passes and is the expiresAtTime', async () => {
    const p = await at((c) => (c.validUntil = T(101)))()
    expect(p.trusted).toBe(true)
    expect(sameInstant(p.expiresAtTime, T(101))).toBe(true)
  })
})

// L5799, L5808: a credential with a date that is not valid is not disregarded: it gets a result, fails check 6 with
// CREDENTIAL_DATE_INVALID (before CREDENTIAL_EXPIRED), is counted, and that date is null and enters no expiresAtTime
describe('check 6: a date that is not valid (L5799)', () => {
  const invalid = (mutate: (c: any) => void = () => {}) => {
    const s = withProbe()
    const c = cr(s, 'p')
    c.datesValid = false
    c.validFrom = null
    mutate(c)
    return s
  }

  it('fails CREDENTIAL_DATE_INVALID (TR-2), has a result, and the date is null in the evidence', async () => {
    const p = await probe(invalid(), { evidence: true })
    expect(failureOf(p)).toEqual({ rule: 'TR-2', code: 'CREDENTIAL_DATE_INVALID' })
    expect(p).toMatchObject({ trusted: false, schemaId: '3', ecsKind: 'PERSONA', expiresAtTime: null })
    expect(p.evidence).toMatchObject({ validFrom: null, validUntil: null })
  })

  it('is reported before CREDENTIAL_EXPIRED, and the valid date still ends the credential', async () => {
    const p = await probe(invalid((c) => (c.validUntil = T(90))))
    expect(failureOf(p)).toEqual({ rule: 'TR-2', code: 'CREDENTIAL_DATE_INVALID' })
    expect(sameInstant(p.expiresAtTime, T(90))).toBe(true)
  })

  it('a Service credential with such a date is still counted: the DID has no failure and is not trusted', async () => {
    const s = baseline()
    const sc = cr(s, 'sc-a')
    sc.datesValid = false
    sc.validFrom = null
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    expect(failureOf(resultOf(r, 'sc-a'))).toEqual({ rule: 'TR-2', code: 'CREDENTIAL_DATE_INVALID' })
  })

  it('is no code of the checks before it: a credential that fails check 2 reports check 2', async () => {
    const p = await probe(invalid((c) => (c.proof.ok = false)))
    expect(failureOf(p)).toEqual({ rule: 'TR-2', code: 'SIGNATURE_INVALID' })
  })
})

describe('check 7: anchoring and digest state (IDX-VT-EVAL-4)', () => {
  it('history_complete false and no anchoring: trusted null and ANCHORING_UNKNOWN (TR-4), the only null', async () => {
    const s = withProbe()
    s.historyComplete = false
    breaker(7).apply(s)
    const p = await probe(s)
    expect(p.trusted).toBeNull()
    expect(failureOf(p)).toEqual({ rule: 'TR-4', code: 'ANCHORING_UNKNOWN' })
  })

  it('history_complete false but the anchoring is indexed: the credential passes', async () => {
    const s = withProbe()
    s.historyComplete = false
    expect((await probe(s)).trusted).toBe(true)
  })

  it('a relied-on credential with trusted null makes the DID untrusted with failure null', async () => {
    const s = baseline()
    s.historyComplete = false
    s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'sc-a').digests?.sha384)
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: null })
    expect(resultOf(r, 'sc-a').trusted).toBeNull()
  })

  it('REVOCABLE: a revoked digest row fails DIGEST_REVOKED', async () => {
    const s = baseline()
    s.digests[0].revoked = T(70)
    const r = await resolved(point(s), { did: DID.a })
    expect(failureOf(resultOf(r, 'sc-a'))).toEqual({ rule: 'TR-4', code: 'DIGEST_REVOKED' })
    expect(r).toMatchObject({ trusted: false, failure: null })
  })

  it('...also once the revoked row has ended', async () => {
    const s = baseline()
    Object.assign(s.digests[0], { revoked: T(70), deleted: true, deletedHeight: 90, endReason: 'REVOKED' })
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a').failure.code).toBe('DIGEST_REVOKED')
  })

  it.each([
    'EXPIRED',
    'GENESIS_REMOVED',
  ] as const)('an ended row (%s) fails DIGEST_EXPIRED whatever validUntil says', async (reason) => {
    const s = baseline()
    cr(s, 'sc-a').validUntil = T(5000)
    Object.assign(s.digests[0], { deleted: true, deletedHeight: 90, endReason: reason })
    const r = await resolved(point(s), { did: DID.a })
    expect(failureOf(resultOf(r, 'sc-a'))).toEqual({ rule: 'TR-4', code: 'DIGEST_EXPIRED' })
  })

  it('a row created after the first ended is a different entry and never restores the credential', async () => {
    const s = baseline()
    Object.assign(s.digests[0], { revoked: T(70) })
    s.digests.push({ ...s.digests[0], id: '9', revoked: null, createdHeight: 80 })
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a').failure.code).toBe('DIGEST_REVOKED')
  })

  it('digestEntry is the row named by digest_entry_id, not the newest one', async () => {
    const s = baseline()
    s.digests.push({ ...s.digests[0], id: '9', createdHeight: 80 })
    const r = await resolved(point(s), { did: DID.a, evidence: true })
    expect(resultOf(r, 'sc-a').evidence.digestEntry.id).toBe('1')
  })

  it('REVOCABLE with no row for the anchoring: NOT_ANCHORED', async () => {
    const s = baseline()
    anchoringOf(s, 'sc-a').digestEntryId = null
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a').failure.code).toBe('NOT_ANCHORED')
  })

  it('DIGEST (not revocable): a digest row of the same digest is not consulted', async () => {
    const s = withProbe()
    s.digests.push({
      id: '8',
      digest: cr(s, 'p').digests?.sha384 ?? '',
      vsId: '3',
      schemaId: '3',
      createdHeight: 60,
      revoked: T(70),
      expires: DIGEST_EXPIRES,
      deleted: false,
      deletedHeight: null,
      endReason: null,
    })
    expect((await probe(s)).trusted).toBe(true)
  })

  it('the digest is read under the digest_algorithm of the schema (sha512)', async () => {
    const s = withProbe()
    sch(s, '3').digestAlgorithm = 'sha512'
    expect((await probe(s)).failure.code).toBe('NOT_ANCHORED')
    const a = s.anchorings.find((x) => x.digest === 'sha384:p')
    if (!a) throw new Error('no anchoring')
    a.digest = 'sha512:p'
    expect((await probe(s)).trusted).toBe(true)
  })

  it.each([
    [
      'another entry',
      (s: State) => {
        anchoringOf(s, 'p').payerVsId = '4'
      },
    ],
    [
      'another schema',
      (s: State) => {
        anchoringOf(s, 'p').schemaId = '4'
      },
    ],
  ])('an anchoring under %s is disregarded: NOT_ANCHORED', async (_n, mutate) => {
    const s = withProbe()
    mutate(s)
    expect((await probe(s)).failure.code).toBe('NOT_ANCHORED')
  })

  it('a store_digest anchors nothing: only credential_issuance rows count (a Digest row alone is not an anchoring)', async () => {
    const s = baseline()
    s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'sc-a').digests?.sha384)
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a').failure.code).toBe('NOT_ANCHORED')
  })
})

describe('checks 8 to 11 reported in their own order', () => {
  it('check 11 reads the trust of the issuer: not trusted -> resolvesAsVs false and ISSUER_NOT_VS', async () => {
    const s = withProbe()
    breaker(11).apply(s)
    const p = await probe(s)
    expect(p.issuer).toEqual({ did: DID.b, vsId: '3', resolvesAsVs: false })
    expect(p.failure.code).toBe('ISSUER_NOT_VS')
  })

  it('check 11 is not tested on a self-issued Service credential', async () => {
    const s = baseline()
    cr(s, 'oc-a').proof.ok = false
    const r = await resolved(point(s), { did: DID.a })
    expect(resultOf(r, 'sc-a')).toMatchObject({ trusted: true })
    expect(resultOf(r, 'sc-a').issuer.resolvesAsVs).toBeUndefined()
  })

  it('resolvesAsVs is present whatever the earlier checks gave, ANCHORING_UNKNOWN included', async () => {
    const s = withProbe()
    s.historyComplete = false
    breaker(7).apply(s)
    const p = await probe(s)
    expect(p.issuer.resolvesAsVs).toBe(true)
  })
})

// L5970: a VTJSC record that no `vtjscs` lists is the record of no party: from the re-evaluation of the DID until the
// first block from which a `vtjscs` lists it, the schema it names for a credential, the classification and the outcome
// of checks 3 and 4 are those stored then
describe('a record that no vtjscs lists (L5970)', () => {
  const PASS = { code: null, rule: null, unknown: false }
  const stored = (over: Record<string, unknown> = {}) => ({
    schemaId: '3',
    ecosystemId: '1',
    ecsKind: 'PERSONA',
    public: true,
    schema: PASS,
    conformance: PASS,
    vtjscSigner: PASS,
    ...over,
  })
  // the record of schema 3 is listed from `from` (none when null); the credential carries what the re-evaluation fixed
  const world = (from: number | null, fixed: ReturnType<typeof stored> | null, now: (s: State) => void = () => {}) => {
    const s = withProbe()
    vtj(s, '3').listedFrom = from === null ? {} : { '1': from }
    cr(s, 'p').vtjscSchemaId = '3'
    cr(s, 'p').unlisted = fixed as never
    now(s)
    return s
  }
  const renamed = (s: State) => {
    vtj(s, '3').vprRef = `vpr:verana:${VPR}:cs:4`
    vtj(s, '3').digestSri = sch(s, '4').jsonSchemaDigestSri
  }

  it('the outcome stored holds whatever a later fetch finds at that address', async () => {
    const p = await probe(world(null, stored(), renamed))
    expect(p).toMatchObject({ trusted: true, failure: null, schemaId: '3', ecsKind: 'PERSONA' })
  })

  it('with nothing stored, the record names another schema than the stored one: SCHEMA_NOT_RESOLVED', async () => {
    const p = await probe(world(null, null, renamed))
    expect(p).toMatchObject({ trusted: false, schemaId: null, ecsKind: null })
    expect(failureOf(p)).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
  })

  it.each([
    ['schema', { code: 'SCHEMA_NOT_RESOLVED', rule: 'TR-3', unknown: false }, 'SCHEMA_NOT_RESOLVED', 'TR-3'],
    [
      'conformance',
      { code: 'CREDENTIAL_NOT_CONFORMANT', rule: 'TR-3', unknown: false },
      'CREDENTIAL_NOT_CONFORMANT',
      'TR-3',
    ],
    ['vtjscSigner', { code: 'VTJSC_ISSUER_MISMATCH', rule: 'TR-3', unknown: false }, 'VTJSC_ISSUER_MISMATCH', 'TR-3'],
    [
      'vtjscSigner',
      { code: 'VTJSC_SIGNATURE_INVALID', rule: 'TR-3', unknown: false },
      'VTJSC_SIGNATURE_INVALID',
      'TR-3',
    ],
  ])('the stored outcome of check %s is reported, whatever the record says now', async (check, outcome, code, rule) => {
    const p = await probe(world(null, stored({ [check]: outcome })))
    expect(failureOf(p)).toEqual({ rule, code })
    expect(p.trusted).toBe(false)
  })

  it('the stored classification decides the count: a credential stored as no essential schema is not counted', async () => {
    const s = baseline()
    cr(s, 'sc-a').unlisted = stored({ schemaId: '1', ecsKind: null }) as never
    vtj(s, '1').listedFrom = {}
    const r = await resolved(point(s), { did: DID.a })
    expect(r).toMatchObject({ trusted: false, failure: { code: 'SERVICE_CREDENTIAL_MISSING' } })
  })

  it('from the block a vtjscs lists the record the stored outcome is no longer read', async () => {
    const fixed = stored({ vtjscSigner: { code: 'VTJSC_ISSUER_MISMATCH', rule: 'TR-3', unknown: false } })
    expect((await probe(world(101, fixed))).failure.code).toBe('VTJSC_ISSUER_MISMATCH')
    expect((await probe(world(100, fixed))).failure).toBeNull()
    expect((await probe(world(40, fixed))).failure).toBeNull()
  })

  it('a record once listed is read as it is now, also when its copy resolves no more or names an unlisted schema', async () => {
    const failed = stored({ vtjscSigner: { code: 'VTJSC_SIGNATURE_INVALID', rule: 'TR-3', unknown: false } })
    const dropped = (s: State) =>
      void Object.assign(vtj(s, '3'), { resolves: false, vprRef: null, vprSchemaId: null, digestSri: null })
    const otherEcosystem = (s: State) => {
      renamed(s)
      vtj(s, '3').listedFrom = { '9': 60 }
    }
    for (const fixed of [stored(), failed])
      for (const now of [dropped, otherEcosystem]) {
        const p = await probe(world(60, fixed, now))
        expect(p).toMatchObject({ trusted: false, schemaId: null, ecsKind: null })
        expect(failureOf(p)).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
      }
  })

  it('a record that a vtjscs lists names its schema for the credential only when it is the stored one', async () => {
    const s = world(0, null, renamed)
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
    cr(s, 'p').vtjscSchemaId = '4'
    expect(await probe(s)).toMatchObject({ schemaId: '4' })
    cr(s, 'p').vtjscSchemaId = null
    expect(failureOf(await probe(s))).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
  })
})
