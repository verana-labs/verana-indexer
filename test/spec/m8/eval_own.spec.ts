// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-EVAL-14: the own result (spec L5956-6001), the end of a key (L5826, L5855, L6037) and the DID methods of
// VT-SIG-1 (L5855, L6014)
import type { State } from './_contract'
import { evaluate, resolvedNames } from './_contract'
import { failureOf, resolved } from './_expect'
import {
  addSchema,
  after,
  anchoringOf,
  baseline,
  CLOCK,
  clone,
  cr,
  DID,
  DIGEST_EXPIRES,
  digestOf,
  ev,
  mkAccreditation,
  mkParticipation,
  mkService,
  point,
  resultOf,
  sameInstant,
  sch,
  svc,
  T,
  VPR,
  vtj,
  withProbe,
} from './_world'

jest.setTimeout(120_000)

const HOLDER_PROCESS = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
const NOT_CONFORMING =
  '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["noSuchMember"]}'

const KEY = (did: string) => ({ verificationMethod: `${did}#k1`, key: `${did}#k1` })

// the probe `p`: a Persona credential C presents, issued and anchored by B
const resolveC = (s: State, over: { at?: string } = {}) =>
  resolved(point(s, over.at ? { clock: { ...CLOCK, overrides: { 100: over.at } } } : {}), {
    did: DID.c,
    vsId: '4',
    evidence: true,
    presentations: true,
  })
const probe = async (s: State, over: { at?: string } = {}): Promise<any> => resultOf(await resolveC(s, over), 'p')
const hasResult = (body: any, key: string): boolean =>
  body.credentials.some((c: any) => c.id === `https://creds.test/${key}.json`)

const own = (p: any) => (p.ownFailure ? { rule: p.ownFailure.rule, code: p.ownFailure.code } : null)
const f = (code: string, rule: string) => ({ rule, code })

const FAR = '2030-01-01T00:00:00Z'
const FAR_END = { atTime: FAR, rule: 'TR-4', code: 'DIGEST_EXPIRED' }

// The probe under a holder process and a revocable digest, anchored under an ISSUER entry, every own part passing
function rich(): State {
  const s = withProbe()
  // the schema its VTJSC named at the last fetch, whatever the record becomes
  cr(s, 'p').vtjscSchemaId = '3'
  Object.assign(sch(s, '3'), {
    holderOnboardingMode: HOLDER_PROCESS,
    credentialAnchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
  })
  s.accreditations.push(
    mkAccreditation('10', '3', '3', 'ISSUER'),
    mkAccreditation('20', '4', '3', 'HOLDER', { validatorAccreditationId: '10' })
  )
  Object.assign(anchoringOf(s, 'p'), { issuerAccreditationId: '10', issuerVsId: null, digestEntryId: '9' })
  s.digests.push({ ...clone(digestOf(s, 'sc-a')), id: '9', digest: cr(s, 'p').digests?.sha384 ?? '', vsId: '3' })
  Object.assign(s.digests[s.digests.length - 1], { schemaId: '3', expires: FAR })
  return s
}

const rotateC = (s: State, transitionUntil: string) => {
  svc(s, '4').vids = [
    { vid: DID.c, acquiredHeight: 10, replacedHeight: 80, transitionUntil },
    { vid: 'did:web:c2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
  ]
}

describe('the table of the parts (L5963): own parts give ownFailure, other parts do not', () => {
  const unanchor = (s: State) => {
    s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, 'p').digests?.sha384)
  }
  const excluded = (s: State) => void s.participations.push(mkParticipation('3', '3', 'ISSUER', { excluded: true }))
  type Row = [string, (s: State) => void, ReturnType<typeof f> | null, ReturnType<typeof f>]
  const sub = f('SUBJECT_MISMATCH', 'VT-CRED-W3C-LINKED-VP')
  const ROWS: Row[] = [
    [
      '1 own: subject',
      (s) => {
        cr(s, 'p').subjectId = 'did:web:nobody.test'
      },
      sub,
      sub,
    ],
    // the anchoring kept depends on the match, so the own part of check 7 fails too
    [
      '2 other: issuer match',
      (s) => {
        cr(s, 'p').issuerDid = 'did:web:ghost.test'
      },
      f('NOT_ANCHORED', 'TR-4'),
      f('IDENTIFIER_NOT_MATCHED', 'TR-10'),
    ],
    ...(
      [
        ['DID_METHOD_NOT_ALLOWED', 'VT-SIG-1'],
        ['DID_DOCUMENT_NOT_FETCHED', 'TR-2'],
        ['SIGNATURE_INVALID', 'TR-2'],
      ] as const
    ).map(
      ([code, rule]): Row => [
        `2 own: the stored proof, ${code}`,
        (s) => {
          cr(s, 'p').proof = { ok: false, error: code, verificationMethod: null, key: null }
        },
        f(code, rule),
        f(code, rule),
      ]
    ),
    [
      '2 other: key not listed',
      (s) => {
        ev(s, DID.b).keys = []
      },
      null,
      f('SIGNATURE_INVALID', 'TR-2'),
    ],
    [
      '2 other: no document of the issuer',
      (s) => {
        Object.assign(ev(s, DID.b), { didDocumentFetchedAtBlock: null, keys: [] })
      },
      null,
      f('DID_DOCUMENT_NOT_FETCHED', 'TR-2'),
    ],
    [
      '2 other: key ended',
      (s) => {
        cr(s, 'p').proof.keys = [{ ...KEY(DID.b), expires: T(90) }]
      },
      null,
      f('SIGNATURE_INVALID', 'TR-2'),
    ],
    [
      '3 own: no own schema',
      (s) => {
        cr(s, 'p').vtjscSchemaId = null
      },
      f('SCHEMA_NOT_RESOLVED', 'TR-3'),
      f('SCHEMA_NOT_RESOLVED', 'TR-3'),
    ],
    [
      '3 other: record gone',
      (s) => {
        vtj(s, '3').resolves = false
      },
      null,
      f('SCHEMA_NOT_RESOLVED', 'TR-3'),
    ],
    [
      '3 other: record digest',
      (s) => {
        vtj(s, '3').digestSri = 'sha384-other'
      },
      null,
      f('SCHEMA_NOT_RESOLVED', 'TR-3'),
    ],
    [
      '3 other: record names another schema',
      (s) => {
        cr(s, 'p').vtjscSchemaId = '3'
        vtj(s, '3').vprRef = `vpr:verana:${VPR}:cs:2`
      },
      null,
      f('SCHEMA_NOT_RESOLVED', 'TR-3'),
    ],
    [
      '3 own: not public',
      (s) => {
        sch(s, '3').presentationMode = 'PRESENTATION_MODE_ON_REQUEST'
      },
      f('SCHEMA_NOT_PUBLIC', 'VT-CRED-W3C-LINKED-VP'),
      f('SCHEMA_NOT_PUBLIC', 'VT-CRED-W3C-LINKED-VP'),
    ],
    [
      '3 own: not conformant',
      (s) => {
        sch(s, '3').jsonSchema = NOT_CONFORMING
      },
      f('CREDENTIAL_NOT_CONFORMANT', 'TR-3'),
      f('CREDENTIAL_NOT_CONFORMANT', 'TR-3'),
    ],
    [
      '4 other: signer',
      (s) => {
        vtj(s, '3').signerDid = DID.a
      },
      null,
      f('VTJSC_ISSUER_MISMATCH', 'TR-3'),
    ],
    [
      '4 other: VTJSC proof',
      (s) => {
        vtj(s, '3').proof = { ok: false, verificationMethod: null, key: null }
      },
      null,
      f('VTJSC_SIGNATURE_INVALID', 'TR-3'),
    ],
    [
      '4 other: VTJSC signer of an unlisted method',
      (s) => {
        vtj(s, '3').proof = { ok: false, error: 'DID_METHOD_NOT_ALLOWED', verificationMethod: null, key: null }
      },
      null,
      f('DID_METHOD_NOT_ALLOWED', 'VT-SIG-1'),
    ],
    [
      '5 other: WL-ECS',
      (s) => {
        s.ecsWhitelist = []
      },
      null,
      f('ECOSYSTEM_NOT_WHITELISTED', 'TR-7'),
    ],
    [
      '6 own: expired',
      (s) => {
        cr(s, 'p').validUntil = T(90)
      },
      f('CREDENTIAL_EXPIRED', 'TR-2'),
      f('CREDENTIAL_EXPIRED', 'TR-2'),
    ],
    [
      '6 own: date not valid',
      (s) => {
        cr(s, 'p').datesValid = false
      },
      f('CREDENTIAL_DATE_INVALID', 'TR-2'),
      f('CREDENTIAL_DATE_INVALID', 'TR-2'),
    ],
    ['7 own: not anchored', unanchor, f('NOT_ANCHORED', 'TR-4'), f('NOT_ANCHORED', 'TR-4')],
    [
      '7 own: history incomplete',
      (s) => {
        unanchor(s)
        s.historyComplete = false
      },
      f('ANCHORING_UNKNOWN', 'TR-4'),
      f('ANCHORING_UNKNOWN', 'TR-4'),
    ],
    [
      '7 own: digest revoked',
      (s) => {
        s.digests[s.digests.length - 1].revoked = T(80)
      },
      f('DIGEST_REVOKED', 'TR-4'),
      f('DIGEST_REVOKED', 'TR-4'),
    ],
    [
      '7 own: digest expired',
      (s) => {
        s.digests[s.digests.length - 1].expires = T(90)
      },
      f('DIGEST_EXPIRED', 'TR-4'),
      f('DIGEST_EXPIRED', 'TR-4'),
    ],
    [
      '8 own: issuer',
      (s) => {
        s.accreditations[0].schemaId = '4'
      },
      f('ISSUER_NOT_AUTHORIZED', 'TR-5'),
      f('ISSUER_NOT_AUTHORIZED', 'TR-5'),
    ],
    [
      '9 own: holder',
      (s) => {
        s.accreditations.pop()
      },
      f('HOLDER_NOT_RECOGNIZED', 'TR-9'),
      f('HOLDER_NOT_RECOGNIZED', 'TR-9'),
    ],
    ['10 other: exclusion of the issuer', excluded, null, f('EXCLUDED', 'TR-12')],
    [
      '10 other: exclusion of the holder itself',
      (s) => void s.participations.push(mkParticipation('4', '3', 'HOLDER', { excluded: true })),
      null,
      f('EXCLUDED', 'TR-9'),
    ],
    [
      '11 other: issuer not a VS',
      (s) => {
        cr(s, 'sc-b').proof.ok = false
      },
      null,
      f('ISSUER_NOT_VS', 'TR-6'),
    ],
  ]

  it('the world of the rows passes', async () => {
    const p = await probe(rich())
    expect(p).toMatchObject({ trusted: true, failure: null, ownFailure: null, ownEnds: [FAR_END], ownNamed: true })
    expect(p.digestSri).toMatch(/^sha384-/)
  })

  it.each(ROWS)('%s', async (_name, change, ownWant, want) => {
    const s = rich()
    change(s)
    const p = await probe(s)
    expect({ failure: failureOf(p), ownFailure: own(p) }).toEqual({ failure: want, ownFailure: ownWant })
  })

  it('an other part before the own one gives failure, and the own one stays in ownFailure', async () => {
    const s = rich()
    vtj(s, '3').resolves = false
    cr(s, 'p').validUntil = T(90)
    const p = await probe(s)
    expect(failureOf(p)).toEqual(f('SCHEMA_NOT_RESOLVED', 'TR-3'))
    expect(own(p)).toEqual(f('CREDENTIAL_EXPIRED', 'TR-2'))
    expect(p.schemaId).toBeNull()
    expect(p.evidence.ownSchemaId).toBe('3')
  })

  it('a credential in another container has its failure as ownFailure, no ownEnds and ownNamed false (L5983)', async () => {
    const s = rich()
    Object.assign(cr(s, 'p'), { container: 'OTHER', validUntil: T(200) })
    const p = await probe(s)
    expect(own(p)).toEqual(failureOf(p))
    expect(p).toMatchObject({ ownEnds: [], ownNamed: false })
    expect(p.evidence).toMatchObject({ ownSchemaId: null, verificationMethods: null })
  })
})

describe('the two cases of the table (L5977, L5999)', () => {
  const lateSubject = (s: State) => {
    svc(s, '4').vids = [{ vid: DID.c, acquiredHeight: 60, replacedHeight: null, transitionUntil: null }]
  }

  it('schemaId null, subject matched at T and not at t: SCHEMA_NOT_RESOLVED over ownFailure SUBJECT_MISMATCH', async () => {
    const s = rich()
    lateSubject(s)
    expect(failureOf(await probe(s))).toEqual(f('SUBJECT_MISMATCH', 'VT-CRED-W3C-LINKED-VP'))
    vtj(s, '3').resolves = false
    const p = await probe(s)
    expect(failureOf(p)).toEqual(f('SCHEMA_NOT_RESOLVED', 'TR-3'))
    expect(own(p)).toEqual(f('SUBJECT_MISMATCH', 'VT-CRED-W3C-LINKED-VP'))
    expect(p.ownNamed).toBe(false)
  })

  it('a schema created after the VTJSC named it becomes the own schema at its creation', async () => {
    const s = rich()
    cr(s, 'p').vtjscSchemaId = '9'
    Object.assign(vtj(s, '3'), { vprRef: `vpr:verana:${VPR}:cs:9`, vprSchemaId: null })
    const before = await probe(s)
    expect(own(before)).toEqual(f('SCHEMA_NOT_RESOLVED', 'TR-3'))
    expect(before.evidence.ownSchemaId).toBe('9')
    expect(before.ownNamed).toBe(false)

    addSchema(s, '9', { ...clone(sch(s, '3')), id: '9' })
    s.vtjsc.pop()
    anchoringOf(s, 'p').schemaId = '9'
    s.accreditations[0].schemaId = '9'
    s.accreditations[1].schemaId = '9'
    s.digests[s.digests.length - 1].schemaId = '9'
    const p = await probe(s)
    expect(own(p)).toBeNull()
    expect(failureOf(p)).toEqual(f('SCHEMA_NOT_RESOLVED', 'TR-3'))
    expect(p.ownNamed).toBe(true)
  })

  it('own check 3 is computed under the own schema, not taken from the outcome stored for an unlisted record', async () => {
    const s = rich()
    vtj(s, '3').listedFrom = {}
    const stored = { code: 'SCHEMA_NOT_RESOLVED', rule: 'TR-3', unknown: false }
    const passed = { code: null, rule: null, unknown: false }
    cr(s, 'p').unlisted = {
      schemaId: null,
      ecosystemId: null,
      ecsKind: null,
      public: false,
      schema: stored,
      conformance: passed,
      vtjscSigner: passed,
      vtjscKeys: [],
    }
    const p = await probe(s)
    expect(failureOf(p)).toEqual(f('SCHEMA_NOT_RESOLVED', 'TR-3'))
    expect(own(p)).toBeNull()
  })
})

describe('check 3 tests its conditions in one order (L5857)', () => {
  it('not resolved, then not public, then not conformant', async () => {
    const s = rich()
    Object.assign(sch(s, '3'), { presentationMode: 'PRESENTATION_MODE_ON_REQUEST', jsonSchema: NOT_CONFORMING })
    expect((await probe(s)).failure.code).toBe('SCHEMA_NOT_PUBLIC')
    vtj(s, '3').resolves = false
    expect((await probe(s)).failure.code).toBe('SCHEMA_NOT_RESOLVED')
  })
})

describe('ownEnds (L5985)', () => {
  const END = {
    subject: (atTime: string) => ({ atTime, rule: 'VT-CRED-W3C-LINKED-VP', code: 'SUBJECT_MISMATCH' }),
    validity: (atTime: string) => ({ atTime, rule: 'TR-2', code: 'CREDENTIAL_EXPIRED' }),
    digest: (atTime: string) => ({ atTime, rule: 'TR-4', code: 'DIGEST_EXPIRED' }),
    holder: (atTime: string) => ({ atTime, rule: 'TR-9', code: 'HOLDER_NOT_RECOGNIZED' }),
  }
  const holder = (s: State, id: string) => {
    const h = s.accreditations.find((a) => a.id === id)
    if (!h) throw new Error(id)
    return h
  }
  const addHolder = (s: State, id: string, effectiveUntil: string | null) =>
    s.accreditations.push(mkAccreditation(id, '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveUntil }))

  const ends = (): State => {
    const s = rich()
    rotateC(s, T(400))
    cr(s, 'p').validUntil = T(300)
    s.digests[s.digests.length - 1].expires = T(500)
    holder(s, '20').effectiveUntil = T(200)
    return s
  }

  it('lists the four items in the order of the parts', async () => {
    expect((await probe(ends())).ownEnds).toEqual([
      END.subject(T(400)),
      END.validity(T(300)),
      END.digest(T(500)),
      END.holder(T(200)),
    ])
  })

  it('tests each part whatever fails first', async () => {
    const s = ends()
    cr(s, 'p').proof = { ok: false, verificationMethod: null, key: null }
    const p = await probe(s)
    expect(own(p)).toEqual(f('SIGNATURE_INVALID', 'TR-2'))
    expect(p.ownEnds).toHaveLength(4)
  })

  it('takes the latest effective_until of every passing HOLDER entry, those check 10 excludes included', async () => {
    const s = ends()
    addHolder(s, '21', T(250))
    s.participations.push(mkParticipation('4', '3', 'HOLDER', { excluded: true }))
    const p = await probe(s)
    expect(p.ownEnds.at(-1)).toEqual(END.holder(T(250)))
    expect(failureOf(p)).toEqual(f('EXCLUDED', 'TR-9'))
    expect(own(p)).toBeNull()
  })

  it('gives no HOLDER item when one passing entry has no effective_until', async () => {
    const s = ends()
    addHolder(s, '21', null)
    expect((await probe(s)).ownEnds.map((e: any) => e.code)).not.toContain('HOLDER_NOT_RECOGNIZED')
  })

  it('a part that does not pass gives no item', async () => {
    const s = ends()
    cr(s, 'p').validUntil = T(90)
    holder(s, '20').effectiveUntil = T(90)
    s.digests[s.digests.length - 1].revoked = T(80)
    expect((await probe(s)).ownEnds).toEqual([END.subject(T(400))])
  })

  it('takes the earliest transition_until of the FORMER matches of check 1, the subject apart', async () => {
    const s = ends()
    cr(s, 'p').subjectId = 'did:web:old.test'
    svc(s, '4').vids.push({ vid: 'did:web:old.test', acquiredHeight: 10, replacedHeight: 70, transitionUntil: T(350) })
    expect((await probe(s)).ownEnds[0]).toEqual(END.subject(T(350)))
  })

  it('the end of a key is no part of the own result (L5958)', async () => {
    const s = rich()
    cr(s, 'p').proof.keys = [{ ...KEY(DID.b), expires: T(90) }]
    vtj(s, '3').proof.keys = [{ ...KEY(DID.ecs), revoked: T(95) }]
    const p = await probe(s)
    expect(p).toMatchObject({ trusted: false, ownFailure: null, ownEnds: [FAR_END], ownNamed: true })
    expect(sameInstant(p.expiresAtTime, T(90))).toBe(true)
  })
})

describe('ownNamed (L5992)', () => {
  const lastDigest = (s: State) => s.digests[s.digests.length - 1]
  const CASES: [string, boolean, (s: State) => void][] = [
    [
      'an expired credential',
      true,
      (s) => {
        cr(s, 'p').validUntil = T(90)
      },
    ],
    [
      'an expired digest',
      true,
      (s) => {
        lastDigest(s).expires = T(90)
      },
    ],
    [
      'an other part',
      true,
      (s) => {
        s.ecsWhitelist = []
      },
    ],
    [
      'a date that is not valid',
      false,
      (s) => {
        cr(s, 'p').datesValid = false
      },
    ],
    [
      'a revoked digest',
      false,
      (s) => {
        lastDigest(s).revoked = T(80)
      },
    ],
    [
      'a later part failing after the first failure',
      false,
      (s) => {
        cr(s, 'p').validUntil = T(90)
        s.accreditations.pop()
      },
    ],
  ]

  it.each(CASES)('%s: %s', async (_name, want, change) => {
    const s = rich()
    change(s)
    expect((await probe(s)).ownNamed).toBe(want)
  })
})

describe('the end of a key (L5826, L5855)', () => {
  it.each([
    ['before the end', after(100, 1), true],
    ['at the end', T(100), false],
    ['after the end', T(99), false],
  ])('checks 2 and 4, %s, by expires and by revoked', async (_name, end, passes) => {
    for (const member of ['expires', 'revoked'] as const) {
      const two = rich()
      cr(two, 'p').proof.keys = [{ ...KEY(DID.b), [member]: end }]
      expect(failureOf(await probe(two))).toEqual(passes ? null : f('SIGNATURE_INVALID', 'TR-2'))
      const four = rich()
      vtj(four, '3').proof.keys = [{ ...KEY(DID.ecs), [member]: end }]
      expect(failureOf(await probe(four))).toEqual(passes ? null : f('VTJSC_SIGNATURE_INVALID', 'TR-3'))
    }
  })

  it('check 4 and expiresAtTime read the keys stored for an unlisted record', async () => {
    const s = rich()
    vtj(s, '3').listedFrom = {}
    const passed = { code: null, rule: null, unknown: false }
    const unlisted = (expires: string) => ({
      schemaId: '3',
      ecosystemId: '1',
      ecsKind: 'PERSONA',
      public: true,
      schema: passed,
      conformance: passed,
      vtjscSigner: passed,
      vtjscKeys: [{ verificationMethod: `${DID.ecs}#k1`, digestSri: 'sha384-x', expires, revoked: null }],
    })
    cr(s, 'p').unlisted = unlisted(T(200))
    const before = await probe(s)
    expect(before.failure).toBeNull()
    expect(sameInstant(before.expiresAtTime, T(200))).toBe(true)
    cr(s, 'p').unlisted = unlisted(T(90))
    const p = await probe(s)
    expect(failureOf(p)).toEqual(f('VTJSC_SIGNATURE_INVALID', 'TR-3'))
    expect(p.ownFailure).toBeNull()
  })

  it('expiresAtTime of d follows the key of a relied-on credential', async () => {
    const s = baseline()
    cr(s, 'oc-a').proof.keys = [{ ...KEY(DID.a), revoked: T(200) }]
    const r = await resolved(point(s), { did: DID.a })
    expect(sameInstant(r.expiresAtTime, T(200))).toBe(true)
  })

  const vp = (s: State, did: string, i: number) => ev(s, did).presentations[i]
  const probeVp = (s: State) => ev(s, DID.c).presentations[ev(s, DID.c).presentations.length - 1]
  const ended = (at: string) => [{ ...KEY(DID.c), expires: at }]

  it('a presentation is no longer signed from the end: it is disregarded with what it carries', async () => {
    const s = rich()
    probeVp(s).proofKeys = ended(after(100, 1))
    probeVp(s).notYetValid = [{ id: 'urn:late', validFrom: T(200) }]
    const before = await resolveC(s)
    expect(before.presentations.at(-1)).toMatchObject({ signatureValid: true })
    expect(before.presentations.at(-1).notYetValid).toHaveLength(1)
    expect(sameInstant(resultOf(before, 'p').expiresAtTime, after(100, 1))).toBe(true)
    expect(resultOf(before, 'p').ownEnds).toEqual([FAR_END])

    const at = await resolveC(s, { at: after(100, 1) })
    expect(hasResult(at, 'p')).toBe(false)
    expect(at.presentations.at(-1)).toMatchObject({
      signatureValid: false,
      verificationMethods: [{ id: `${DID.c}#k1`, expires: after(100, 1), revoked: null }],
      credentialIds: ['https://creds.test/p.json'],
      notYetValid: [],
    })
  })

  it('one of two presentations keeps the credential, which ends with the later of them', async () => {
    const s = rich()
    probeVp(s).proofKeys = ended(T(90))
    const second = { ...clone(probeVp(s)), endpoint: 'https://c.test/vp/3b.json', proofKeys: ended(T(200)) }
    ev(s, DID.c).presentations.push(second)
    const p = await probe(s)
    expect(sameInstant(p.expiresAtTime, T(200))).toBe(true)
    expect(p.evidence.linkedVps).toEqual([{ serviceId: second.serviceId, endpoint: second.endpoint }])
    // none when one of them has no end
    probeVp(s).proofKeys = undefined
    expect(sameInstant((await probe(s)).expiresAtTime, FAR)).toBe(true)
  })

  it('clears the resolved names, for the key of a proof and for the key of the presentation', async () => {
    const names = (s: State) => resolvedNames(point(s), '2')
    expect((await names(baseline()))?.service_name).toBe('Alpha Service')
    const proofKey = baseline()
    cr(proofKey, 'sc-a').proof.keys = [{ ...KEY(DID.a), expires: T(90) }]
    expect((await names(proofKey))?.service_name).toBeNull()
    const vpKey = baseline()
    vp(vpKey, DID.a, 0).proofKeys = [{ ...KEY(DID.a), expires: T(90) }]
    expect((await names(vpKey))?.service_name).toBeNull()
  })
})

describe('a DID method that VT-SIG-1 does not list (L6014)', () => {
  const D = 'did:key:z6MkExample'
  const world = () => {
    const s = baseline()
    s.services.push(mkService('5', '2', D))
    return s
  }

  it('gives DID_METHOD_NOT_ALLOWED with rule VS-REQ-1, with no stored evaluation', async () => {
    const r = await resolved(point(world()), { did: D, evidence: true })
    expect(r).toMatchObject({ trusted: false, failure: f('DID_METHOD_NOT_ALLOWED', 'VS-REQ-1'), credentials: [] })
    expect(r.evidence).toMatchObject({ didDocumentFetchedAtBlock: null, didDocumentError: null })
  })

  it('and with one', async () => {
    const s = world()
    s.evaluations.push({ ...clone(ev(s, DID.a)), did: D, presentations: [], credentials: [] })
    const r = await resolved(point(s), { did: D })
    expect(r.failure).toEqual(f('DID_METHOD_NOT_ALLOWED', 'VS-REQ-1'))
  })

  it('a DID that no entry held is still 404', async () => {
    expect((await evaluate(point(baseline()), { did: D })).status).toBe(404)
  })
})

describe('the response fields (L6241)', () => {
  it('gives the verification methods of the proofs with their dates, null when a proof did not verify', async () => {
    const s = rich()
    cr(s, 'p').proof.keys = [
      { ...KEY(DID.b), expires: T(200) },
      { verificationMethod: `${DID.b}#k2`, key: `${DID.b}#k2`, revoked: T(300) },
    ]
    ev(s, DID.b).keys.push(`${DID.b}#k2`)
    const p = await probe(s)
    expect(p.evidence.verificationMethods.map((m: any) => [m.id, m.expires, m.revoked])).toEqual([
      [`${DID.b}#k1`, T(200), null],
      [`${DID.b}#k2`, null, T(300)],
    ])
    expect(sameInstant(p.expiresAtTime, T(200))).toBe(true)
    cr(s, 'p').proof = { ok: false, verificationMethod: null, key: null }
    expect((await probe(s)).evidence.verificationMethods).toBeNull()
  })

  it('gives the dates of the keys of the DID Document', async () => {
    const s = baseline()
    ev(s, DID.a).keyDates = { [`${DID.a}#k1`]: { expires: DIGEST_EXPIRES } }
    const r = await resolved(point(s), { did: DID.a, evidence: true })
    expect(r.evidence.verificationMethods[0]).toMatchObject({ expires: DIGEST_EXPIRES, revoked: null })
  })

  it('lists the ids of an unsigned presentation that was fetched (L6241)', async () => {
    const s = rich()
    const x = ev(s, DID.c).presentations[ev(s, DID.c).presentations.length - 1]
    x.signatureValid = false
    const r = await resolveC(s)
    expect(r.presentations.at(-1)).toMatchObject({
      signatureValid: false,
      verificationMethods: null,
      credentialIds: ['https://creds.test/p.json'],
    })
  })
})

// ---- the two invariants, over generated cases ---------------------------------------------------------------------

// mulberry32
const random = (seed: number) => {
  let a = seed
  return () => {
    a = (a + 0x6d2b79f5) | 0
    let t = Math.imul(a ^ (a >>> 15), 1 | a)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

// the place of each part in the table
const ORDER = [
  'SUBJECT_MISMATCH',
  'IDENTIFIER_NOT_MATCHED',
  'proof',
  'keys',
  'ownSchema',
  'record',
  'public',
  'conform',
  'vtjsc',
  'whitelist',
  'dates',
  'anchoring',
  'issuer',
  'holder',
  'exclusion',
  'issuerVs',
] as const
type Part = (typeof ORDER)[number]
const OWN: ReadonlySet<Part> = new Set<Part>([
  'SUBJECT_MISMATCH',
  'proof',
  'ownSchema',
  'public',
  'conform',
  'dates',
  'anchoring',
  'issuer',
  'holder',
])
const CODE: Record<Part, string> = {
  SUBJECT_MISMATCH: 'SUBJECT_MISMATCH',
  IDENTIFIER_NOT_MATCHED: 'IDENTIFIER_NOT_MATCHED',
  proof: 'SIGNATURE_INVALID',
  keys: 'SIGNATURE_INVALID',
  ownSchema: 'SCHEMA_NOT_RESOLVED',
  record: 'SCHEMA_NOT_RESOLVED',
  public: 'SCHEMA_NOT_PUBLIC',
  conform: 'CREDENTIAL_NOT_CONFORMANT',
  vtjsc: 'VTJSC_ISSUER_MISMATCH',
  whitelist: 'ECOSYSTEM_NOT_WHITELISTED',
  dates: 'CREDENTIAL_EXPIRED',
  anchoring: 'NOT_ANCHORED',
  issuer: 'ISSUER_NOT_AUTHORIZED',
  holder: 'HOLDER_NOT_RECOGNIZED',
  exclusion: 'EXCLUDED',
  issuerVs: 'ISSUER_NOT_VS',
}
const first = (parts: Set<Part>): Part | undefined => ORDER.find((p) => parts.has(p))

it('failure is the earliest of ownFailure and the first failing other part, but for the named case', async () => {
  const next = random(14)
  const some = () => next() < 0.13
  let exceptions = 0
  for (let n = 0; n < 400; n++) {
    const s = rich()
    const p = cr(s, 'p')
    const [late, noOwn, gone, unmatched, unanchored, revoked] = [some(), some(), some(), some(), some(), some()]
    const broken = new Set<Part>()
    const row = () => s.digests[s.digests.length - 1]
    if (next() < 0.1) {
      p.subjectId = 'did:web:nobody.test'
      broken.add('SUBJECT_MISMATCH')
    }
    if (unmatched) {
      p.issuerDid = 'did:web:ghost.test'
      broken.add('IDENTIFIER_NOT_MATCHED').add('anchoring')
    }
    const [failed, keyEnded] = [some(), some()]
    if (failed) {
      p.proof = { ok: false, verificationMethod: null, key: null }
      broken.add('proof')
    } else if (keyEnded) {
      p.proof.keys = [{ ...KEY(DID.b), expires: T(90) }]
      broken.add('keys')
    }
    if (noOwn) {
      p.vtjscSchemaId = null
      broken.add('ownSchema').add('record')
    }
    if (gone) {
      vtj(s, '3').resolves = false
      broken.add('record')
    }
    if (some()) {
      sch(s, '3').presentationMode = 'PRESENTATION_MODE_ON_REQUEST'
      broken.add('public')
    }
    if (some()) {
      sch(s, '3').jsonSchema = NOT_CONFORMING
      broken.add('conform')
    }
    if (some()) {
      vtj(s, '3').signerDid = DID.a
      broken.add('vtjsc')
    }
    if (some()) {
      s.ecsWhitelist = []
      broken.add('whitelist')
    }
    if (some()) {
      p.validUntil = T(90)
      broken.add('dates')
    }
    if (revoked) row().revoked = T(80)
    if (unanchored) s.anchorings = s.anchorings.filter((a) => a.digest !== p.digests?.sha384)
    if (revoked || unanchored) broken.add('anchoring')
    if (some()) {
      s.accreditations[0].schemaId = '4'
      broken.add('issuer')
    }
    if (some()) {
      s.accreditations.pop()
      broken.add('holder')
    }
    if (some()) {
      s.participations.push(mkParticipation('3', '3', 'ISSUER', { excluded: true }))
      broken.add('exclusion')
    }
    if (some()) {
      cr(s, 'sc-b').proof.ok = false
      broken.add('issuerVs')
    }
    // the subject matches at T and not at t: a kept anchoring needs an own schema, the record view a record too
    if (late) {
      svc(s, '4').vids = [{ vid: DID.c, acquiredHeight: 60, replacedHeight: null, transitionUntil: null }]
    }
    const anchored = !unanchored && !unmatched
    const ownParts = new Set([...broken].filter((x) => OWN.has(x)))
    const all = new Set(broken)
    if (late && anchored && !noOwn) {
      ownParts.add('SUBJECT_MISMATCH')
      if (!gone) all.add('SUBJECT_MISMATCH')
      else exceptions++
    }
    // with no anchoring kept, the parts that read it fail as well
    if (broken.has('anchoring') && !revoked) ownParts.add('issuer').add('holder')

    const got = await probe(s)
    const want = first(all)
    const wantOwn = first(ownParts)
    const code = (part: Part | undefined) => {
      if (part === undefined) return null
      if (part === 'anchoring' && revoked && anchored) return 'DIGEST_REVOKED'
      return CODE[part]
    }
    const seen = { n, broken: [...broken], late, got: got.failure?.code ?? null, own: got.ownFailure?.code ?? null }
    expect(seen).toEqual({ ...seen, got: code(want), own: code(wantOwn) })
    if (wantOwn === undefined) expect(got.ownNamed).toBe(true)
  }
  expect(exceptions).toBeGreaterThan(0)
})

it('ownFailure at a later time is the earliest of ownFailure and the ownEnds reached by then', async () => {
  const next = random(1414)
  const pick = <V>(list: V[]): V => list[Math.floor(next() * list.length)]
  const some = () => next() < 0.15
  const TABLE = [
    'SUBJECT_MISMATCH',
    'SIGNATURE_INVALID',
    'CREDENTIAL_EXPIRED',
    'NOT_ANCHORED',
    'DIGEST_REVOKED',
    'DIGEST_EXPIRED',
    'HOLDER_NOT_RECOGNIZED',
  ]
  const offsets = [10, 20, 30, 40]
  let reached = 0
  for (let n = 0; n < 150; n++) {
    const s = rich()
    const at = () => after(100, pick(offsets))
    if (next() < 0.5) rotateC(s, at())
    if (next() < 0.5) cr(s, 'p').validUntil = at()
    if (next() < 0.5) s.digests[s.digests.length - 1].expires = at()
    const holders = s.accreditations.filter((a) => a.role === 'HOLDER')
    if (next() < 0.7) holders[0].effectiveUntil = at()
    if (next() < 0.4) {
      const effectiveUntil = next() < 0.3 ? null : at()
      s.accreditations.push(
        mkAccreditation('21', '4', '3', 'HOLDER', { validatorAccreditationId: '10', effectiveUntil })
      )
    }
    if (some()) cr(s, 'p').proof = { ok: false, verificationMethod: null, key: null }
    else if (next() < 0.3) cr(s, 'p').proof.keys = [{ ...KEY(DID.b), expires: at() }]
    if (some()) s.digests[s.digests.length - 1].revoked = T(80)

    const before = await probe(s)
    for (const offset of [5, ...offsets, 50]) {
      const later = after(100, offset)
      const got = await probe(s, { at: later })
      const due = before.ownEnds.filter((e: any) => e.atTime <= later || sameInstant(e.atTime, later))
      const codes = [before.ownFailure?.code, ...due.map((e: any) => e.code)]
      const want = TABLE.find((c) => codes.includes(c)) ?? null
      const named =
        before.ownNamed && !due.some((e: any) => ['SUBJECT_MISMATCH', 'HOLDER_NOT_RECOGNIZED'].includes(e.code))
      const seen = { n, offset, own: got.ownFailure?.code ?? null, named: got.ownNamed }
      expect(seen).toEqual({ n, offset, own: want, named })
      reached += due.length
    }
  }
  expect(reached).toBeGreaterThan(100)
})
