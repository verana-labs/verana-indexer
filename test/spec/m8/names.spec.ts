// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// Resolved Names (spec L362-374) and the `q` normaliser (L376-381, ruling A15)
import { matchesQuery, normaliseWords, type ResolvedNames, resolvedNames, type State } from './_contract'
import { baseline, cr, DID, digestOf, mkAccreditation, mkParticipation, point, sch, svc, T, vtj } from './_world'

jest.setTimeout(60_000)

const NONE: ResolvedNames = { service_name: null, controller_name: null, controller_kind: null, trusted: null }
const namesA = (s: State) => resolvedNames(point(s), '2')
const namesB = (s: State) => resolvedNames(point(s), '3')

describe('names of an entry whose trust relies on both credentials', () => {
  it('A: Service name, Organization legalName, kind, trusted', async () => {
    expect(await namesA(baseline())).toEqual({
      service_name: 'Alpha Service',
      controller_name: 'Alpha Org Ltd',
      controller_kind: 'ORGANIZATION',
      trusted: true,
    })
  })
  it('a Persona credential gives its name and the kind PERSONA', async () => {
    const s = baseline()
    const oc = cr(s, 'oc-a')
    oc.vtjscUrl = 'https://ecs.test/vtjsc/3.json'
    oc.claims = { name: 'Pat Persona' }
    for (const a of s.anchorings) if (a.digest === oc.digests?.sha384) a.schemaId = '3'
    const n = await namesA(s)
    expect(n).toMatchObject({ controller_name: 'Pat Persona', controller_kind: 'PERSONA' })
  })
  it('VS-REQ-4: B takes service_name from its Service credential and the controller from the identity credential A presents', async () => {
    expect(await namesB(baseline())).toEqual({
      service_name: 'Beta Service',
      controller_name: 'Alpha Org Ltd',
      controller_kind: 'ORGANIZATION',
      trusted: true,
    })
  })
  it('an entry with no evaluation has an object whose four members are null', async () => {
    const s = baseline()
    s.evaluations = s.evaluations.filter((e) => e.did !== DID.a)
    expect(await namesA(s)).toEqual({ service_name: null, controller_name: null, controller_kind: null, trusted: null })
  })
  it('a DID whose trust does not rely on both credentials (identity missing, service not unique) has no names', async () => {
    const s = baseline()
    s.evaluations[1].credentials = s.evaluations[1].credentials.filter((c) => c.key !== 'oc-a')
    const n = await namesA(s)
    expect(n === null || (n.service_name === null && n.controller_name === null && n.controller_kind === null)).toBe(
      true
    )
  })
})

// breakers of one credential of A (key, schema number)
type Fix = (s: State, key: string, schema: string) => void
const PASSES_NAMES: [string, Fix][] = [
  [
    'check 6: expired',
    (s, k) => {
      cr(s, k).validUntil = T(90)
    },
  ],
  [
    'check 10: participation excluded',
    (s, _k, n) => void s.participations.push(mkParticipation('2', n, 'ISSUER', { excluded: true })),
  ],
  [
    'check 10: corporation excluded',
    (s) =>
      void (() => {
        const c = s.corporations.find((x) => x.id === '2')
        if (c?.deposit) c.deposit.excluded = true
      })(),
  ],
]
const FAILS_NAMES: [string, Fix][] = [
  [
    'check 6: a date that is not valid',
    (s, k) => {
      cr(s, k).datesValid = false
      cr(s, k).validFrom = null
    },
  ],
  [
    'check 1: subject',
    (s, k) => {
      cr(s, k).subjectId = DID.b
    },
  ],
  [
    'check 2: signature',
    (s, k) => {
      cr(s, k).proof.ok = false
    },
  ],
  [
    'check 3: record does not resolve',
    (s, _k, n) => {
      vtj(s, n).resolves = false
    },
  ],
  [
    'check 3: credential does not conform to the schema',
    (s, _k, n) => {
      sch(s, n).jsonSchema =
        '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["noSuchMember"]}'
    },
  ],
  [
    'check 4: VTJSC not the ecosystem',
    (s, _k, n) => {
      vtj(s, n).signerDid = DID.a
    },
  ],
  [
    'check 5: ecosystem not listed',
    (s) => {
      s.ecsWhitelist = []
    },
  ],
  [
    'check 7: not anchored',
    (s, k) => {
      s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, k).digests?.sha384)
    },
  ],
  [
    'check 8: issuer not authorized',
    (s, _k, n) => {
      sch(s, n).issuerOnboardingMode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    },
  ],
  [
    'check 9: holder',
    (s, _k, n) => {
      sch(s, n).holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    },
  ],
  [
    'ANCHORING_UNKNOWN',
    (s, k) => {
      s.historyComplete = false
      s.anchorings = s.anchorings.filter((a) => a.digest !== cr(s, k).digests?.sha384)
    },
  ],
]
const CREDS: [string, string][] = [
  ['sc-a', '1'],
  ['oc-a', '2'],
]

describe('the names rule: checks 1-5 and 7-9 each decide, 6 (other than CREDENTIAL_DATE_INVALID), 10 and 11 do not', () => {
  it.each(
    CREDS.flatMap(([k, n]) => PASSES_NAMES.map(([name, fix]) => [k, name, n, fix] as const))
  )('%s, %s: names kept with trusted false', async (k, _name, n, fix) => {
    const s = baseline()
    fix(s, k, n)
    const names = await namesA(s)
    expect(names).toMatchObject({
      service_name: 'Alpha Service',
      controller_name: 'Alpha Org Ltd',
      controller_kind: 'ORGANIZATION',
      trusted: false,
    })
  })

  it.each(
    CREDS.flatMap(([k, n]) => FAILS_NAMES.map(([name, fix]) => [k, name, n, fix] as const))
  )('%s, %s: all three names null', async (k, _name, n, fix) => {
    const s = baseline()
    fix(s, k, n)
    const names = await namesA(s)
    expect(
      names === null ||
        (names.service_name === null && names.controller_name === null && names.controller_kind === null)
    ).toBe(true)
  })

  it('DIGEST_EXPIRED passes check 7: names kept', async () => {
    const s = baseline()
    Object.assign(digestOf(s, 'sc-a'), { deleted: true, deletedHeight: 90, endReason: 'EXPIRED' })
    expect(await namesA(s)).toMatchObject({
      service_name: 'Alpha Service',
      controller_name: 'Alpha Org Ltd',
      trusted: false,
    })
  })

  it('DIGEST_REVOKED fails check 7: names null', async () => {
    const s = baseline()
    digestOf(s, 'sc-a').revoked = T(70)
    expect(await namesA(s)).toMatchObject(NONE)
  })

  it('check 11: an issuer that does not resolve as a VS leaves the names in place, trusted false', async () => {
    const t = baseline()
    cr(t, 'sc-a').proof.ok = false
    expect(await namesB(t)).toEqual({
      service_name: 'Beta Service',
      controller_name: 'Alpha Org Ltd',
      controller_kind: 'ORGANIZATION',
      trusted: false,
    })
  })
})

describe('each check is tested whatever check fails first (hidden second failures)', () => {
  const FIRST: [string, Fix][] = [
    ...PASSES_NAMES,
    [
      'DIGEST_EXPIRED',
      (s, k) => void Object.assign(digestOf(s, k), { deleted: true, deletedHeight: 90, endReason: 'EXPIRED' }),
    ],
  ]
  const HIDDEN = FAILS_NAMES.filter(([n]) => /check (1|2|3|4|5|7|8|9)\b/.test(n))
  const cases = FIRST.flatMap(([f, fixF]) => HIDDEN.map(([h, fixH]) => [f, h, fixF, fixH] as const))
  it.each(cases)('%s together with %s: names null', async (_f, _h, fixF, fixH) => {
    const s = baseline()
    // the Organization credential carries the pair (schema 2); DIGEST_EXPIRED needs a revocable row so it uses the Service credential
    const useService = _f === 'DIGEST_EXPIRED'
    const key = useService ? 'sc-a' : 'oc-a'
    const schema = useService ? '1' : '2'
    fixF(s, key, schema)
    fixH(s, key, schema)
    const names = await namesA(s)
    expect(
      names === null ||
        (names.service_name === null && names.controller_name === null && names.controller_kind === null)
    ).toBe(true)
  })

  it('a check that lacks the input of a failed earlier check fails: check 9 needs the kept anchoring', async () => {
    const s = baseline()
    sch(s, '2').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    cr(s, 'oc-a').validUntil = T(90)
    expect(await namesA(s)).toMatchObject(NONE)
  })

  it('with a HOLDER entry in place the same expired credential keeps the names (check 9 passes)', async () => {
    const s = baseline()
    sch(s, '2').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    s.accreditations.push(
      mkAccreditation('10', '2', '2', 'ISSUER'),
      mkAccreditation('20', '2', '2', 'HOLDER', { validatorAccreditationId: '10', effectiveFrom: T(40) })
    )
    const a = s.anchorings.find((x) => x.digest === cr(s, 'oc-a').digests?.sha384)
    if (a) Object.assign(a, { issuerAccreditationId: '10', issuerVsId: null })
    cr(s, 'oc-a').validUntil = T(90)
    expect(await namesA(s)).toMatchObject({ controller_name: 'Alpha Org Ltd', trusted: false })
  })
})

describe('time changes the names only through TR-10 windows', () => {
  const rotatedB = (until: string): State => {
    const s = baseline()
    svc(s, '3').vids = [
      { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: until },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const copy = structuredClone(s.evaluations.find((e) => e.did === DID.b))
    if (!copy) throw new Error('no evaluation')
    copy.did = 'did:web:b2.test'
    copy.keys = ['did:web:b2.test#k1']
    s.evaluations.push(copy)
    return s
  }
  it('the window of the former subject open: names present', async () => {
    expect(await namesB(rotatedB(T(200)))).toMatchObject({ service_name: 'Beta Service', trusted: true })
  })
  it('the window closed: check 1 fails, names null', async () => {
    expect(await namesB(rotatedB(T(90)))).toMatchObject(NONE)
  })
})

describe('Resolved Names of a corporation or accreditation entry use the entry identifier', () => {
  it('a FORMER identifier of an entry is not the identifier that trust_data evaluates: the names are those of the current identifier', async () => {
    const s = baseline()
    svc(s, '3').vids = [
      { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const copy = structuredClone(s.evaluations.find((e) => e.did === DID.b))
    if (!copy) throw new Error('no evaluation')
    copy.did = 'did:web:b2.test'
    s.evaluations.push(copy)
    expect(await namesB(s)).toMatchObject({ service_name: 'Beta Service' })
  })
})

describe('the q normaliser (A15)', () => {
  it.each([
    ['Café  Münster', ['cafe', 'munster']],
    ['Straße', ['strasse']],
    ['ﬁnance', ['finance']],
    ['Ⅳ', ['iv']],
    ['ACME-Corp_2024!', ['acme', 'corp', '2024']],
    ['İstanbul', ['istanbul']],
    ['ſoft', ['soft']],
    ['', []],
    ['  ', []],
  ])('words of %j', async (input, words) => {
    expect(await normaliseWords(input)).toEqual(words)
  })

  it('final sigma folds to sigma', async () => {
    expect(await normaliseWords('ΟΔΟΣ')).toEqual(await normaliseWords('οδος'))
  })

  it('the same function applies to names and to q: accents and case do not matter', async () => {
    expect(await normaliseWords('ÀLPHA Ünit')).toEqual(await normaliseWords('alpha unit'))
  })
})

describe('matching a q against names and the vid (R-NM3)', () => {
  const names = { service: 'Alpha Service', controller: 'Alpha Org Ltd' }
  const vid = 'did:web:a.test'
  it.each([
    ['alp', true],
    ['alp ltd', true],
    ['serv org', true],
    ['ALPHA', true],
    ['àlpha', true],
    ['lph', false],
    ['alpha beta', false],
    ['org ltd service', true],
    ['alp ltdx', false],
  ])('q %j on the names -> %s', async (q, expected) => {
    expect(await matchesQuery(q, names, 'did:web:other.test')).toBe(expected)
  })

  it('a substring of the vid as given matches, case-sensitive', async () => {
    expect(await matchesQuery('a.test', { service: null, controller: null }, vid)).toBe(true)
    expect(await matchesQuery('web:a.', { service: null, controller: null }, vid)).toBe(true)
    expect(await matchesQuery('A.TEST', { service: null, controller: null }, vid)).toBe(false)
  })

  it('null names match only the vid branch', async () => {
    expect(await matchesQuery('alpha', { service: null, controller: null }, vid)).toBe(false)
  })

  it('every word must be a prefix of some word; a prefix of one word never matches a later word of q twice', async () => {
    expect(await matchesQuery('alpha alpha', names, 'x:y')).toBe(true)
  })
})
