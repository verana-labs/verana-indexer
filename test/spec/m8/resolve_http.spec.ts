// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-QRY-1 Resolve over HTTP: request schema, sections, errors, past blocks (spec L5980-6450)
import type { Api } from '../m1b/_harness'
import { type State, startWorldApi } from './_contract'
import { conforms } from './_expect'
import { AT, at, expectProblem, get, post, postRaw, RESOLVE } from './_http'
import {
  baseline,
  bech32Address,
  DID,
  ev,
  HEAD,
  mkAccreditation,
  mkParticipation,
  modelDigest,
  resultOf,
  sameInstant,
  snapshot,
  svc,
  T,
  timeline,
} from './_world'

jest.setTimeout(120_000)

function rich(): State {
  const s = baseline()
  s.accreditations.push(
    mkAccreditation('10', '2', '4', 'ISSUER'),
    mkAccreditation('11', '2', '4', 'VERIFIER', {
      accreditationState: 'EXPIRED',
      recognized: false,
      effectiveUntil: T(60),
    }),
    mkAccreditation('12', '2', '3', 'ISSUER', {
      accreditationState: 'REVOKED',
      recognized: false,
      deleted: true,
      endReason: 'REVOKED',
    })
  )
  s.participations.push(
    mkParticipation('2', '4', 'VERIFIER'),
    mkParticipation('2', '1', 'ISSUER'),
    mkParticipation('2', '4', 'ISSUER', { slashCount: 1, unrepaidSlash: '0.500000000000000000' })
  )
  svc(s, '2').issued = 7
  svc(s, '2').verified = 3
  const corp = s.corporations.find((c) => c.id === '2')
  if (corp)
    corp.governanceFramework = {
      version: 1,
      activeSince: T(8),
      documents: [{ language: 'en', url: 'https://gf.test/doc.pdf', digestSri: 'sha384-doc' }],
    }
  s.ecosystems[0].governanceFramework = {
    version: 1,
    activeSince: T(5),
    documents: [{ language: 'en', url: 'https://eco.test/gf.pdf', digestSri: 'sha384-eco' }],
  }
  s.schemas[3].archived = true
  ev(s, DID.a).services = [{ id: `${DID.a}#chat`, type: 'DIDCommMessaging', serviceEndpoint: 'https://a.test/didcomm' }]
  return s
}

function early(): State {
  const s = baseline()
  ev(s, DID.a).credentials = []
  ev(s, DID.a).presentations = []
  return s
}

let api: Api
let windows: Api
const rotatedUntil = (h: number): State => {
  const s = baseline()
  svc(s, '3').vids = [
    { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(h) },
    { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
  ]
  const copy = structuredClone(ev(s, DID.b))
  copy.did = 'did:web:b2.test'
  s.evaluations.push(copy)
  return s
}

const X = 'did:web:x.test'
const Y = 'did:web:y.test'
// X and Y were held by entry 2 (replaced at 70, window to T(95)) and by entry 3 (replaced at 80, no window); entry 4
// takes X at 90. Entry 2 also publishes a Linked VP that was never fetched, and one fetched at block 30
function holders(): State {
  const s = baseline()
  const row = (vid: string, from: number, to: number | null, until: string | null) => ({
    vid,
    acquiredHeight: from,
    replacedHeight: to,
    transitionUntil: until,
  })
  svc(s, '2').vids = [row(X, 10, 70, T(95)), row(Y, 10, 70, T(95)), row(DID.a, 70, null, null)]
  svc(s, '3').vids = [row(X, 50, 80, null), row(Y, 50, 80, null), row(DID.b, 80, null, null)]
  svc(s, '4').vids = [row(DID.c, 10, 90, T(120)), row(X, 90, null, null)]
  const a = ev(s, DID.a)
  a.presentations.push({
    serviceId: `${DID.a}#vpr-schemas-9-vtc-vp`,
    endpoint: 'https://a.test/vp/9.json',
    fetched: false,
    signatureValid: null,
    error: 'UNREACHABLE',
    credentialKeys: [],
  })
  a.presentations[0].fetchedAtBlock = 30
  return s
}

let holding: Api

beforeAll(async () => {
  api = await startWorldApi(timeline([snapshot(60, early()), snapshot(HEAD, rich())], { head: HEAD }), 'resolve')
  windows = await startWorldApi(timeline([snapshot(60, rotatedUntil(95))], { head: HEAD }), 'resolve_windows')
  holding = await startWorldApi(timeline([snapshot(60, holders())], { head: HEAD }), 'resolve_holders')
})
afterAll(async () => {
  await api?.close()
  await windows?.close()
  await holding?.close()
})

const resolve = (body: unknown, headers: Record<string, string> = {}) => post(api, RESOLVE, body, headers)

describe('default response', () => {
  it('is 200 JSON conforming to the response schema, with exactly the default members', async () => {
    const res = await resolve({ did: DID.a })
    expect(res.status).toBe(200)
    expect(res.headers.get('content-type') ?? '').toMatch(/^application\/json/)
    conforms('response', undefined, res.json)
    expect(Object.keys(res.json).sort()).toEqual([
      'corporationId',
      'credentials',
      'did',
      'evaluatedAtBlock',
      'evaluatedAtTime',
      'expiresAtTime',
      'failure',
      'trusted',
      'vsId',
    ])
    expect(res.json).toMatchObject({
      did: DID.a,
      vsId: '2',
      corporationId: '2',
      trusted: true,
      evaluatedAtBlock: String(HEAD),
    })
  })

  it('has no block_height member', async () => {
    expect((await resolve({ did: DID.a })).json.block_height).toBeUndefined()
  })

  it('compares did as an exact string', async () => {
    expect((await resolve({ did: 'DID:WEB:A.TEST' })).status).toBe(404)
  })

  it('is idempotent and fetches nothing: two calls give the same body', async () => {
    const a = await resolve({ did: DID.b, evidence: true })
    const b = await resolve({ did: DID.b, evidence: true })
    expect(b.json).toEqual(a.json)
  })

  it('credentialClaims adds claims to each result; without it there are none', async () => {
    const without = await resolve({ did: DID.a })
    expect(without.json.credentials.every((c: any) => c.claims === undefined)).toBe(true)
    const withC = await resolve({ did: DID.a, credentialClaims: true })
    expect(resultOf(withC.json, 'sc-a').claims).toEqual({ name: 'Alpha Service' })
  })
})

describe('request validation (400)', () => {
  it.each([
    ['not JSON', 'nope'],
    ['an array', '[]'],
    ['missing did', '{}'],
    ['a did without a scheme', JSON.stringify({ did: 'abc' })],
    ['a did over 512 characters', JSON.stringify({ did: `did:web:${'a'.repeat(510)}` })],
    ['an unknown member', JSON.stringify({ did: DID.a, blockHeight: 5 })],
    ['a non-numeric vsId', JSON.stringify({ did: DID.a, vsId: 'x' })],
    ['evidence not a boolean', JSON.stringify({ did: DID.a, evidence: 'yes' })],
    ['issuerAuthorizations true', JSON.stringify({ did: DID.a, issuerAuthorizations: true })],
    ['issuerAuthorizations with no schemaIds', JSON.stringify({ did: DID.a, issuerAuthorizations: { schemaIds: [] } })],
    [
      'issuerAuthorizations with 101 schemaIds',
      JSON.stringify({
        did: DID.a,
        issuerAuthorizations: { schemaIds: Array.from({ length: 101 }, (_, i) => String(i + 1)) },
      }),
    ],
    [
      'issuerAuthorizations with a repeated id',
      JSON.stringify({ did: DID.a, issuerAuthorizations: { schemaIds: ['1', '1'] } }),
    ],
    ['an unknown accreditation state', JSON.stringify({ did: DID.a, accreditations: { states: ['NOPE'] } })],
    ['a repeated accreditation role', JSON.stringify({ did: DID.a, accreditations: { roles: ['ISSUER', 'ISSUER'] } })],
    ['an unknown option of corporation', JSON.stringify({ did: DID.a, corporation: { other: true } })],
    ['an unknown option of ecosystems', JSON.stringify({ did: DID.a, ecosystems: { other: true } })],
  ])('%s', async (_n, text) => {
    expectProblem(await postRaw(api, RESOLVE, text), 400)
  })

  it('vsId naming an entry the DID does not match at T', async () => {
    expectProblem(await resolve({ did: DID.a, vsId: '3' }), 400)
  })

  it('vsId naming the entry it matches is accepted', async () => {
    expect((await resolve({ did: DID.a, vsId: '2' })).status).toBe(200)
  })

  it('issuerAuthorizations false is accepted and adds nothing', async () => {
    const res = await resolve({ did: DID.a, issuerAuthorizations: false })
    expect(res.status).toBe(200)
    expect(res.json.issuerAuthorizations).toBeUndefined()
  })

  it('GET is not allowed on Resolve', async () => {
    expect((await get(api, RESOLVE)).status).toBe(405)
  })
})

describe('404 and At-Block-Height', () => {
  it('404 for a DID that no entry ever held', async () => {
    expectProblem(await resolve({ did: 'did:web:nobody.test' }), 404)
  })

  it('404 at a block before the first vid_history row of the DID', async () => {
    expectProblem(await resolve({ did: DID.a }, at(5)), 404)
  })

  it.each(['abc', '0', '-1', '1.5', String(HEAD + 1)])('At-Block-Height %s: 400', async (h) => {
    expectProblem(await resolve({ did: DID.a }, at(h)), 400)
  })

  it('the answer is the state at that block: evaluatedAtBlock and evaluatedAtTime follow it', async () => {
    const res = await resolve({ did: DID.a }, at(60))
    expect(res.status).toBe(200)
    expect(res.json).toMatchObject({
      evaluatedAtBlock: '60',
      trusted: false,
      failure: { code: 'SERVICE_CREDENTIAL_MISSING' },
    })
    expect(sameInstant(res.json.evaluatedAtTime, T(60))).toBe(true)
    const head = await resolve({ did: DID.a }, at(HEAD))
    expect(head.json).toMatchObject({ evaluatedAtBlock: String(HEAD), trusted: true })
  })

  it('a block between two snapshots uses the earlier state with its own time', async () => {
    const res = await resolve({ did: DID.a }, at(80))
    expect(res.json).toMatchObject({ evaluatedAtBlock: '80', trusted: false })
    expect(sameInstant(res.json.evaluatedAtTime, T(80))).toBe(true)
  })

  it('time passing alone changes the answer of a window: FORMER while open, null once T passes transition_until', async () => {
    const open = await post(windows, RESOLVE, { did: DID.b }, at(90))
    expect(open.json).toMatchObject({ vsId: '3', match: 'FORMER' })
    expect(sameInstant(open.json.transitionUntil, T(95))).toBe(true)
    const closed = await post(windows, RESOLVE, { did: DID.b }, at(100))
    expect(closed.json).toMatchObject({ vsId: '3', match: null })
    expect(closed.json.transitionUntil).toBeUndefined()
  })

  it('a vsId names the last holder of a DID that matches no entry: 200 with match null; any other vsId is 400', async () => {
    const last = await post(windows, RESOLVE, { did: DID.b, vsId: '3' }, at(100))
    expect(last.status).toBe(200)
    expect(last.json).toMatchObject({ did: DID.b, vsId: '3', match: null })
    expectProblem(await post(windows, RESOLVE, { did: DID.b, vsId: '2' }, at(100)), 400)
    const open = await post(windows, RESOLVE, { did: DID.b, vsId: '3' }, at(90))
    expect(open.json).toMatchObject({ vsId: '3', match: 'FORMER' })
  })
})

describe('evidence', () => {
  it('adds the DID evidence and the evidence of each credential', async () => {
    const res = await resolve({ did: DID.a, evidence: true })
    conforms('response', undefined, res.json)
    expect(res.json.evidence).toMatchObject({
      didDocumentFetchedAtBlock: '20',
      didDocumentError: null,
      ecsWhitelist: ['1'],
    })
    expect(res.json.evidence.identifiers).toHaveLength(1)
    expect(res.json.evidence.identifiers[0]).toMatchObject({
      vid: DID.a,
      vsId: '2',
      corporationId: '2',
      currentVid: DID.a,
      match: 'CURRENT',
      acquiredHeight: '10',
      replacedAt: null,
      replacedHeight: null,
      transitionUntil: null,
    })
    const sc = resultOf(res.json, 'sc-a').evidence
    expect(sc).toMatchObject({
      format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
      credentialAnchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      exclusions: [],
      issuerCorporationId: '2',
    })
    expect(sc.digestEntry).toMatchObject({ id: '1', deleted: false })
    expect(sc.subject).toMatchObject({ did: DID.a, vsId: '2', match: 'CURRENT' })
  })

  it('evidence.verificationMethods lists the assertionMethod methods with id, digestSri and dates (L6210)', async () => {
    const res = await resolve({ did: DID.a, evidence: true })
    expect(res.json.evidence.verificationMethods).toEqual([
      { id: `${DID.a}#k1`, digestSri: modelDigest(`${DID.a}#k1`), expires: null, revoked: null },
    ])
  })

  it('evidence.vtjscs of an Ecosystem DID holds the records of its schemas, archived included, by url (L6211)', async () => {
    const res = await resolve({ did: DID.ecs, evidence: true })
    conforms('response', undefined, res.json)
    expect(res.json.evidence.vtjscs).toEqual(
      ['1', '2', '3', '4'].map((id) => ({
        url: `https://ecs.test/vtjsc/${id}.json`,
        schemaId: id,
        digestSriMatches: true,
        issuer: DID.ecs,
        proofFailure: null,
        verificationMethods: [
          { id: `${DID.ecs}#k1`, digestSri: modelDigest(`${DID.ecs}#k1`), expires: null, revoked: null },
        ],
        error: null,
      }))
    )
    expect((await resolve({ did: DID.a, evidence: true })).json.evidence.vtjscs).toEqual([])
  })

  it('without it there is no evidence anywhere', async () => {
    const res = await resolve({ did: DID.a })
    expect(res.json.evidence).toBeUndefined()
    expect(res.json.credentials.every((c: any) => c.evidence === undefined)).toBe(true)
  })

  it('evidence.ecsWhitelist reports the version in force at the block asked', async () => {
    const res = await resolve({ did: DID.a, evidence: true }, at(60))
    expect(res.json.evidence.ecsWhitelist).toEqual(['1'])
  })
})

describe('optional sections', () => {
  it('corporation: the owner, trust deposit, optional governance framework', async () => {
    const plain = await resolve({ did: DID.a, corporation: true })
    expect(plain.json.corporation).toMatchObject({
      id: '2',
      vsId: '2',
      vid: DID.a,
      policyAddress: bech32Address('verana', 102),
      acceptedNgfVersion: 1,
    })
    expect(plain.json.corporation.trustDeposit).toMatchObject({ corporationId: '2', excluded: false, barred: false })
    expect(plain.json.corporation.governanceFramework).toBeUndefined()
    const gf = await resolve({ did: DID.a, corporation: { governanceFramework: true } })
    expect(gf.json.corporation.governanceFramework).toMatchObject({
      version: 1,
      documents: [{ language: 'en', url: 'https://gf.test/doc.pdf', digestSri: 'sha384-doc' }],
    })
    expect((await resolve({ did: DID.a, corporation: false })).json.corporation).toBeUndefined()
  })

  it('accreditations: ACTIVE by default; deleted entries only when a deleted state is listed', async () => {
    const def = await resolve({ did: DID.a, accreditations: true })
    expect(def.json.accreditations.map((a: any) => a.id)).toEqual(['10'])
    const exp = await resolve({ did: DID.a, accreditations: { states: ['EXPIRED'] } })
    expect(exp.json.accreditations.map((a: any) => a.id)).toEqual(['11'])
    const del = await resolve({ did: DID.a, accreditations: { states: ['ACTIVE', 'REVOKED'] } })
    expect(del.json.accreditations.map((a: any) => a.id).sort()).toEqual(['10', '12'])
    expect(del.json.accreditations.find((a: any) => a.id === '12')).toMatchObject({
      deleted: true,
      endReason: 'REVOKED',
      accreditationState: 'REVOKED',
    })
  })

  it('accreditations: roles and schemaIds narrow the entries', async () => {
    const r = await resolve({
      did: DID.a,
      accreditations: { states: ['ACTIVE', 'EXPIRED', 'REVOKED'], roles: ['VERIFIER'] },
    })
    expect(r.json.accreditations.map((a: any) => a.id)).toEqual(['11'])
    const q = await resolve({
      did: DID.a,
      accreditations: { states: ['ACTIVE', 'EXPIRED', 'REVOKED'], schemaIds: ['3'] },
    })
    expect(q.json.accreditations.map((a: any) => a.id)).toEqual(['12'])
  })

  it('accreditations: statistics adds issued and verified to each item', async () => {
    const r = await resolve({ did: DID.a, accreditations: true, statistics: true })
    expect(r.json.accreditations[0]).toMatchObject({ issued: expect.any(Number), verified: expect.any(Number) })
    expect((await resolve({ did: DID.a, accreditations: true })).json.accreditations[0].issued).toBeUndefined()
  })

  it('issuerAuthorizations: one item per requested schema', async () => {
    const r = await resolve({ did: DID.a, issuerAuthorizations: { schemaIds: ['4', '2'] } })
    expect(r.json.issuerAuthorizations.map((x: any) => x.schemaId).sort()).toEqual(['2', '4'])
    expect(r.json.issuerAuthorizations[0]).toMatchObject({ authorized: true, failure: null })
  })

  it('ecosystems: those whose vs_id the DID matches; archived schemas only on request', async () => {
    const r = await resolve({ did: DID.ecs, ecosystems: true })
    expect(r.json.ecosystems).toHaveLength(1)
    expect(r.json.ecosystems[0]).toMatchObject({
      id: '1',
      vsId: '1',
      corporationId: '1',
      match: 'CURRENT',
      transitionUntil: null,
      archived: false,
      activeVersion: 1,
    })
    expect(r.json.ecosystems[0].credentialSchemas).toBeUndefined()
    const s = await resolve({ did: DID.ecs, ecosystems: { credentialSchemas: true } })
    expect(s.json.ecosystems[0].credentialSchemas.map((x: any) => x.id)).toEqual(['1', '2', '3'])
    const a = await resolve({ did: DID.ecs, ecosystems: { credentialSchemas: { includeArchived: true } } })
    expect(a.json.ecosystems[0].credentialSchemas.map((x: any) => x.id)).toEqual(['1', '2', '3', '4'])
    const g = await resolve({ did: DID.ecs, ecosystems: { governanceFramework: true } })
    expect(g.json.ecosystems[0].governanceFramework).toMatchObject({ version: 1 })
    expect((await resolve({ did: DID.a, ecosystems: true })).json.ecosystems).toEqual([])
  })

  it('presentations: one entry per Linked VP of the DID; services: the other service entries verbatim', async () => {
    const r = await resolve({ did: DID.a, presentations: true, services: true })
    conforms('response', undefined, r.json)
    expect(r.json.presentations).toHaveLength(2)
    expect(r.json.presentations[0]).toMatchObject({
      presentedBy: DID.a,
      fetched: true,
      signatureValid: true,
      error: null,
    })
    expect(r.json.services).toEqual([
      { id: `${DID.a}#chat`, type: 'DIDCommMessaging', serviceEndpoint: 'https://a.test/didcomm' },
    ])
  })

  it('statistics: service counters and one item per live participation ordered by schema then role', async () => {
    const r = await resolve({ did: DID.a, statistics: true })
    expect(r.json.statistics.service).toEqual({ issued: 7, verified: 3 })
    expect(r.json.statistics.participations.map((p: any) => [p.schemaId, p.role])).toEqual([
      ['1', 'ISSUER'],
      ['4', 'ISSUER'],
      ['4', 'VERIFIER'],
    ])
    expect(r.json.statistics.participations[1]).toMatchObject({ slashCount: 1, barred: true, excluded: false })
  })

  it('statistics are returned for a FORMER match too', async () => {
    const r = await post(windows, RESOLVE, { did: DID.b, statistics: true }, at(90))
    expect(r.json.statistics).toBeDefined()
  })

  it('every section can be combined and the whole body conforms', async () => {
    const r = await resolve({
      did: DID.a,
      evidence: true,
      credentialClaims: true,
      corporation: { governanceFramework: true },
      accreditations: { states: ['ACTIVE', 'EXPIRED', 'REVOKED'] },
      issuerAuthorizations: { schemaIds: ['4'] },
      ecosystems: true,
      presentations: true,
      services: true,
      statistics: true,
    })
    expect(r.status).toBe(200)
    conforms('response', undefined, r.json)
  })
})

describe('the header is not part of the body', () => {
  it('the block is selected by At-Block-Height only', async () => {
    const r = await resolve({ did: DID.a }, { [AT]: '60' })
    expect(r.json.evaluatedAtBlock).toBe('60')
  })
})

// L5790, L6035, L6053, L6132: Resolve evaluates the request's vsId when that entry holds or held the DID, else the
// CURRENT match, else the earliest FORMER match, else the last entry that held it
describe('the entry Resolve evaluates (IDX-VT-EVAL-2)', () => {
  const at100 = at(100)
  const resolveAt = (body: unknown, h: number) => post(holding, RESOLVE, body, at(h))

  it('the last entry that held the DID is the one whose window ended last, a row closed with no window included', async () => {
    // entry 2: window to T(95); entry 3: replaced at 80 with no window, but replaced later in event order
    const r = await post(holding, RESOLVE, { did: Y }, at100)
    expect(r.json).toMatchObject({ did: Y, vsId: '2', corporationId: '2', match: null })
  })

  it('a vsId that held the DID and no longer matches it is 200 with match null, though the DID matches another entry', async () => {
    const r = await post(holding, RESOLVE, { did: X, vsId: '2', evidence: true }, at100)
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ did: X, vsId: '2', corporationId: '2', match: null })
    expect(r.json.evidence.identifiers.map((m: any) => [m.vsId, m.match])).toEqual([['4', 'CURRENT']])
  })

  it('a row closed with no window holds the DID as well: 200 with match null', async () => {
    const r = await post(holding, RESOLVE, { did: X, vsId: '3' }, at100)
    expect(r.status).toBe(200)
    expect(r.json).toMatchObject({ vsId: '3', match: null })
  })

  it('the default is the CURRENT match, which wins over the entries that held the DID', async () => {
    const r = await post(holding, RESOLVE, { did: X }, at100)
    expect(r.json).toMatchObject({ vsId: '4' })
    expect(r.json.match).toBeUndefined()
  })

  it('else the earliest FORMER match: only a row with a window is FORMER', async () => {
    const r = await resolveAt({ did: X }, 85)
    expect(r.json).toMatchObject({ vsId: '2', match: 'FORMER' })
    expect(sameInstant(r.json.transitionUntil, T(95))).toBe(true)
  })

  it('a vsId that holds the DID as FORMER, and one that held it with no window and is none now', async () => {
    const former = await resolveAt({ did: X, vsId: '2' }, 85)
    expect(former.json).toMatchObject({ vsId: '2', match: 'FORMER' })
    const gone = await resolveAt({ did: X, vsId: '3' }, 85)
    expect(gone.json).toMatchObject({ vsId: '3', match: null })
  })

  it('400 only when no row of the DID and that entry was opened at or before the block', async () => {
    expectProblem(await post(holding, RESOLVE, { did: X, vsId: '1' }, at100), 400)
    expectProblem(await resolveAt({ did: X, vsId: '4' }, 85), 400)
    expectProblem(await resolveAt({ did: X, vsId: '3' }, 40), 400)
    expect((await resolveAt({ did: X, vsId: '4' }, 90)).status).toBe(200)
  })
})

// L6116: `fetchedAtBlock` and `fetchedAtTime` of a presentation: the block of the fetch in force and its time, null
// when `fetched` is false
describe('presentations: the fetch in force (L6116)', () => {
  it('carry the block and its time, and null when nothing was fetched', async () => {
    const r = await post(holding, RESOLVE, { did: DID.a, presentations: true }, at(HEAD))
    conforms('response', undefined, r.json)
    const by = (n: string) => r.json.presentations.find((p: any) => p.serviceId.includes(`-${n}-vtc-vp`))
    expect(by('1')).toMatchObject({ fetched: true, fetchedAtBlock: '30' })
    expect(sameInstant(by('1').fetchedAtTime, T(30))).toBe(true)
    expect(by('2')).toMatchObject({ fetched: true, fetchedAtBlock: '20' })
    expect(sameInstant(by('2').fetchedAtTime, T(20))).toBe(true)
    expect(by('9')).toMatchObject({ fetched: false, fetchedAtBlock: null, fetchedAtTime: null })
  })
})
