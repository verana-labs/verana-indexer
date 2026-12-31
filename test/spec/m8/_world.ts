// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// Synthetic chain states for the resolver tests. `baseline()` is a world in which every DID is trusted; the tests
// change one thing at a time and say what the spec derives. Times are derived from heights by the clock.

import { createHash } from 'node:crypto'
import { sriOracle } from '../../helper/resolver/signer'
import type {
  AccreditationRole,
  AccreditationSpec,
  AnchoringSpec,
  Clock,
  CredentialSpec,
  DigestSpec,
  EvalPoint,
  EvaluationSpec,
  Iso,
  ParticipationSpec,
  ProofSpec,
  SchemaSpec,
  ServiceSpec,
  Snapshot,
  State,
  Timeline,
  VidRowSpec,
  VtjscRecordSpec,
} from './_contract'

export const VPR = 'vna-test-1'
export const CLOCK: Clock = { start: '2026-03-01T00:00:00Z', stepMs: 6000 }
export const HEAD = 100
export const DIGEST_EXPIRES = '2026-03-07T22:40:00Z'

export const DID = {
  ecs: 'did:web:ecs.test',
  a: 'did:web:a.test',
  b: 'did:web:b.test',
  c: 'did:web:c.test',
}

const pad = (n: number, w = 2): string => String(n).padStart(w, '0')

// ns since the epoch of an RFC 3339 instant with up to 9 fractional digits
export function instantNs(iso: string): bigint {
  const m = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?Z$/.exec(iso)
  if (!m) throw new Error(`not an RFC 3339 UTC instant: ${iso}`)
  const ms = BigInt(Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]))
  return ms * 1_000_000n + BigInt((m[7] ?? '').padEnd(9, '0') || '0')
}

export function isoOfNs(ns: bigint): Iso {
  const sec = ns / 1_000_000_000n
  const frac = ns % 1_000_000_000n
  const d = new Date(Number(sec) * 1000)
  const base = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}T${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}`
  return frac === 0n ? `${base}Z` : `${base}.${String(frac).padStart(9, '0')}Z`
}

export const sameInstant = (a: string | null | undefined, b: string | null | undefined): boolean =>
  a != null && b != null && instantNs(a) === instantNs(b)

export function timeAt(clock: Clock, height: number): Iso {
  const o = clock.overrides?.[height]
  if (o) return o
  return isoOfNs(instantNs(clock.start) + BigInt(height) * BigInt(clock.stepMs) * 1_000_000n)
}

export const T = (h: number): Iso => timeAt(CLOCK, h)
// An instant `seconds` after the time of height h
export const after = (h: number, seconds: number): Iso => isoOfNs(instantNs(T(h)) + BigInt(seconds) * 1_000_000_000n)

// A verification method of the model: `key` names it (its id) and stands for its key; the digest is the one the
// indexer computes of the object the model publishes
export const modelMethod = (key: string): Record<string, unknown> => ({
  id: key,
  type: 'Multikey',
  controller: key.split('#')[0],
  publicKeyMultibase: key,
})
export const modelDigest = (key: string): string => sriOracle(modelMethod(key))

const hex = (n: number): string => n.toString(16).toUpperCase().padStart(64, '0')

const proof = (did: string, ok: boolean | null = true): ProofSpec => ({
  ok,
  verificationMethod: ok === null ? null : `${did}#k1`,
  key: ok === null ? null : `${did}#k1`,
})

export interface CredOpts {
  key: string
  issuer: string
  subject: string | null
  schema: string
  claims?: Record<string, unknown>
  validFrom?: Iso | null
  validUntil?: Iso | null
}

export function mkCred(o: CredOpts): CredentialSpec {
  return {
    key: o.key,
    id: `https://creds.test/${o.key}.json`,
    container: 'W3C_VTC',
    issuerDid: o.issuer,
    subjectId: o.subject,
    vtjscUrl: `https://ecs.test/vtjsc/${o.schema}.json`,
    validFrom: o.validFrom ?? null,
    validUntil: o.validUntil ?? null,
    claims: o.claims ?? {},
    digests: { sha384: `sha384:${o.key}`, sha512: `sha512:${o.key}` },
    proof: proof(o.issuer),
  }
}

const vid = (v: string, h = 10): VidRowSpec => ({
  vid: v,
  acquiredHeight: h,
  replacedHeight: null,
  transitionUntil: null,
})

// The schema text a world without one holds: it accepts any object
export const ANY_OBJECT_SCHEMA = '{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}'

export const schemaTextOf = (s: SchemaSpec): string => s.jsonSchema ?? ANY_OBJECT_SCHEMA

// The identity the evaluator holds of a credential: a digest of what it carries, so that a changed credential has another
export const identityOf = (c: CredentialSpec): string =>
  createHash('sha256')
    .update(JSON.stringify([c.key, documentOf(c)]))
    .digest('hex')

// The credential as carried, when the world gives none
export function documentOf(c: CredentialSpec): Record<string, unknown> | null {
  if (c.container !== 'W3C_VTC') return null
  if (c.document !== undefined) return c.document
  return {
    '@context': ['https://www.w3.org/ns/credentials/v2'],
    type: ['VerifiableCredential', 'VerifiableTrustCredential'],
    id: c.id,
    issuer: c.issuerDid,
    ...(c.validFrom ? { validFrom: c.validFrom } : {}),
    ...(c.validUntil ? { validUntil: c.validUntil } : {}),
    credentialSchema: c.vtjscUrl ? { id: c.vtjscUrl, type: 'JsonSchemaCredential' } : undefined,
    credentialSubject: { ...(c.subjectId === null ? {} : { id: c.subjectId }), ...c.claims },
  }
}

export function mkService(id: string, corporationId: string, did: string): ServiceSpec {
  return {
    id,
    corporationId,
    vids: [vid(did)],
    vsAccount: null,
    msgTypes: [],
    period: null,
    spendLimit: [],
    feeSpendLimit: [],
    issued: 0,
    verified: 0,
  }
}

function mkSchema(
  id: string,
  anchoring: SchemaSpec['credentialAnchoring'],
  ecsKind: SchemaSpec['ecsKind']
): SchemaSpec {
  return {
    id,
    ecosystemId: '1',
    created: T(6),
    archived: false,
    presentationMode: 'PRESENTATION_MODE_PUBLIC',
    credentialFormat: 'CREDENTIAL_FORMAT_W3C_JSONLD',
    credentialAnchoring: anchoring,
    digestAlgorithm: 'sha384',
    issuerOnboardingMode: 'ISSUER_ONBOARDING_MODE_OPEN',
    verifierOnboardingMode: 'VERIFIER_ONBOARDING_MODE_OPEN',
    holderOnboardingMode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
    jsonSchemaDigestSri: `sha384-schema${id}`,
    ecsKind,
    verifierCredentialSchemaIds: [],
    issued: 0,
    verified: 0,
  }
}

export function mkEvaluation(did: string, creds: CredentialSpec[]): EvaluationSpec {
  const bySchema = new Map<string, CredentialSpec[]>()
  for (const c of creds) {
    const n = /\/vtjsc\/(\d+)\.json$/.exec(c.vtjscUrl ?? '')?.[1] ?? '0'
    bySchema.set(n, [...(bySchema.get(n) ?? []), c])
  }
  return {
    did,
    didDocumentFetchedAtBlock: 20,
    didDocumentError: null,
    keys: [`${did}#k1`],
    services: [],
    presentations: [...bySchema.entries()].map(([n, list]) => ({
      serviceId: `${did}#vpr-schemas-${n}-vtc-vp`,
      endpoint: `https://${did.slice('did:web:'.length)}/vp/${n}.json`,
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: list.map((c) => c.key),
    })),
    credentials: creds,
  }
}

export const anchoring = (
  c: CredentialSpec,
  payer: string,
  schema: string,
  n: number,
  digestEntry: string | null
): AnchoringSpec => ({
  txHash: hex(1000 + n),
  height: 50,
  msgIndex: 0,
  exchangeId: `ex-${c.key}`,
  payerVsId: payer,
  schemaId: schema,
  digest: c.digests?.sha384 ?? '',
  issuerAccreditationId: null,
  issuerVsId: payer,
  credentialValidUntil: c.validUntil,
  digestEntryId: digestEntry,
})

const digestRow = (c: CredentialSpec, id: string, vs: string, schema: string): DigestSpec => ({
  id,
  digest: c.digests?.sha384 ?? '',
  vsId: vs,
  schemaId: schema,
  createdHeight: 50,
  revoked: null,
  expires: DIGEST_EXPIRES,
  deleted: false,
  deletedHeight: null,
  endReason: null,
})

// Entries: 1 the ECS Ecosystem DID (corporation 1), 2 service A and 3 service B (corporation 2), 4 service C
// (corporation 3). Schemas of ecosystem 1: 1 Service (revocable digest), 2 Organization, 3 Persona, 4 another schema.
// A presents a self-issued Service and Organization credential; B a Service credential A issued (VS-REQ-4); C as A.
export function baseline(): State {
  const scA = mkCred({ key: 'sc-a', issuer: DID.a, subject: DID.a, schema: '1', claims: { name: 'Alpha Service' } })
  const ocA = mkCred({
    key: 'oc-a',
    issuer: DID.a,
    subject: DID.a,
    schema: '2',
    claims: { legalName: 'Alpha Org Ltd' },
  })
  const scB = mkCred({ key: 'sc-b', issuer: DID.a, subject: DID.b, schema: '1', claims: { name: 'Beta Service' } })
  const scC = mkCred({ key: 'sc-c', issuer: DID.c, subject: DID.c, schema: '1', claims: { name: 'Gamma Service' } })
  const ocC = mkCred({ key: 'oc-c', issuer: DID.c, subject: DID.c, schema: '2', claims: { legalName: 'Gamma Org' } })
  const schemas = [
    mkSchema('1', 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST', 'SERVICE'),
    mkSchema('2', 'CREDENTIAL_ANCHORING_DIGEST', 'ORGANIZATION'),
    mkSchema('3', 'CREDENTIAL_ANCHORING_DIGEST', 'PERSONA'),
    mkSchema('4', 'CREDENTIAL_ANCHORING_DIGEST', null),
  ]
  const records: VtjscRecordSpec[] = schemas.map((s) => ({
    url: `https://ecs.test/vtjsc/${s.id}.json`,
    resolves: true,
    vprRef: `vpr:verana:${VPR}:cs:${s.id}`,
    digestSri: s.jsonSchemaDigestSri,
    signerDid: DID.ecs,
    proof: proof(DID.ecs),
  }))
  const ecsEval = mkEvaluation(DID.ecs, [])
  ecsEval.presentations = [
    {
      serviceId: `${DID.ecs}#vpr-schemas-1-vtjsc-vp`,
      endpoint: 'https://ecs.test/vtjsc-vp/1.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: [],
    },
  ]
  return {
    corporations: [
      { id: '1', vsId: '1' },
      { id: '2', vsId: '2' },
      { id: '3', vsId: '4' },
    ].map((c, i) => ({
      ...c,
      policyAddress: bech32Address('verana', 100 + Number(c.id)),
      created: T(8),
      language: 'en',
      activeVersion: 1,
      acceptedNgfVersion: 1,
      sponsorCorporationId: i === 0 ? null : '1',
      deposit: {
        tu: '1.000000000000000000',
        fiatCost: '1.000000000000000000',
        unrepaidSlash: '0.000000000000000000',
        slashCount: 0,
        excluded: false,
      },
      governanceFramework: null,
    })),
    services: [
      mkService('1', '1', DID.ecs),
      mkService('2', '2', DID.a),
      mkService('3', '2', DID.b),
      mkService('4', '3', DID.c),
    ],
    ecosystems: [
      {
        id: '1',
        vsId: '1',
        created: T(5),
        archived: false,
        activeVersion: 1,
        vsHistory: [{ vsId: '1', fromHeight: 5, untilHeight: null, transitionUntil: null }],
        issued: 0,
        verified: 0,
      },
    ],
    schemas,
    accreditations: [],
    participations: [],
    ecosystemBars: [],
    acceptances: ['1', '2', '3'].map((corporationId) => ({
      ecosystemId: '1',
      corporationId,
      outcome: 'accepted' as const,
      isController: false,
      versionInForce: 1,
      acceptedVersion: 1,
      acceptanceDeadline: null,
    })),
    anchorings: [
      anchoring(scA, '2', '1', 1, '1'),
      anchoring(ocA, '2', '2', 2, null),
      anchoring(scB, '2', '1', 3, '2'),
      anchoring(scC, '4', '1', 4, '3'),
      anchoring(ocC, '4', '2', 5, null),
    ],
    digests: [digestRow(scA, '1', '2', '1'), digestRow(scB, '2', '2', '1'), digestRow(scC, '3', '4', '1')],
    evaluations: [
      ecsEval,
      mkEvaluation(DID.a, [scA, ocA]),
      mkEvaluation(DID.b, [scB]),
      mkEvaluation(DID.c, [scC, ocC]),
    ],
    vtjsc: records,
    // Ecosystem ids, not DIDs ([WL-ECS])
    ecsWhitelist: ['1'],
    ecsWhitelistFromHeight: 1,
    historyComplete: true,
    tuPeg: '1.000000000000000000',
  }
}

// Adds a Persona credential C presents, issued by B to C and anchored by B. It passes all 11 checks in the baseline
// and is not relied on by anyone (C then has two identity credentials), so it is the probe of the check tests.
export function withProbe(s: State = baseline()): State {
  const p = mkCred({ key: 'p', issuer: DID.b, subject: DID.c, schema: '3', claims: { name: 'Probe' } })
  const c = ev(s, DID.c)
  c.credentials.push(p)
  c.presentations.push({
    serviceId: `${DID.c}#vpr-schemas-3-vtc-vp`,
    endpoint: 'https://c.test/vp/3.json',
    fetched: true,
    signatureValid: true,
    error: null,
    credentialKeys: ['p'],
  })
  s.anchorings.push(anchoring(p, '3', '3', 9, null))
  return s
}

// Adds a credential of the schema that is not essential (4) to A, issued by B: A does not rely on it
export function withNonEcsProbe(s: State = baseline()): State {
  const n = mkCred({ key: 'n', issuer: DID.b, subject: DID.a, schema: '4', claims: { note: 'extra' } })
  const a = ev(s, DID.a)
  a.credentials.push(n)
  a.presentations.push({
    serviceId: `${DID.a}#vpr-schemas-4-vtc-vp`,
    endpoint: 'https://a.test/vp/4.json',
    fetched: true,
    signatureValid: true,
    error: null,
    credentialKeys: ['n'],
  })
  s.anchorings.push(anchoring(n, '3', '4', 10, null))
  return s
}

export const clone = <T>(v: T): T => structuredClone(v)

export const ev = (s: State, did: string): EvaluationSpec => {
  const e = s.evaluations.find((x) => x.did === did)
  if (!e) throw new Error(`no evaluation of ${did}`)
  return e
}
export const cr = (s: State, key: string): CredentialSpec => {
  for (const e of s.evaluations) {
    const c = e.credentials.find((x) => x.key === key)
    if (c) return c
  }
  throw new Error(`no credential ${key}`)
}
export const sch = (s: State, id: string): SchemaSpec => {
  const x = s.schemas.find((v) => v.id === id)
  if (!x) throw new Error(`no schema ${id}`)
  return x
}
export const svc = (s: State, id: string): ServiceSpec => {
  const x = s.services.find((v) => v.id === id)
  if (!x) throw new Error(`no entry ${id}`)
  return x
}
export const vtj = (s: State, schemaId: string): VtjscRecordSpec => {
  const x = s.vtjsc.find((v) => v.url === `https://ecs.test/vtjsc/${schemaId}.json`)
  if (!x) throw new Error(`no record for schema ${schemaId}`)
  return x
}
export const anchoringOf = (s: State, key: string): AnchoringSpec => {
  const d = cr(s, key).digests?.sha384
  const x = s.anchorings.find((v) => v.digest === d)
  if (!x) throw new Error(`no anchoring of ${key}`)
  return x
}
export const digestOf = (s: State, key: string): DigestSpec => {
  const d = cr(s, key).digests?.sha384
  const x = s.digests.find((v) => v.digest === d)
  if (!x) throw new Error(`no digest row of ${key}`)
  return x
}

export function point(state: State, over: { height?: number; clock?: Clock } = {}): EvalPoint {
  const clock = over.clock ?? CLOCK
  const height = over.height ?? HEAD
  return { vprId: VPR, height, time: timeAt(clock, height), clock, state }
}

export function snapshot(
  height: number,
  state: State,
  events: Snapshot['events'] = [],
  fetches: string[] = []
): Snapshot {
  return { height, state, events, fetches }
}

export function timeline(snapshots: Snapshot[], over: Partial<Timeline> = {}): Timeline {
  const last = snapshots[snapshots.length - 1]
  return { vprId: VPR, clock: CLOCK, firstHeight: 1, head: last.height, snapshots, ...over }
}

export const single = (state: State, over: Partial<Timeline> = {}): Timeline =>
  timeline([snapshot(HEAD, state)], { head: HEAD, ...over })

// The result of the credential with this `id` or `key` in a Resolve response
export const resultOf = (body: any, key: string): any => {
  const r = (body.credentials as any[]).find((c) => c.id === `https://creds.test/${key}.json`)
  if (!r) throw new Error(`no result for ${key} in ${JSON.stringify((body.credentials as any[]).map((c) => c.id))}`)
  return r
}

export function mkAccreditation(
  id: string,
  vsId: string,
  schemaId: string,
  role: AccreditationSpec['role'],
  over: Partial<AccreditationSpec> = {}
): AccreditationSpec {
  return {
    id,
    schemaId,
    role,
    vsId,
    validatorAccreditationId: null,
    onboardingState: 'VALIDATED',
    effectiveFrom: T(40),
    effectiveUntil: null,
    accreditationState: 'ACTIVE',
    recognized: true,
    excludedAbove: false,
    renewalPending: false,
    deleted: false,
    endReason: null,
    issued: 0,
    verified: 0,
    ...over,
  }
}

export function mkParticipation(
  vsId: string,
  schemaId: string,
  role: AccreditationRole,
  over: Partial<ParticipationSpec> = {}
): ParticipationSpec {
  return {
    vsId,
    schemaId,
    role,
    tu: '1.000000000000000000',
    fiatCost: '1.000000000000000000',
    unrepaidSlash: '0.000000000000000000',
    slashCount: 0,
    excluded: false,
    ...over,
  }
}

// A schema of ecosystem 1 with its VTJSC record
export function addSchema(s: State, id: string, over: Partial<SchemaSpec> = {}): SchemaSpec {
  const x: SchemaSpec = { ...clone(sch(s, '4')), id, jsonSchemaDigestSri: `sha384-schema${id}`, ...over }
  s.schemas.push(x)
  s.vtjsc.push({
    url: `https://ecs.test/vtjsc/${id}.json`,
    resolves: true,
    vprRef: `vpr:verana:${VPR}:cs:${id}`,
    digestSri: x.jsonSchemaDigestSri,
    signerDid: DID.ecs,
    proof: proof(DID.ecs),
  })
  return x
}

const B32 = 'qpzry9x8gf2tvdw0s3jn54khce6mua7l'
const polymod = (values: number[]): number => {
  const gen = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3]
  let chk = 1
  for (const v of values) {
    const top = chk >>> 25
    chk = ((chk & 0x1ffffff) << 5) ^ v
    for (let i = 0; i < 5; i++) if ((top >>> i) & 1) chk ^= gen[i]
  }
  return chk >>> 0
}

// A valid bech32 address of 20 bytes with the given prefix, derived from a small number
export function bech32Address(prefix: string, n: number): string {
  const bytes = Array.from({ length: 20 }, (_, i) => (n * 31 + i * 7) & 0xff)
  const data: number[] = []
  let acc = 0
  let bits = 0
  for (const b of bytes) {
    acc = (acc << 8) | b
    bits += 8
    while (bits >= 5) {
      bits -= 5
      data.push((acc >>> bits) & 31)
    }
  }
  if (bits > 0) data.push((acc << (5 - bits)) & 31)
  const hrp = [...prefix].map((c) => c.charCodeAt(0))
  const expand = [...hrp.map((c) => c >>> 5), 0, ...hrp.map((c) => c & 31)]
  const mod = polymod([...expand, ...data, 0, 0, 0, 0, 0, 0]) ^ 1
  const checksum = Array.from({ length: 6 }, (_, i) => (mod >>> (5 * (5 - i))) & 31)
  return `${prefix}1${[...data, ...checksum].map((d) => B32[d]).join('')}`
}

// The world of the selector and listing tests. Pairs at the head (all identifiers of all entries):
//  1 ecs; 2 a (acct); 3 b (acct); 4 c; 5 d (acct), d-old FORMER until T(200); 6 d-old CURRENT.
// Accreditation tree: entry 2 validates entry 4, entry 4 validates entry 3.
export const ACC = { a: bech32Address('verana', 1), b: bech32Address('verana', 2), d: bech32Address('verana', 3) }
export function listWorld(): State {
  const s = baseline()
  svc(s, '2').vsAccount = ACC.a
  svc(s, '3').vsAccount = ACC.b
  s.services.push(
    {
      ...mkService('5', '3', 'did:web:d.test'),
      vsAccount: ACC.d,
      vids: [
        { vid: 'did:web:d-old.test', acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
        { vid: 'did:web:d.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
      ],
    },
    {
      ...mkService('6', '1', 'did:web:d-old.test'),
      vids: [{ vid: 'did:web:d-old.test', acquiredHeight: 85, replacedHeight: null, transitionUntil: null }],
    }
  )
  s.accreditations.push(
    mkAccreditation('10', '2', '4', 'ISSUER'),
    mkAccreditation('11', '4', '4', 'ISSUER', { validatorAccreditationId: '10' }),
    mkAccreditation('12', '3', '4', 'ISSUER', { validatorAccreditationId: '11' })
  )
  return s
}
