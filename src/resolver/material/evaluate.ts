import type { ProofKey } from '../eval/types'
import type { FetchErrorCode } from '../fetch/transport'
import { instantAfter, jcs } from './canonical'
import {
  credentialLinkedVps,
  type DidService,
  lookupIn,
  type ParsedDidDocument,
  parseDidDocument,
} from './did_document'
import { documentUrl, isDid, methodListed } from './did_web'
import { type CredentialFormat, type ReadCredential, readPresentation } from './presentation'
import { type ProofCode, type ProofVerdict, type UsedKey, verifyDocument } from './proof'
import type { ResourceReader } from './types'
import { readVtjsc, schemaIdOfRef, verifyVtjsc } from './vtjsc'

export interface ArtifactRef {
  url: string
  fetchedHeight: number
  sha256: string
}

// The outcome of a proof against the DID Document of its signer in force
export interface ProofOutcome {
  valid: boolean
  code: ProofCode | 'DID_DOCUMENT_NOT_FETCHED'
  detail: string | null
  // the verification methods and keys it verified with
  used: UsedKey[]
  // the DID Document the verdict was reached against; null when the signer had none in force
  signer: ArtifactRef | null
}

export interface PresentationRecord {
  ord: number
  serviceId: string
  endpoint: string
  fetched: boolean
  // the failure of the last fetch; with `fetched` true, the earlier copy is in force
  error: FetchErrorCode | null
  // null when nothing was fetched
  signatureValid: boolean | null
  signature: { code: ProofCode; detail: string | null } | null
  // the verification methods its proofs verified with; null when it was not fetched or did not verify
  proofKeys: ProofKey[] | null
  artifact: ArtifactRef | null
  // the block of the fetch in force and its time in nanoseconds; null when nothing was fetched
  fetchedAtBlock: number | null
  fetchedAtTime: bigint | null
  // the ids of every credential it carries, those disregarded included
  credentialIds: (string | null)[]
  // identities of the credentials it carries that count; none when it is not signed by the controller
  credentialIdentities: string[]
  // the credentials it carries that are disregarded for a `validFrom` later than the time of its fetch, in carry order;
  // empty unless it is signed
  notYetValid: { id: string | null; digestSri: string; validFromNs: bigint; vtjscUrl: string | null }[]
}

export interface CredentialRecord {
  identity: string
  format: CredentialFormat
  id: string | null
  issuerDid: string | null
  subjectId: string | null
  vtjscUrl: string | null
  validFrom: string | null
  validUntil: string | null
  validFromNs: bigint | null
  validUntilNs: bigint | null
  // digits after the nanosecond that are not all zero
  validFromRest: boolean
  validUntilRest: boolean
  // `validFrom` and `validUntil` are each absent or a `dateTimeStamp`
  datesValid: boolean
  claims: Record<string, unknown> | null
  // the credential as carried; null for another container
  document: Record<string, unknown> | null
  // `sha384-<base64>` of the canonical form, another container included
  digestSri: string
  digestSha384: string | null
  digestSha512: string | null
  // the presentations that carry it, by ord
  presentations: number[]
  // null for another container than a W3C VTC
  proof: ProofOutcome | null
  // the schema the `vpr:` reference of its VTJSC record named at the last fetch of the DID's material, whether or not
  // that schema existed; null when the record had no copy in force or its reference did not resolve
  vtjscSchemaId: number | null
  // for a record that no `vtjscs` lists: what its re-evaluation fixes
  unlisted: UnlistedOutcome | null
}

export interface CheckOutcome {
  code: string | null
  rule: string | null
  unknown: boolean
}

// The schema a record names for a credential, its classification and the outcome of checks 3 and 4, as fixed at the
// re-evaluation of the DID that presents the credential
export interface UnlistedOutcome {
  schemaId: string | null
  ecosystemId: string | null
  ecsKind: string | null
  // the schema's `presentation_mode` is `PRESENTATION_MODE_PUBLIC`
  public: boolean
  schema: CheckOutcome
  conformance: CheckOutcome
  vtjscSigner: CheckOutcome
  // the verification methods the proofs of the record verified with; empty when one did not verify
  vtjscKeys: ProofKey[]
}

// What a re-evaluation reads of the indexed state at its block
export interface RecordState {
  // the schema the `vpr:` reference of the VTJSC record in force names; null when it has no copy in force or no reference
  namedSchema(url: string): Promise<number | null>
  // makes check 3 of the credential under the schema stored with it, for the reads that follow
  checkConformance(credential: Pick<CredentialRecord, 'identity' | 'document' | 'vtjscSchemaId'>): Promise<void>
  // a `vtjscs` lists the record
  listed(url: string): Promise<boolean>
  // what the re-evaluation fixes for a credential whose record no `vtjscs` lists
  unlisted(did: string, credential: CredentialRecord): Promise<UnlistedOutcome>
}

export type DidMethod = 'WEB' | 'UNSUPPORTED' | 'NOT_A_DID'

// The own evaluation of a DID (what depends on its material and on the keys of its signers)
export interface DidEvaluation {
  did: string
  method: DidMethod
  didDocument: {
    url: string | null
    fetchedHeight: number | null
    sha256: string | null
    error: FetchErrorCode | null
  }
  // every service entry that is not a LinkedVerifiablePresentation, verbatim
  services: DidService[]
  presentations: PresentationRecord[]
  credentials: CredentialRecord[]
}

export interface EvaluationResult {
  evaluation: DidEvaluation
  // differs from `previous`
  changed: boolean
  // proofs and signatures verified now, and kept from `previous` because the signer's DID Document was the same
  verified: number
  reused: number
}

const ref = (c: { url: string; height: number; sha256: string }): ArtifactRef => ({
  url: c.url,
  fetchedHeight: c.height,
  sha256: c.sha256,
})

const sameRef = (a: ArtifactRef | null, b: ArtifactRef | null): boolean =>
  a !== null && b !== null && a.url === b.url && a.sha256 === b.sha256

interface Signer {
  doc: ParsedDidDocument
  ref: ArtifactRef
}

class Signers {
  private readonly cache = new Map<string, Promise<Signer | null>>()
  constructor(private readonly reader: ResourceReader) {}

  // the DID Document of `did` in force; null when none is
  of(did: string): Promise<Signer | null> {
    let p = this.cache.get(did)
    if (!p) {
      p = this.load(did)
      this.cache.set(did, p)
    }
    return p
  }

  private async load(did: string): Promise<Signer | null> {
    const mapped = documentUrl(did)
    if (mapped.status !== 'URL') return null
    const { copy } = await this.reader.inForce(mapped.url, 'DID_DOCUMENT', did)
    if (!copy) return null
    const doc = parseDidDocument(copy.bytes, did)
    return doc ? { doc, ref: ref(copy) } : null
  }
}

const outcome = (verdict: ProofVerdict, signer: ArtifactRef): ProofOutcome => ({
  valid: verdict.code === 'OK',
  code: verdict.code,
  detail: verdict.detail ?? null,
  used: verdict.used ?? [],
  signer,
})

const proofKey = (u: UsedKey): ProofKey => ({
  verificationMethod: u.verificationMethod,
  digestSri: u.digestSri,
  expires: u.expires,
  revoked: u.revoked,
})

const noSigner = (did: string | null): ProofOutcome => ({
  valid: false,
  code: did !== null && isDid(did) && !methodListed(did) ? 'DID_METHOD_NOT_ALLOWED' : 'DID_DOCUMENT_NOT_FETCHED',
  detail: null,
  used: [],
  signer: null,
})

// The own evaluation of `did` from the material in force. A proof is verified again only when the DID Document
// of its signer is not the one `previous` verified it against, or when that verdict lacked a document.
export async function evaluateDid(
  did: string,
  reader: ResourceReader,
  previous: DidEvaluation | null = null,
  records: RecordState | null = null
): Promise<EvaluationResult> {
  const mapped = documentUrl(did)
  const empty: DidEvaluation = {
    did,
    method: mapped.status === 'URL' ? 'WEB' : mapped.status === 'NOT_A_DID' ? 'NOT_A_DID' : 'UNSUPPORTED',
    didDocument: {
      url: null,
      fetchedHeight: null,
      sha256: null,
      // a method that is not listed is not fetched; a listed one that maps to no URL is a failed fetch
      error: mapped.status === 'UNSUPPORTED' && methodListed(did) ? 'UNREACHABLE' : null,
    },
    services: [],
    presentations: [],
    credentials: [],
  }
  const counts = { verified: 0, reused: 0 }
  const done = (evaluation: DidEvaluation): EvaluationResult => ({
    evaluation,
    changed: previous === null || !sameEvaluation(previous, evaluation),
    ...counts,
  })
  if (mapped.status !== 'URL') return done(empty)

  const { copy, error } = await reader.inForce(mapped.url, 'DID_DOCUMENT', did)
  const own = copy ? parseDidDocument(copy.bytes, did) : null
  const evaluation: DidEvaluation = {
    ...empty,
    didDocument: {
      url: mapped.url,
      fetchedHeight: own && copy ? copy.height : null,
      sha256: own && copy ? copy.sha256 : null,
      // the copy in force is the document of another DID
      error: copy && !own ? (error ?? 'UNREACHABLE') : error,
    },
  }
  if (!own || !copy) return done(evaluation)
  const ownRef = ref(copy)
  evaluation.services = own.services

  const signers = new Signers(reader)
  // of an endpoint named twice, the first
  const presentationsBefore = new Map([...(previous?.presentations ?? [])].reverse().map((p) => [p.endpoint, p]))
  const credentialsBefore = new Map(previous?.credentials.map((c) => [c.identity, c]))
  const found = new Map<string, CredentialRecord>()
  // the signed presentations, with the verdict on each
  const signed: { record: PresentationRecord; verdict: ProofVerdict }[] = []
  // the latest fetch of a signed presentation that carries a credential, by identity
  const latestFetch = new Map<string, bigint | null>()
  let ord = 0
  for (const service of credentialLinkedVps(own)) {
    for (const endpoint of service.endpoints) {
      const { copy: vp, error: vpError } = await reader.inForce(endpoint, 'LINKED_VP', did)
      const record: PresentationRecord = {
        ord: ord++,
        serviceId: service.id,
        endpoint,
        fetched: vp !== null,
        error: vpError,
        signatureValid: null,
        signature: null,
        proofKeys: null,
        artifact: vp ? ref(vp) : null,
        fetchedAtBlock: vp ? vp.height : null,
        fetchedAtTime: vp ? await reader.timeOfHeight(vp.height) : null,
        credentialIds: [],
        credentialIdentities: [],
        notYetValid: [],
      }
      evaluation.presentations.push(record)
      if (!vp) continue
      const before = presentationsBefore.get(endpoint)
      const known: ProofVerdict | undefined =
        before?.signature &&
        sameRef(before.artifact, record.artifact) &&
        previous?.didDocument.sha256 === ownRef.sha256 &&
        // a verdict stored without its keys is reached again
        (before.signatureValid !== true || Array.isArray(before.proofKeys))
          ? {
              code: before.signature.code,
              ...(before.signature.detail === null ? {} : { detail: before.signature.detail }),
            }
          : undefined
      if (known) counts.reused++
      else counts.verified++
      const read = await readPresentation(vp.bytes, own, known)
      if (!read) {
        record.signatureValid = false
        record.signature = { code: 'MALFORMED', detail: 'not a JSON object' }
        continue
      }
      record.signatureValid = read.signatureValid
      record.signature = { code: read.signature.code, detail: read.signature.detail ?? null }
      record.credentialIds = read.credentialIds
      if (read.signatureValid) {
        record.proofKeys = known ? (before?.proofKeys ?? null) : (read.signature.used ?? []).map(proofKey)
        signed.push({ record, verdict: read.signature })
        for (const c of read.credentials) {
          const seen = latestFetch.get(c.identity)
          latestFetch.set(
            c.identity,
            seen === undefined || record.fetchedAtTime === null || (seen !== null && record.fetchedAtTime > seen)
              ? record.fetchedAtTime
              : seen
          )
        }
      }
    }
  }

  // a credential with valid dates whose `validFrom` is later than the latest fetch of a signed presentation that carries
  // it is disregarded
  const notYetValid = (c: ReadCredential): boolean => {
    const time = latestFetch.get(c.identity) ?? null
    return (
      c.datesValid &&
      c.validFromNs !== null &&
      time !== null &&
      instantAfter({ ns: c.validFromNs, rest: c.validFromRest }, time)
    )
  }
  // a signed presentation is read again, one at a time, for the credentials that are kept
  for (const p of signed) {
    const { copy: vp } = await reader.inForce(p.record.endpoint, 'LINKED_VP', did)
    for (const c of (vp ? await readPresentation(vp.bytes, own, p.verdict) : null)?.credentials ?? []) {
      if (notYetValid(c)) {
        p.record.notYetValid.push({
          id: c.id,
          digestSri: c.digestSri,
          validFromNs: c.validFromNs as bigint,
          vtjscUrl: c.vtjscUrl,
        })
        continue
      }
      p.record.credentialIdentities.push(c.identity)
      const seen = found.get(c.identity)
      if (seen) seen.presentations.push(p.record.ord)
      else found.set(c.identity, credentialRecord(c, p.record.ord))
    }
  }

  const fetchedNow = fetchedAnew(previous, evaluation)
  for (const record of found.values()) {
    const earlier = credentialsBefore.get(record.identity) ?? null
    if (record.format === 'W3C_VTC' && record.document) {
      record.proof = await proofOf(record, signers, earlier?.proof ?? null, counts)
    }
    if (record.vtjscUrl !== null) {
      // the schema is read again only when the material of the DID was fetched
      record.vtjscSchemaId =
        records && (fetchedNow || !earlier)
          ? await records.namedSchema(record.vtjscUrl)
          : (earlier?.vtjscSchemaId ?? null)
      if (records && record.format === 'W3C_VTC') {
        await records.checkConformance(record)
        if (!(await records.listed(record.vtjscUrl))) record.unlisted = await records.unlisted(did, record)
      }
    }
    evaluation.credentials.push(record)
  }
  return done(evaluation)
}

// A fetch of the DID's own material (its DID Document or a presentation) is in force that `previous` did not read
function fetchedAnew(previous: DidEvaluation | null, now: DidEvaluation): boolean {
  if (previous === null) return true
  if (previous.didDocument.fetchedHeight !== now.didDocument.fetchedHeight) return true
  if (previous.presentations.length !== now.presentations.length) return true
  return now.presentations.some(
    (p, i) => previous.presentations[i].artifact?.fetchedHeight !== p.artifact?.fetchedHeight
  )
}

async function proofOf(
  read: Pick<CredentialRecord, 'issuerDid' | 'document'>,
  signers: Signers,
  before: ProofOutcome | null,
  counts: { verified: number; reused: number }
): Promise<ProofOutcome> {
  if (read.issuerDid === null || read.document === null) {
    return { valid: false, code: 'MALFORMED', detail: 'no issuer', used: [], signer: null }
  }
  const signer = await signers.of(read.issuerDid)
  if (!signer) return noSigner(read.issuerDid)
  const complete = before?.used.every((u) => u.expires !== undefined && u.revoked !== undefined)
  if (before && complete && before.code !== 'DID_DOCUMENT_NOT_FETCHED' && sameRef(before.signer, signer.ref)) {
    counts.reused++
    return before
  }
  counts.verified++
  return outcome(
    await verifyDocument(read.document, lookupIn(signer.doc), { purposes: ['assertionMethod'] }),
    signer.ref
  )
}

function credentialRecord(c: ReadCredential, ord: number): CredentialRecord {
  return {
    identity: c.identity,
    format: c.format,
    id: c.id,
    issuerDid: c.issuerDid,
    subjectId: c.subjectId,
    vtjscUrl: c.vtjscUrl,
    validFrom: c.validFrom,
    validUntil: c.validUntil,
    validFromNs: c.validFromNs,
    validUntilNs: c.validUntilNs,
    validFromRest: c.validFromRest,
    validUntilRest: c.validUntilRest,
    datesValid: c.datesValid,
    claims: c.claims,
    document: c.format === 'W3C_VTC' ? c.document : null,
    digestSri: c.digestSri,
    digestSha384: c.digestSha384,
    digestSha512: c.digestSha512,
    presentations: [ord],
    proof: null,
    vtjscSchemaId: null,
    unlisted: null,
  }
}

const plain = (v: unknown): unknown =>
  typeof v === 'bigint'
    ? v.toString()
    : Array.isArray(v)
      ? v.map(plain)
      : v !== null && typeof v === 'object'
        ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, plain(x)]))
        : v

const sameValue = (a: unknown, b: unknown): boolean => jcs(plain(a)) === jcs(plain(b))

// Whether two evaluations hold the same material and outcomes, compared one credential at a time
export function sameEvaluation(a: DidEvaluation, b: DidEvaluation): boolean {
  const { credentials: ac, ...restA } = a
  const { credentials: bc, ...restB } = b
  return sameValue(restA, restB) && ac.length === bc.length && ac.every((c, i) => sameValue(c, bc[i]))
}

// One VTJSC record, written at each fetch of that VTJSC
export interface VtjscRecord {
  url: string
  fetchedHeight: number | null
  sha256: string | null
  error: FetchErrorCode | null
  // the copy in force is a VTJSC
  resolves: boolean
  signerDid: string | null
  vprRef: string | null
  // the schema of the indexed VPR the reference names, when it existed at the end of the block of the fetch
  vprSchemaId: number | null
  // per ecosystem, the block of the first copy that met the listing condition at its fetch
  listedFrom: Record<string, number>
  digestSri: string | null
  proof: ProofOutcome | null
}

// `exists` tells whether a schema exists in the state at the end of a block; the record names a schema only if it did
// at the block of its copy
export async function vtjscRecord(
  url: string,
  reader: ResourceReader,
  vprId: string,
  exists: (schemaId: number, height: number) => Promise<boolean> = async () => true
): Promise<VtjscRecord> {
  const { copy, error } = await reader.inForce(url, 'VTJSC')
  const base: VtjscRecord = {
    url,
    fetchedHeight: copy?.height ?? null,
    sha256: copy?.sha256 ?? null,
    error,
    resolves: false,
    signerDid: null,
    vprRef: null,
    vprSchemaId: null,
    listedFrom: {},
    digestSri: null,
    proof: null,
  }
  const read = copy ? readVtjsc(copy.bytes, url) : null
  if (!read) return base
  const signer = read.signerDid ? await new Signers(reader).of(read.signerDid) : null
  const named = schemaIdOfRef(read.vprRef, vprId)
  return {
    ...base,
    resolves: true,
    signerDid: read.signerDid,
    vprRef: read.vprRef,
    vprSchemaId: named !== null && (await exists(named, copy?.height as number)) ? named : null,
    digestSri: read.digestSri,
    proof: signer ? outcome(await verifyVtjsc(read, signer.doc), signer.ref) : noSigner(read.signerDid),
  }
}

export interface ReverseIndexRows {
  // each digest the credentials carry, under both algorithms
  digests: { digest: string; algorithm: 'sha384' | 'sha512' }[]
  vtjscUrls: string[]
  issuerDids: string[]
}

// What the reverse indexes of an evaluation hold: stored digest, VTJSC URL and issuer DID to the DID
export function reverseIndexRows(evaluation: DidEvaluation): ReverseIndexRows {
  const digests: ReverseIndexRows['digests'] = []
  const urls = new Set<string>()
  const issuers = new Set<string>()
  for (const c of evaluation.credentials) {
    if (c.digestSha384 !== null) digests.push({ digest: c.digestSha384, algorithm: 'sha384' })
    if (c.digestSha512 !== null) digests.push({ digest: c.digestSha512, algorithm: 'sha512' })
    if (c.vtjscUrl !== null) urls.add(c.vtjscUrl)
    if (c.issuerDid !== null) issuers.add(c.issuerDid)
  }
  return { digests, vtjscUrls: [...urls].sort(), issuerDids: [...issuers].sort() }
}
