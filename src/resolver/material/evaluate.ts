import type { FetchErrorCode } from '../fetch/transport'
import { instantAfter, jcs } from './canonical'
import {
  credentialLinkedVps,
  type DidService,
  lookupIn,
  type ParsedDidDocument,
  parseDidDocument,
} from './did_document'
import { documentUrl } from './did_web'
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
  artifact: ArtifactRef | null
  // the ids of every credential it carries, those disregarded included
  credentialIds: (string | null)[]
  // identities of the credentials it carries that count; none when it is not signed by the controller
  credentialIdentities: string[]
  // the credentials it carries that are disregarded for a `validFrom` later than the time of its fetch, in carry order;
  // empty unless it is signed
  notYetValid: { id: string | null; validFromNs: bigint }[]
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
  claims: Record<string, unknown> | null
  // the credential as carried; null for another container
  document: Record<string, unknown> | null
  digestSha384: string | null
  digestSha512: string | null
  // the presentations that carry it, by ord
  presentations: number[]
  // null for another container than a W3C VTC
  proof: ProofOutcome | null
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
    const { copy } = await this.reader.inForce(mapped.url)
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

const noSigner = (): ProofOutcome => ({
  valid: false,
  code: 'DID_DOCUMENT_NOT_FETCHED',
  detail: null,
  used: [],
  signer: null,
})

// The own evaluation of `did` from the material in force. A proof is verified again only when the DID Document
// of its signer is not the one `previous` verified it against, or when that verdict lacked a document.
export async function evaluateDid(
  did: string,
  reader: ResourceReader,
  previous: DidEvaluation | null = null
): Promise<EvaluationResult> {
  const mapped = documentUrl(did)
  const empty: DidEvaluation = {
    did,
    method: mapped.status === 'URL' ? 'WEB' : mapped.status === 'NOT_A_DID' ? 'NOT_A_DID' : 'UNSUPPORTED',
    didDocument: {
      url: null,
      fetchedHeight: null,
      sha256: null,
      error: mapped.status === 'UNSUPPORTED' ? 'UNREACHABLE' : null,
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

  const { copy, error } = await reader.inForce(mapped.url)
  const own = copy ? parseDidDocument(copy.bytes, did) : null
  const evaluation: DidEvaluation = {
    ...empty,
    didDocument: {
      url: mapped.url,
      fetchedHeight: own && copy ? copy.height : null,
      sha256: own && copy ? copy.sha256 : null,
      error,
    },
  }
  if (!own || !copy) return done(evaluation)
  const ownRef = ref(copy)
  evaluation.services = own.services

  const signers = new Signers(reader)
  const found = new Map<string, { record: CredentialRecord; read: ReadCredential }>()
  // the signed presentations, with the block time of the fetch in force that read each
  const signed: { record: PresentationRecord; credentials: ReadCredential[]; time: bigint | null }[] = []
  let ord = 0
  for (const service of credentialLinkedVps(own)) {
    for (const endpoint of service.endpoints) {
      const { copy: vp, error: vpError } = await reader.inForce(endpoint)
      const record: PresentationRecord = {
        ord: ord++,
        serviceId: service.id,
        endpoint,
        fetched: vp !== null,
        error: vpError,
        signatureValid: null,
        signature: null,
        artifact: vp ? ref(vp) : null,
        credentialIds: [],
        credentialIdentities: [],
        notYetValid: [],
      }
      evaluation.presentations.push(record)
      if (!vp) continue
      const before = previous?.presentations.find((p) => p.endpoint === endpoint)
      const known: ProofVerdict | undefined =
        before?.signature && sameRef(before.artifact, record.artifact) && previous?.didDocument.sha256 === ownRef.sha256
          ? {
              code: before.signature.code,
              ...(before.signature.detail === null ? {} : { detail: before.signature.detail }),
            }
          : undefined
      if (known) counts.reused++
      else counts.verified++
      const read = readPresentation(vp.bytes, own, known)
      if (!read) {
        record.signatureValid = false
        record.signature = { code: 'MALFORMED', detail: 'not a JSON object' }
        continue
      }
      record.signatureValid = read.signatureValid
      record.signature = { code: read.signature.code, detail: read.signature.detail ?? null }
      record.credentialIds = read.credentialIds
      if (read.signatureValid)
        signed.push({ record, credentials: read.credentials, time: await reader.timeOfHeight(vp.height) })
    }
  }

  // a credential whose `validFrom` is later than the latest fetch of a signed presentation that carries it, or that has a
  // date that is not an RFC 3339 date-time, is disregarded (IDX-VT-EVAL-3)
  const latestFetch = new Map<string, bigint | null>()
  for (const p of signed)
    for (const c of p.credentials) {
      const seen = latestFetch.get(c.identity)
      latestFetch.set(
        c.identity,
        seen === undefined || p.time === null || (seen !== null && p.time > seen) ? p.time : seen
      )
    }
  const notYetValid = (c: ReadCredential): boolean => {
    const time = latestFetch.get(c.identity) ?? null
    return c.validFromNs !== null && time !== null && instantAfter({ ns: c.validFromNs, rest: c.validFromRest }, time)
  }
  for (const p of signed) {
    for (const c of p.credentials) {
      if (!c.datesValid) continue
      if (notYetValid(c)) {
        p.record.notYetValid.push({ id: c.id, validFromNs: c.validFromNs as bigint })
        continue
      }
      p.record.credentialIdentities.push(c.identity)
      const seen = found.get(c.identity)
      if (seen) seen.record.presentations.push(p.record.ord)
      else found.set(c.identity, { record: credentialRecord(c, p.record.ord), read: c })
    }
  }

  for (const { record, read } of found.values()) {
    if (read.format === 'W3C_VTC' && read.document) {
      const before = previous?.credentials.find((c) => c.identity === record.identity)?.proof ?? null
      record.proof = await proofOf(read, signers, before, counts)
    }
    evaluation.credentials.push(record)
  }
  return done(evaluation)
}

async function proofOf(
  read: ReadCredential,
  signers: Signers,
  before: ProofOutcome | null,
  counts: { verified: number; reused: number }
): Promise<ProofOutcome> {
  if (read.issuerDid === null || read.document === null) {
    return { valid: false, code: 'MALFORMED', detail: 'no issuer', used: [], signer: null }
  }
  const signer = await signers.of(read.issuerDid)
  if (!signer) return noSigner()
  if (before && before.code !== 'DID_DOCUMENT_NOT_FETCHED' && sameRef(before.signer, signer.ref)) {
    counts.reused++
    return before
  }
  counts.verified++
  return outcome(verifyDocument(read.document, lookupIn(signer.doc), { purposes: ['assertionMethod'] }), signer.ref)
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
    claims: c.claims,
    document: c.format === 'W3C_VTC' ? c.document : null,
    digestSha384: c.digestSha384,
    digestSha512: c.digestSha512,
    presentations: [ord],
    proof: null,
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

// Whether two evaluations hold the same material and outcomes
export function sameEvaluation(a: DidEvaluation, b: DidEvaluation): boolean {
  return jcs(plain(a)) === jcs(plain(b))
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
  // the schema of the indexed VPR the reference names
  vprSchemaId: number | null
  digestSri: string | null
  proof: ProofOutcome | null
}

export async function vtjscRecord(url: string, reader: ResourceReader, vprId: string): Promise<VtjscRecord> {
  const { copy, error } = await reader.inForce(url)
  const base: VtjscRecord = {
    url,
    fetchedHeight: copy?.height ?? null,
    sha256: copy?.sha256 ?? null,
    error,
    resolves: false,
    signerDid: null,
    vprRef: null,
    vprSchemaId: null,
    digestSri: null,
    proof: null,
  }
  const read = copy ? readVtjsc(copy.bytes, url) : null
  if (!read) return base
  const signer = read.signerDid ? await new Signers(reader).of(read.signerDid) : null
  return {
    ...base,
    resolves: true,
    signerDid: read.signerDid,
    vprRef: read.vprRef,
    vprSchemaId: schemaIdOfRef(read.vprRef, vprId),
    digestSri: read.digestSri,
    proof: signer ? outcome(verifyVtjsc(read, signer.doc), signer.ref) : noSigner(),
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
