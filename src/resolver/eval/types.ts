// What the evaluator reads (a StateReader over the chain state at H and the material in force at H) and what it returns.
// Times are nanoseconds since the epoch as bigint, heights are numbers, ids are decimal strings.

export type Ns = bigint

import type { UnlistedOutcome } from '../material/evaluate'
import type { VerificationMethodRef } from '../material/vm_digest'

export type { VerificationMethodRef }

export type EcsKind = 'SERVICE' | 'ORGANIZATION' | 'PERSONA' | 'USER_AGENT' | 'BADGE'
export type MatchRole = 'CURRENT' | 'FORMER'
export type FetchError =
  | 'UNREACHABLE'
  | 'SCHEME_NOT_ALLOWED'
  | 'ADDRESS_NOT_ALLOWED'
  | 'TOO_MANY_REDIRECTS'
  | 'TOO_LARGE'
  | 'TIMEOUT'
export type AccreditationRole = 'ISSUER' | 'VERIFIER' | 'ISSUER_GRANTOR' | 'VERIFIER_GRANTOR' | 'ECOSYSTEM' | 'HOLDER'

export type FailureCode =
  | 'SUBJECT_MISMATCH'
  | 'SIGNATURE_INVALID'
  | 'SCHEMA_NOT_RESOLVED'
  | 'SCHEMA_NOT_PUBLIC'
  | 'CREDENTIAL_NOT_CONFORMANT'
  | 'VTJSC_ISSUER_MISMATCH'
  | 'VTJSC_SIGNATURE_INVALID'
  | 'ECOSYSTEM_NOT_WHITELISTED'
  | 'NOT_ANCHORED'
  | 'ANCHORING_UNKNOWN'
  | 'DIGEST_REVOKED'
  | 'DIGEST_EXPIRED'
  | 'ISSUER_NOT_AUTHORIZED'
  | 'GF_NOT_ACCEPTED'
  | 'ISSUER_NOT_VS'
  | 'HOLDER_NOT_RECOGNIZED'
  | 'IDENTIFIER_NOT_MATCHED'
  | 'EXCLUDED'
  | 'CREDENTIAL_DATE_INVALID'
  | 'CREDENTIAL_EXPIRED'
  | 'SERVICE_CREDENTIAL_MISSING'
  | 'SERVICE_CREDENTIAL_NOT_UNIQUE'
  | 'IDENTITY_CREDENTIAL_MISSING'
  | 'IDENTITY_CREDENTIAL_NOT_UNIQUE'
  | 'IDENTITY_CREDENTIAL_NOT_ALLOWED'
  | 'CORPORATION_MISMATCH'
  | 'DID_DOCUMENT_NOT_FETCHED'
  | 'DID_METHOD_NOT_ALLOWED'
  | 'NOT_A_DID'

export interface Failure {
  rule: string
  code: FailureCode
}

// What the evaluation is asked for: the block H, its time T, the indexed VPR and the inputs that are not tables
export interface EvalContext {
  vprId: string
  height: number
  time: Ns
  // WL-ECS version in force at H: Ecosystem ids
  ecsWhitelist: readonly string[]
  historyComplete: boolean
}

// One vid_history row, with the entry's owner and its identifier at T
export interface IdentifierRow {
  vsId: string
  corporationId: string
  vid: string
  currentVid: string
  acquiredAt: Ns
  acquiredHeight: number
  replacedAt: Ns | null
  replacedHeight: number | null
  // position of the rotation in event order, to break a tie of replacedAt
  replacedOrder: bigint | null
  transitionUntil: Ns | null
}

export interface EntryRow {
  vsId: string
  corporationId: string
  // the identifier of the entry at T
  currentVid: string
}

export interface SchemaRow {
  id: string
  ecosystemId: string
  presentationMode: string
  credentialFormat: string
  credentialAnchoring: string
  digestAlgorithm: 'sha384' | 'sha512'
  issuerOnboardingMode: string
  holderOnboardingMode: string
  jsonSchemaDigestSri: string
  // per ECS-EC; null for any other schema
  ecsKind: EcsKind | null
}

// A move of Ecosystem.vs_id: the former entry and its window
export interface EcosystemMove {
  formerVsId: string
  untilHeight: number
  // the block time of the move: the end of the window when the row closed with no window
  until: Ns
  transitionUntil: Ns | null
}

export interface EcosystemRow {
  id: string
  vsId: string
  moves: EcosystemMove[]
}

export interface ProofKey {
  verificationMethod: string
  digestSri: string
  expires: string | null
  revoked: string | null
}

// What a proof checked at the re-evaluation left: ok true or false, null when it could not be checked.
// `keys` holds every verification method the proofs used; the method and digest above are the first of them.
export interface ProofOutcome {
  ok: boolean | null
  // the code of the failure when the proof was verified: DID_DOCUMENT_NOT_FETCHED when its signer had no DID Document
  error?: string | null
  verificationMethod: string | null
  digestSri: string | null
  keys?: ProofKey[]
}

export interface VtjscRow {
  url: string
  resolves: boolean
  vprRef: string | null
  digestSri: string | null
  signerDid: string | null
  // the schema its `vpr:` reference names, when that schema existed at the end of the block of the fetch in force
  vprSchemaId: string | null
  // per ecosystem id, the block of its first copy that met the listing condition at its fetch
  listedFrom: Record<string, number>
  proof: ProofOutcome
}

// One VTJSC record of an Ecosystem DID's `vtjscs` listing, as the copy in force describes it
export interface VtjscListing {
  url: string
  schemaId: string
  digestSriMatches: boolean
  issuer: string
  proofFailure: 'VTJSC_SIGNATURE_INVALID' | 'DID_DOCUMENT_NOT_FETCHED' | 'DID_METHOD_NOT_ALLOWED' | null
  // one per proof; null when a proof did not verify
  verificationMethods: VerificationMethodRef[] | null
  error: FetchError | null
}

export interface PresentationRow {
  serviceId: string
  endpoint: string
  fetched: boolean
  // the block of the fetch in force and its time; null when `fetched` is false
  fetchedAtBlock: number | null
  fetchedAtTime: Ns | null
  signatureValid: boolean | null
  // the verification methods its proofs verified with; null when it was not fetched or did not verify
  proofKeys: ProofKey[] | null
  error: FetchError | null
  // the credentials of the evaluation it carries (those disregarded are not among them)
  credentialKeys: string[]
  // the ids of every credential it carries, those disregarded included; empty when it was not fetched
  credentialIds: (string | null)[]
  // the credentials it carries that are disregarded for a `validFrom` later than its fetch
  notYetValid: { id: string | null; digestSri: string; validFrom: Ns; vtjscUrl: string | null }[]
}

// A service entry of a DID Document with every member it has
export interface ServiceEntry {
  id: string
  type: string | string[]
  serviceEndpoint: unknown
  [member: string]: unknown
}

export interface CredentialRow {
  // JCS canonical identity of the credential
  key: string
  // SHA-384 of the JCS form as carried, as `sha384-<base64>`
  digestSri: string
  id: string | null
  container: 'W3C_VTC' | 'OTHER'
  // null when the credential has no issuer
  issuerDid: string | null
  subjectId: string | null
  vtjscUrl: string | null
  // exact instants, never clamped; null when absent or not valid
  validFrom: Ns | null
  validUntil: Ns | null
  // `validFrom` and `validUntil` are each absent or valid
  datesValid: boolean
  // `validUntil` has digits after the nanosecond that are not all zero
  validUntilRest: boolean
  claims: Record<string, unknown>
  // the credential as carried; null when it is not a JSON object
  document: Record<string, unknown> | null
  // digestJCS under both algorithms, base64; null for another container
  digests: { sha384: string; sha512: string } | null
  proof: ProofOutcome
  // the schema its VTJSC record named at the last fetch of the DID's material, whether or not it existed
  vtjscSchemaId: string | null
  // for a record that no `vtjscs` lists: what the DID's re-evaluation fixed
  unlisted: UnlistedOutcome | null
}

// The own evaluation of one DID in force at H and the state of its DID Document
export interface DidMaterial {
  did: string
  didDocumentFetchedAtBlock: number | null
  didDocumentError: FetchError | null
  // the verification methods listed under `assertionMethod`, in its order
  keys: VerificationMethodRef[]
  services: ServiceEntry[]
  presentations: PresentationRow[]
  credentials: CredentialRow[]
}

export interface AnchoringRow {
  txHash: string
  height: number
  time: Ns
  msgIndex: number
  exchangeId: string | null
  payerVsId: string
  schemaId: string
  digest: string
  issuerAccreditationId: string | null
  issuerVsId: string | null
  credentialValidUntil: Ns | null
  digestEntryId: string | null
}

export interface DigestRow {
  id: string
  digest: string
  vsId: string
  schemaId: string | null
  createdAt: Ns
  revoked: Ns | null
  // null when the Digest row has no expiry
  expires: Ns | null
  deleted: boolean
  deletedAt: Ns | null
  endReason: string | null
}

export interface AccreditationRow {
  id: string
  schemaId: string
  role: AccreditationRole
  vsId: string
  validatorAccreditationId: string | null
  effectiveFrom: Ns | null
  effectiveUntil: Ns | null
  // the derived flags at H
  recognized: boolean
  excludedAbove: boolean
  // what the walk of excluded_above met first, when it is known
  excludedAboveKind?: 'PARTICIPATION' | 'CORPORATION'
  // the ancestor entry that walk met, and its owner
  excludedAboveAt?: { id: string; vsId: string; schemaId: string; role: AccreditationRole; corporationId: string }
  // the entry has ended (revoked or expired) and when
  deleted?: boolean
  deletedAt?: Ns | null
}

export interface AcceptanceRow {
  // GF-QRY-6 steps 3 and 4: accepted, else in grace, else not accepted
  outcome: 'accepted' | 'in_grace' | 'not_accepted'
  // GF-QRY-6 step 2, independent of the outcome
  isController: boolean
  versionInForce: number
  acceptedVersion: number | null
  acceptanceDeadline: Ns | null
}

// The chain state at H and the off-chain material in force at H. Every method reads at H; none fetches.
export interface StateReader {
  // every vid_history row of the string, live and deleted entries, rows acquired at or before H
  identifierRows(vid: string): Promise<IdentifierRow[]>
  entry(vsId: string): Promise<EntryRow | null>
  schema(id: string): Promise<SchemaRow | null>
  // the stored `json_schema` of a schema at H; null when there is none
  jsonSchema(id: string): Promise<string | null>
  // the kept result of check 3 of a credential under a `json_schema`; null when there is none
  conformance(credentialKey: string, jsonSchema: string): Promise<boolean | null>
  ecosystem(id: string): Promise<EcosystemRow | null>
  vtjsc(url: string): Promise<VtjscRow | null>
  // the ids of the ecosystems the DID identifies at H, archived ones included, ascending
  ecosystemsOf(did: string): Promise<string[]>
  // the VTJSC records listed for the ecosystems the DID identifies (`evidence.vtjscs`), ordered by url
  vtjscsOf(did: string): Promise<VtjscListing[]>
  material(did: string): Promise<DidMaterial | null>
  // credential_issuance anchorings of the digest, earliest first
  anchorings(digest: string): Promise<AnchoringRow[]>
  digestRow(id: string): Promise<DigestRow | null>
  accreditation(id: string): Promise<AccreditationRow | null>
  // accreditation entries (live and deleted) of the entries, one schema and role
  accreditationsOf(vsIds: string[], schemaId: string, role: AccreditationRole): Promise<AccreditationRow[]>
  // exclusion of the participation (vs_id, schema_id, role)
  participationExcluded(vsId: string, schemaId: string, role: AccreditationRole): Promise<boolean>
  // exclusion of the TrustDeposit of the corporation
  corporationExcluded(corporationId: string): Promise<boolean>
  // Check Acceptance of (ecosystem, corporation) at T
  acceptance(ecosystemId: string, corporationId: string): Promise<AcceptanceRow>
}

export interface PairRef {
  did: string
  vsId: string
}

export interface ResolveRequest {
  did: string
  vsId?: string
  credentialClaims?: boolean
  evidence?: boolean
  presentations?: boolean
  services?: boolean
  issuerAuthorizations?: { schemaIds: string[] }
}

export interface ResolvedNames {
  service_name: string | null
  controller_name: string | null
  controller_kind: 'ORGANIZATION' | 'PERSONA' | null
  trusted: boolean | null
}

export interface CredentialsOfResult {
  id: string | null
  presentedBy?: string
  schemaId: string | null
  trusted: boolean | null
  failure?: { code: FailureCode }
}

export type ResolveOutcome =
  | { kind: 'ok'; body: Record<string, unknown> }
  // no entry held the DID at or before H
  | { kind: 'not_found' }
  // vsId names an entry the DID does not match at T
  | { kind: 'bad_vs_id' }
