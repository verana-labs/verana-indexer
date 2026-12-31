// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The contract the M8 tests are written against (spec 592910c). The implementation is adapted to it:
//  - `State` is the chain state at one block plus the off-chain material in force there (stored own evaluations,
//    VTJSC records, whitelist version, DID Documents). Every field is what the spec says is read at H.
//  - `EvalPoint` is State + the response block H and its time T. `evaluate` is the pure function behind Resolve:
//    the same code path as the route (M8 plan A22).
//  - `Timeline` is a sequence of States by block. The HTTP seam seeds it into a database (one snapshot = the state
//    from its block on, versioned like the real tables) and starts the real API over it.
// The seams are loaded from `test/helper/m8_seams.ts`, which the implementation provides.
import type { UnlistedOutcome } from '../../../src/resolver/material/evaluate'
import type { Api } from '../m1b/_harness'

export type Iso = string
export type Id = string
export type EcsKind = 'SERVICE' | 'ORGANIZATION' | 'PERSONA' | 'USER_AGENT' | 'BADGE'
export type FetchErrorCode =
  | 'UNREACHABLE'
  | 'SCHEME_NOT_ALLOWED'
  | 'ADDRESS_NOT_ALLOWED'
  | 'TOO_MANY_REDIRECTS'
  | 'TOO_LARGE'
  | 'TIMEOUT'
export type AccreditationRole = 'ISSUER' | 'VERIFIER' | 'ISSUER_GRANTOR' | 'VERIFIER_GRANTOR' | 'ECOSYSTEM' | 'HOLDER'
export type AccreditationStateName =
  | 'PENDING'
  | 'FUTURE'
  | 'ACTIVE'
  | 'BARRED'
  | 'REVOKED'
  | 'SLASHED'
  | 'EXPIRED'
  | 'WITHDRAWN'
  | 'GENESIS_REMOVED'

// Block times: height h is at start + h * stepMs, unless overridden (ISO with up to 9 fractional digits)
export interface Clock {
  start: Iso
  stepMs: number
  overrides?: Record<number, Iso>
}

export interface Coin {
  denom: string
  amount: string
}

// One identifier row of an entry (vid_history); its times are the block times of the heights
export interface VidRowSpec {
  vid: string
  acquiredHeight: number
  replacedHeight: number | null
  transitionUntil: Iso | null
}

export interface ServiceSpec {
  id: Id
  corporationId: Id
  vids: VidRowSpec[]
  vsAccount: string | null
  msgTypes: string[]
  period: number | null
  spendLimit: Coin[]
  feeSpendLimit: Coin[]
  issued: number
  verified: number
}

export interface DepositSpec {
  tu: string
  fiatCost: string
  unrepaidSlash: string
  slashCount: number
  excluded: boolean
}

export interface CorporationSpec {
  id: Id
  policyAddress: string
  vsId: Id
  created: Iso
  language: string
  activeVersion: number
  acceptedNgfVersion: number
  sponsorCorporationId: Id | null
  deposit: DepositSpec | null
  governanceFramework: {
    version: number
    activeSince: Iso
    documents: { language: string; url: string; digestSri: string }[]
  } | null
}

// Ecosystem.vs_id moves: one row per holding, `untilHeight` null for the open one
export interface EcosystemSpec {
  id: Id
  vsId: Id
  created: Iso
  archived: boolean
  activeVersion: number
  vsHistory: { vsId: Id; fromHeight: number; untilHeight: number | null; transitionUntil: Iso | null }[]
  governanceFramework?: {
    version: number
    activeSince: Iso
    documents: { language: string; url: string; digestSri: string }[]
  } | null
  issued: number
  verified: number
}

export interface SchemaSpec {
  id: Id
  ecosystemId: Id
  created: Iso
  archived: boolean
  presentationMode: 'PRESENTATION_MODE_PUBLIC' | 'PRESENTATION_MODE_ON_REQUEST' | 'PRESENTATION_MODE_VERIFIABLE'
  credentialFormat:
    | 'CREDENTIAL_FORMAT_W3C_JSONLD'
    | 'CREDENTIAL_FORMAT_ANONCREDS'
    | 'CREDENTIAL_FORMAT_SD_JWT'
    | 'CREDENTIAL_FORMAT_MDOC'
  credentialAnchoring:
    | 'CREDENTIAL_ANCHORING_NO_DIGEST'
    | 'CREDENTIAL_ANCHORING_DIGEST'
    | 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'
  digestAlgorithm: 'sha384' | 'sha512'
  issuerOnboardingMode: string
  verifierOnboardingMode: string
  holderOnboardingMode: string
  jsonSchemaDigestSri: string
  // the stored json_schema; a schema that accepts any object when absent
  jsonSchema?: string
  // per ECS-EC, derived from the schema's json_schema digest; null for other schemas
  ecsKind: EcsKind | null
  verifierCredentialSchemaIds: Id[]
  issued: number
  verified: number
}

export interface AccreditationSpec {
  id: Id
  schemaId: Id
  role: AccreditationRole
  vsId: Id
  validatorAccreditationId: Id | null
  onboardingState: string
  effectiveFrom: Iso | null
  effectiveUntil: Iso | null
  // the derived flags at the block
  accreditationState: AccreditationStateName
  recognized: boolean
  excludedAbove: boolean
  // what the walk met first, and where: the ancestor entry and its owner
  excludedAboveKind?: 'PARTICIPATION' | 'CORPORATION'
  excludedAboveAt?: { id: Id; vsId: Id; schemaId: Id; role: AccreditationRole; corporationId: Id }
  renewalPending: boolean
  deleted: boolean
  // the block that ended the entry
  deletedHeight?: number | null
  endReason: string | null
  issued: number
  verified: number
}

export interface ParticipationSpec {
  vsId: Id
  schemaId: Id
  role: AccreditationRole
  tu: string
  fiatCost: string
  unrepaidSlash: string
  slashCount: number
  excluded: boolean
}

// Check Acceptance of (ecosystem, corporation) at the evaluated time
export interface AcceptanceSpec {
  ecosystemId: Id
  corporationId: Id
  outcome: 'accepted' | 'in_grace' | 'not_accepted'
  isController: boolean
  versionInForce: number
  acceptedVersion: number | null
  acceptanceDeadline: Iso | null
}

// One credential_issuance of List Digest Anchorings (kind ISSUANCE)
export interface AnchoringSpec {
  txHash: string
  height: number
  msgIndex: number
  exchangeId: string | null
  payerVsId: Id
  schemaId: Id
  digest: string
  issuerAccreditationId: Id | null
  issuerVsId: Id | null
  credentialValidUntil: Iso | null
  digestEntryId: Id | null
}

export interface DigestSpec {
  id: Id
  digest: string
  vsId: Id
  schemaId: Id
  createdHeight: number
  revoked: Iso | null
  // null: the Digest row has no expiry
  expires: Iso | null
  deleted: boolean
  deletedHeight: number | null
  endReason: 'EXPIRED' | 'GENESIS_REMOVED' | 'REVOKED' | null
}

export interface ProofSpec {
  // true: verified at the holder's re-evaluation with (verificationMethod, key); false: failed; null: not verifiable
  ok: boolean | null
  // the code of the failure when it failed: DID_DOCUMENT_NOT_FETCHED when its signer had no DID Document in force then
  error?: string | null
  verificationMethod: string | null
  key: string | null
  // every verification method the proofs used, when there are several; `verificationMethod` and `key` are the first
  keys?: KeyUseSpec[]
}

// A verification method a proof used, with its two dates
export interface KeyUseSpec {
  verificationMethod: string
  key: string
  expires?: Iso | null
  revoked?: Iso | null
}

export interface CredentialSpec {
  // canonical identity of the credential (JCS form); also the id used by `presentations[].credentialIds`
  key: string
  id: string | null
  container: 'W3C_VTC' | 'OTHER'
  issuerDid: string | null
  subjectId: string | null
  vtjscUrl: string | null
  validFrom: Iso | null
  validUntil: Iso | null
  claims: Record<string, unknown>
  // the credential as carried; built from the other members when absent
  document?: Record<string, unknown> | null
  // digestJCS under both algorithms; null for another container
  digests: { sha384: string; sha512: string } | null
  proof: ProofSpec
  // `validFrom` and `validUntil` are each absent or valid; true when absent
  datesValid?: boolean
  // the schema its VTJSC record named at the last fetch of the DID's material; the one its record names now when absent
  vtjscSchemaId?: string | null
  // for a record that no `vtjscs` lists: the schema, classification and checks 3 and 4 fixed at the re-evaluation
  unlisted?: UnlistedOutcome | null
}

export interface PresentationSpec {
  serviceId: string
  endpoint: string
  fetched: boolean
  // the block of the fetch in force and its time; the DID Document's block when absent, null when not fetched
  fetchedAtBlock?: number | null
  fetchedAtTime?: Iso | null
  signatureValid: boolean | null
  // the verification methods its proofs verified with, when signed; `{did}#k1` without dates when absent
  proofKeys?: KeyUseSpec[]
  error: FetchErrorCode | null
  credentialKeys: string[]
  // every credential id it carries, those disregarded included; the ids of `credentialKeys` when absent
  credentialIds?: (string | null)[]
  // the credentials it carries that are disregarded for a `validFrom` later than the time of the fetch
  notYetValid?: { id: string | null; validFrom: Iso; vtjscUrl?: string }[]
}

// The own evaluation of one DID in force at the block (IDX-VT-EVAL-12)
export interface EvaluationSpec {
  did: string
  didDocumentFetchedAtBlock: number | null
  didDocumentError: FetchErrorCode | null
  // verification methods the DID Document in force lists
  keys: string[]
  // methods the document holds outside `assertionMethod`
  otherKeys?: string[]
  // the dates of those that have one, by method id
  keyDates?: Record<string, { expires?: Iso | null; revoked?: Iso | null }>
  // service entries that are not LinkedVerifiablePresentation
  services: { id: string; type: string | string[]; serviceEndpoint: unknown }[]
  presentations: PresentationSpec[]
  credentials: CredentialSpec[]
}

// One VTJSC record by URL, as fetched
export interface VtjscRecordSpec {
  url: string
  resolves: boolean
  vprRef: string | null
  digestSri: string | null
  signerDid: string | null
  proof: ProofSpec
  // the schema its reference names when that schema existed at its fetch; derived from the reference when absent
  vprSchemaId?: string | null
  // per ecosystem id, the block of its first copy that met the listing condition; every block from 0 when absent and
  // the copy qualifies
  listedFrom?: Record<string, number>
}

export interface State {
  corporations: CorporationSpec[]
  services: ServiceSpec[]
  ecosystems: EcosystemSpec[]
  schemas: SchemaSpec[]
  accreditations: AccreditationSpec[]
  participations: ParticipationSpec[]
  ecosystemBars: { ecosystemId: Id; corporationId: Id }[]
  acceptances: AcceptanceSpec[]
  anchorings: AnchoringSpec[]
  digests: DigestSpec[]
  evaluations: EvaluationSpec[]
  vtjsc: VtjscRecordSpec[]
  // WL-ECS version in force at the block
  ecsWhitelist: string[]
  ecsWhitelistFromHeight: number
  historyComplete: boolean
  tuPeg: string
}

export interface EvalPoint {
  vprId: string
  height: number
  // block time of `height`; the evaluated time T
  time: Iso
  clock: Clock
  state: State
}

export interface EventSpec {
  module: string
  type: string
  txHash: string | null
  attrs: Record<string, string>
  // the entries and corporations its items route to
  vsIds?: string[]
  corporationIds?: string[]
}

// What happened at the block: the entities the GENESIS items name by entity type (a genesis block only), events in
// processing order, DIDs whose material was fetched
export interface BlockInput {
  genesis?: {
    entityType: string
    vsIds: string[]
    corporationIds: string[]
    ecosystemIds: string[]
    digests: string[]
  }[]
  events: EventSpec[]
  fetches: string[]
}

export interface Snapshot extends BlockInput {
  height: number
  state: State
}

export interface Timeline {
  vprId: string
  clock: Clock
  // initial_height of the first segment; blocks before it are not indexed
  firstHeight: number
  // last processed block
  head: number
  snapshots: Snapshot[]
  genesisTime?: Iso
}

export interface Outcome {
  status: number
  body: any
}

export interface CredentialsOfResult {
  id: string | null
  presentedBy?: string
  schemaId: string | null
  trusted: boolean | null
  failure?: { code: string }
}

export interface ResolvedNames {
  service_name: string | null
  controller_name: string | null
  controller_kind: 'ORGANIZATION' | 'PERSONA' | null
  trusted: boolean | null
}

export interface Selector {
  dids?: string[]
  corporationId?: string
  vsAccounts?: string[]
  schemaIds?: string[]
  includeIssuers?: boolean
}

export interface Pair {
  did: string
  vsId: Id
}

export type ChannelName =
  | 'trust'
  | 'identifiers'
  | 'credentials'
  | 'corporation'
  | 'accreditations'
  | 'ecosystems'
  | 'presentations'
  | 'services'
  | 'statistics'
  | 'service'

export interface SubscriptionSpec extends Selector {
  channels: Partial<Record<ChannelName, true | { includeDepositChanges?: boolean }>>
}

export interface Seams {
  // Resolve over the pure evaluator: `body` is the request body of Resolve, the point is the response block
  evaluate(point: EvalPoint, body: Record<string, unknown>): Promise<Outcome>
  // The library function TRQP calls (credential results of d for vsId, no optional sections)
  credentialsOf(point: EvalPoint, did: string, vsId: string): Promise<CredentialsOfResult[]>
  // Resolved Names of an entry at the point (null object when the entry has no names)
  resolvedNames(point: EvalPoint, vsId: string): Promise<ResolvedNames | null>
  // (DID, entry) pairs of the selector: `prev` is the block before (null for a snapshot such as List Indexed DIDs)
  selectPairs(prev: EvalPoint | null, cur: EvalPoint, selector: Selector): Promise<Pair[]>
  // Envelopes of block `cur` after the selection and the channel filter of the subscription, in stream order
  changesAt(prev: EvalPoint, cur: EvalPoint, block: BlockInput, sub: SubscriptionSpec): Promise<any[]>
  // The real API over a seeded database; every call is a new database named after `tag`
  startWorldApi(timeline: Timeline, tag: string): Promise<Api>
  // Processes one more block over a running world API: `snapshot.height` is the next height; the API serves it
  // as soon as this resolves (the cache of derived values must not outlive an input change)
  advance(api: Api, snapshot: Snapshot): Promise<void>
  // The `q` normaliser (A15): words of the normalised string
  normaliseWords(s: string): string[]
  matchesQuery(q: string, names: { service: string | null; controller: string | null }, vid: string): boolean
}

const WHERE: Record<keyof Seams, string> = {
  evaluate: 'evaluate',
  credentialsOf: 'credentialsOf',
  resolvedNames: 'resolvedNames',
  selectPairs: 'selectPairs',
  changesAt: 'changesAt',
  startWorldApi: 'startWorldApi',
  advance: 'advance',
  normaliseWords: 'normaliseWords',
  matchesQuery: 'matchesQuery',
}

function load(name: string): unknown {
  let mod: Record<string, unknown>
  try {
    mod = require('../../helper/m8_seams')
  } catch (error) {
    throw new Error(`not implemented yet: ${name} (helper/m8_seams: ${(error as Error).message.split('\n')[0]})`)
  }
  if (typeof mod[name] === 'undefined') throw new Error(`not implemented yet: ${name} (no export in helper/m8_seams)`)
  return mod[name]
}

const cache = new Map<string, unknown>()
export const seams: Seams = new Proxy({} as Seams, {
  get(_t, prop: string) {
    const name = WHERE[prop as keyof Seams]
    if (!name) throw new Error(`unknown seam ${prop}`)
    return (...args: unknown[]) => {
      try {
        let fn = cache.get(name)
        if (!fn) {
          fn = load(name)
          cache.set(name, fn)
        }
        return (fn as (...a: unknown[]) => unknown)(...args)
      } catch (error) {
        return Promise.reject(error)
      }
    }
  },
})

export const evaluate: Seams['evaluate'] = (...a) => seams.evaluate(...a)
export const credentialsOf: Seams['credentialsOf'] = (...a) => seams.credentialsOf(...a)
export const resolvedNames: Seams['resolvedNames'] = (...a) => seams.resolvedNames(...a)
export const selectPairs: Seams['selectPairs'] = (...a) => seams.selectPairs(...a)
export const changesAt: Seams['changesAt'] = (...a) => seams.changesAt(...a)
export const startWorldApi: Seams['startWorldApi'] = (...a) => seams.startWorldApi(...a)
export const advance: Seams['advance'] = (...a) => seams.advance(...a)
export const normaliseWords: Seams['normaliseWords'] = (...a) => seams.normaliseWords(...a)
export const matchesQuery: Seams['matchesQuery'] = (...a) => seams.matchesQuery(...a)

// Tests that need the U0b did:web test server and a live chain scenario run only when this is set
export const LIVE_KIT = Boolean(process.env.IDX5_M8_TESTSERVER)
