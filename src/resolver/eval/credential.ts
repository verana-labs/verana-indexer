// The checks of one credential for one presenting pair, in the order of the check table. Every check is evaluated on its
// own, whatever check fails first (the names rule needs it); the reported failure is the first one that fails. The check
// of the issuer's trust is derived by the evaluator.

import { windowEndOf } from '../../modules/vs/vid_history'
import type { CheckOutcome, UnlistedOutcome } from '../material/evaluate'
import type { CheckId, CheckRow, CheckTable, InputId } from './check_table'
import { conformsApart } from './conformance_thread'
import type { EvalCx } from './context'
import { aboveExclusion, type Exclusion, participationExclusions } from './exclusion'
import { anchoredRule, chooseEntry, type EntryMatch, groupByEntry, type RowMatch } from './matching'
import type {
  AccreditationRow,
  AnchoringRow,
  CredentialRow,
  DidMaterial,
  DigestRow,
  EcsKind,
  Failure,
  FailureCode,
  IdentifierRow,
  MatchRole,
  Ns,
  PairRef,
  ProofOutcome,
  SchemaRow,
  VtjscRow,
} from './types'
import { clampOrNull, compareIds, earliest, endedAt, keysEnd, latest, usedKeys } from './util'

export const OPEN_MODE = 'ISSUER_ONBOARDING_MODE_OPEN'
export const HOLDER_PROCESS_MODE = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
export const PUBLIC_MODE = 'PRESENTATION_MODE_PUBLIC'
export const REVOCABLE = 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'

export interface Check {
  pass: boolean
  code?: FailureCode
  rule?: string
  // the credential is not trusted and not untrusted: ANCHORING_UNKNOWN
  unknown?: boolean
}

const ok: Check = { pass: true }
const bad = (code: FailureCode, rule: string, unknown = false): Check => ({ pass: false, code, rule, unknown })

// An own part that passes and ends at `atTime`
export interface OwnEnd {
  atTime: Ns
  rule: string
  code: FailureCode
}

export interface IssuerInfo {
  did: string | null
  vsId: string | null
  corporationId: string | null
  role: MatchRole | null
  transitionUntil: Ns | null
}

export interface SubjectInfo {
  did: string | null
  vsId: string | null
  corporationId: string | null
  role: MatchRole | null
  transitionUntil: Ns | null
}

export interface CredLocal {
  cred: CredentialRow
  presenter: PairRef
  // the checks in table order
  checks: Check[]
  order: CheckId[]
  // the first failing check
  failedAt: CheckId | null
  failure: Failure | null
  unknown: boolean
  passes: boolean
  notChecked: boolean
  schema: SchemaRow | null
  ecsKind: EcsKind | null
  counted: boolean
  selfIssued: boolean
  // check 11 does not apply
  exempt: boolean
  issuer: IssuerInfo
  // every entry the issuer DID matches under the rule of the credential
  issuerEntries: Set<string>
  subject: SubjectInfo
  // how the subject matches the presenting entry, when it does
  subjectToPresenter: { role: MatchRole; transitionUntil: Ns | null } | null
  anchoring: AnchoringRow | null
  duplicates: number
  digestRow: DigestRow | null
  digest: string | null
  issuerAccreditationId: string | null
  holderAccreditationId: string | null
  exclusions: Exclusion[]
  expiresAt: Ns | null
  // the checks of the names rule pass
  namesPass: boolean
  ownFailure: Failure | null
  ownEnds: OwnEnd[]
  ownNamed: boolean
}

// Every verification method a proof used is still listed in the DID Document in force (same `id` and `digestSri`), and
// its key has not ended at T
function keyHolds(material: DidMaterial | null, proof: ProofOutcome, at: Ns): boolean {
  const used = usedKeys(proof)
  if (!material || used.length === 0 || endedAt(keysEnd(used), at)) return false
  return used.every((u) => material.keys.some((k) => k.id === u.verificationMethod && k.digestSri === u.digestSri))
}

// A proof that failed when it was verified keeps the code of that failure until it is verified again
function failedProof(p: ProofOutcome | undefined, code: FailureCode, rule: string): Check {
  if (p?.error === 'DID_METHOD_NOT_ALLOWED') return bad('DID_METHOD_NOT_ALLOWED', 'VT-SIG-1')
  return bad(p?.error === 'DID_DOCUMENT_NOT_FETCHED' ? 'DID_DOCUMENT_NOT_FETCHED' : code, rule)
}

const docInForce = (m: DidMaterial | null): m is DidMaterial => m !== null && m.didDocumentFetchedAtBlock !== null

interface SignerMatch {
  matches: boolean
  // FORMER window the match relies on
  transitionUntil: Ns | null
  // the end of the window of a FORMER match that closed at or before T, when nothing else matches
  closedUntil: Ns | null
}

// The VTJSC signer against the ecosystem of the schema at T (check 4)
async function signerMatchesEcosystem(cx: EvalCx, signer: string, ecosystemId: string): Promise<SignerMatch> {
  const eco = await cx.ecosystem(ecosystemId)
  if (!eco) return { matches: false, transitionUntil: null, closedUntil: null }
  const entries = await cx.entriesOf(signer)
  const direct = entries.find((e) => e.vsId === eco.vsId)
  if (direct) {
    return {
      matches: true,
      transitionUntil: direct.role === 'FORMER' ? direct.transitionUntil : null,
      closedUntil: null,
    }
  }
  const rows = await cx.rows(signer)
  const dates: Ns[] = []
  const closed: Ns[] = []
  const closedAt = (until: Ns | null): boolean => until !== null && cx.time >= until
  for (const r of rows) {
    if (r.vsId === eco.vsId && r.acquiredAt <= cx.time && r.replacedAt !== null && closedAt(windowEndOf(r))) {
      closed.push(windowEndOf(r) as Ns)
    }
  }
  for (const move of eco.moves) {
    const end = move.transitionUntil ?? move.until
    const held = rows.some(
      (r) =>
        r.vsId === move.formerVsId &&
        r.acquiredHeight <= move.untilHeight &&
        (r.replacedHeight === null || r.replacedHeight > move.untilHeight)
    )
    if (!held) continue
    if (closedAt(end)) closed.push(end)
    else dates.push(end)
  }
  return {
    matches: dates.length > 0,
    transitionUntil: latest(dates),
    closedUntil: dates.length > 0 ? null : latest(closed),
  }
}

// The exclusions of a HOLDER entry: its participation, its corporation, and what is above it
async function holderExclusionsOf(cx: EvalCx, h: AccreditationRow): Promise<Exclusion[]> {
  const entry = await cx.entry(h.vsId)
  if (!entry) return []
  const out = await participationExclusions(cx, 'HOLDER', h.vsId, entry.corporationId, h.schemaId, 'HOLDER', h.id)
  if (h.excludedAbove) out.push(aboveExclusion('HOLDER', h, entry.corporationId))
  return out
}

// The latest end of a window, among the rows that `matched` accepts, that closed at or before T
function closedWindow(rows: IdentifierRow[], at: Ns, matched: (r: IdentifierRow) => boolean): Ns | null {
  return latest(
    rows
      .filter((r) => matched(r) && r.acquiredAt <= at && r.replacedAt !== null && at >= (windowEndOf(r) as Ns))
      .map((r) => windowEndOf(r) as Ns)
  )
}

// Each part of a result that relies on a match gives the past date of a closed window only when no match its check
// accepts takes its place at T (IDX-VT-EVAL-10); one helper per part

// The issuer DID (check 2) matches no entry at T
const issuerClosedDate = (rows: IdentifierRow[], at: Ns, issuerLookup: RowMatch[]): Ns | null =>
  issuerLookup.length === 0 ? closedWindow(rows, at, () => true) : null

// The subject or the presenter (check 1) matches no row of the presenting entry the check accepts
const subjectClosedDate = (rows: IdentifierRow[], at: Ns, presenterVsId: string, accepted: boolean): Ns | null =>
  accepted ? null : closedWindow(rows, at, (r) => r.vsId === presenterVsId)

// No anchoring is kept (check 7), though one of the digest was paid by an entry the issuer DID matched when it was made,
// through rows whose window has closed
function anchoringClosedDate(
  rows: IdentifierRow[],
  at: Ns,
  anchorings: AnchoringRow[],
  schemaId: string,
  kept: boolean
): Ns | null {
  if (kept) return null
  const ends = anchorings
    .filter((a) => a.schemaId === schemaId)
    .map((a) =>
      closedWindow(
        rows,
        at,
        (r) => r.vsId === a.payerVsId && r.acquiredAt <= a.time && (r.replacedAt === null || a.time < r.replacedAt)
      )
    )
    .filter((e): e is Ns => e !== null)
  return latest(ends)
}

interface Kept {
  anchoring: AnchoringRow
  duplicates: number
}

// Anchorings of the digest kept for the credential: payer entry matched by the issuer DID under the anchored rule
async function keepAnchorings(
  cx: EvalCx,
  digest: string,
  schemaId: string,
  issuerLookup: RowMatch[]
): Promise<Kept | null> {
  const kept: AnchoringRow[] = []
  for (const a of await cx.anchorings(digest)) {
    if (a.schemaId !== schemaId) continue
    const matched = anchoredRule(issuerLookup, a.time).some((m) => m.row.vsId === a.payerVsId)
    if (matched) kept.push(a)
  }
  if (!kept.length) return null
  const first = kept[0]
  return { anchoring: first, duplicates: kept.slice(1).filter((k) => k.payerVsId === first.payerVsId).length }
}

const entryInfo = (e: EntryMatch | null | undefined): Omit<SubjectInfo, 'did'> =>
  e
    ? {
        vsId: e.vsId,
        corporationId: e.corporationId,
        role: e.role,
        transitionUntil: e.role === 'FORMER' ? e.transitionUntil : null,
      }
    : { vsId: null, corporationId: null, role: null, transitionUntil: null }

// What the schema a credential is read under gives: the matches, the kept anchoring and the entries it names
interface SchemaView {
  schema: SchemaRow | null
  digest: string | null
  kept: Kept | null
  anchoring: AnchoringRow | null
  issuerEntries: EntryMatch[]
  subjectEntries: EntryMatch[]
  issuerEntry: EntryMatch | null
  subjectToEntry: EntryMatch | null
  digestRow: DigestRow | null
  issuerAcc: AccreditationRow | null
  // the HOLDER entries that pass check 9, by id, and the ends of those that passed it until then
  passing: AccreditationRow[]
  ended: Ns[]
}

// What does not depend on the schema
interface Base {
  cred: CredentialRow
  presenter: PairRef
  w3c: boolean
  issuerLookup: RowMatch[]
  subjectLookup: RowMatch[]
  presenterEntry: EntryMatch | null
  // the presenting DID matches the presenting entry at T
  presenterMatches: boolean
  issuerMaterial: DidMaterial | null
}

// Everything the checks read, gathered once; every check is a function of it
interface Facts extends Base, SchemaView {
  record: VtjscRow | null
  // checks 3 and 4, classification and schema fixed for a record that no `vtjscs` lists
  stored: UnlistedOutcome | null
  ecsKind: EcsKind | null
  public: boolean
  jsonSchema: string | null
  signerMatch: SignerMatch | null
  signerMaterial: DidMaterial | null
  conformant: boolean
  whitelisted: boolean
  holder: AccreditationRow | null
  exclusions: Exclusion[]
  dates: (Ns | null)[]
}

// A `vtjscs` has listed the record from a block at or before the height, whatever its copy in force names
export const listedAt = (listedFrom: Record<string, number>, height: number): boolean =>
  Object.values(listedFrom).some((from) => from <= height)

// The schema the record names for the credential: the one its copy in force names, when it is the one stored with the
// credential, and its `digestSRI` is that of the schema's `json_schema`
async function namedSchema(cx: EvalCx, cred: CredentialRow, record: VtjscRow | null): Promise<SchemaRow | null> {
  const id = record?.vprSchemaId ?? null
  if (record === null || id === null || id !== cred.vtjscSchemaId) return null
  const found = await cx.schema(id)
  return found !== null && record.digestSri === found.jsonSchemaDigestSri ? found : null
}

const storedSchema = async (cx: EvalCx, stored: UnlistedOutcome): Promise<SchemaRow | null> =>
  stored.schemaId === null ? null : cx.schema(stored.schemaId)

async function viewOf(cx: EvalCx, base: Base, schema: SchemaRow | null): Promise<SchemaView> {
  const T = cx.time
  const { cred, presenter, issuerLookup, subjectLookup } = base

  // the kept anchoring
  const digest = schema && cred.digests ? cred.digests[schema.digestAlgorithm] : null
  const kept = schema && digest !== null ? await keepAnchorings(cx, digest, schema.id, issuerLookup) : null
  const anchoring = kept?.anchoring ?? null
  const t = anchoring ? anchoring.time : null

  // matches of the issuer and the subject: the anchored rule with t, else the lookup at T
  const issuerEntries = groupByEntry(t === null ? issuerLookup : anchoredRule(issuerLookup, t))
  const subjectEntries = groupByEntry(t === null ? subjectLookup : anchoredRule(subjectLookup, t))
  const issuerEntry = anchoring
    ? (issuerEntries.find((e) => e.vsId === anchoring.payerVsId) ?? null)
    : chooseEntry(issuerEntries)
  const subjectToEntry = subjectEntries.find((e) => e.vsId === presenter.vsId) ?? null

  // the digest the kept anchoring relied on
  let digestRow: DigestRow | null = null
  if (schema && anchoring && schema.credentialAnchoring === REVOCABLE) {
    digestRow = anchoring.digestEntryId === null ? null : await cx.digestRow(anchoring.digestEntryId)
  }

  // the ISSUER entry the anchoring names
  let issuerAcc: AccreditationRow | null = null
  if (schema && anchoring && anchoring.issuerAccreditationId !== null) {
    issuerAcc = await cx.accreditation(anchoring.issuerAccreditationId)
  }

  // the HOLDER entries: live and within their window at T, effective at t, validated by the anchoring's ISSUER entry
  const passing: AccreditationRow[] = []
  const ended: Ns[] = []
  if (
    schema?.holderOnboardingMode === HOLDER_PROCESS_MODE &&
    anchoring &&
    cred.subjectId !== null &&
    anchoring.issuerAccreditationId !== null &&
    subjectEntries.length > 0
  ) {
    const ids = subjectEntries.map((e) => e.vsId)
    for (const h of await cx.accreditationsOf(ids, schema.id, 'HOLDER')) {
      if (h.validatorAccreditationId !== anchoring.issuerAccreditationId) continue
      const from = h.effectiveFrom
      if (from === null || from > anchoring.time) continue
      if (h.effectiveUntil !== null && anchoring.time >= h.effectiveUntil) continue
      const end = earliest([h.effectiveUntil, h.deleted ? (h.deletedAt ?? null) : null])
      if (h.deleted !== true && (h.effectiveUntil === null || h.effectiveUntil > T)) passing.push(h)
      else if (end !== null && end <= T && anchoring.time < end) ended.push(end)
    }
    passing.sort((a, b) => compareIds(a.id, b.id))
  }

  return {
    schema,
    digest,
    kept,
    anchoring,
    issuerEntries,
    subjectEntries,
    issuerEntry,
    subjectToEntry,
    digestRow,
    issuerAcc,
    passing,
    ended,
  }
}

// Check 3: the kept result, else the check is made now
async function conformsTo(cx: EvalCx, cred: CredentialRow, jsonSchema: string | null): Promise<boolean> {
  if (jsonSchema === null || cred.document === null) return false
  const kept = await cx.reader.conformance(cred.key, jsonSchema)
  return kept ?? (await conformsApart(jsonSchema, cred.document, cred.key)).ok
}

async function gather(cx: EvalCx, cred: CredentialRow, presenter: PairRef): Promise<Facts> {
  const T = cx.time
  const issuerLookup = cred.issuerDid === null ? [] : await cx.lookupOf(cred.issuerDid)
  const subjectLookup = cred.subjectId === null ? [] : await cx.lookupOf(cred.subjectId)
  const presenterEntry = groupByEntry(await cx.lookupOf(presenter.did)).find((e) => e.vsId === presenter.vsId) ?? null

  // the record and the schema it names for the credential at H
  const record: VtjscRow | null = cred.vtjscUrl ? await cx.vtjsc(cred.vtjscUrl) : null
  const stored = cred.unlisted !== null && !listedAt(record?.listedFrom ?? {}, cx.ctx.height) ? cred.unlisted : null
  const schema = stored ? await storedSchema(cx, stored) : await namedSchema(cx, cred, record)
  const ecsKind = stored ? (stored.ecsKind as EcsKind | null) : (schema?.ecsKind ?? null)
  const jsonSchema = schema && !stored ? await cx.jsonSchema(schema.id) : null

  const base: Base = {
    cred,
    presenter,
    w3c: cred.container === 'W3C_VTC',
    issuerLookup,
    subjectLookup,
    presenterEntry,
    presenterMatches: presenterEntry !== null,
    issuerMaterial: cred.issuerDid === null ? null : await cx.material(cred.issuerDid),
  }
  const view = await viewOf(cx, base, schema)
  const { anchoring, digest, issuerEntry, subjectToEntry, issuerAcc } = view

  const dates: (Ns | null)[] = [clampOrNull(cred.validUntil)]
  if (subjectToEntry?.role === 'FORMER') dates.push(subjectToEntry.transitionUntil)
  if (presenterEntry?.role === 'FORMER') dates.push(presenterEntry.transitionUntil)
  if (issuerEntry?.role === 'FORMER') dates.push(issuerEntry.transitionUntil)
  // a match relied on that ended when its window closed keeps the date of that window
  if (cred.issuerDid !== null) {
    const rows = await cx.rows(cred.issuerDid)
    dates.push(issuerClosedDate(rows, T, issuerLookup))
    if (schema && digest !== null)
      dates.push(anchoringClosedDate(rows, T, await cx.anchorings(digest), schema.id, anchoring !== null))
  }
  if (cred.subjectId !== null) {
    dates.push(subjectClosedDate(await cx.rows(cred.subjectId), T, presenter.vsId, subjectToEntry !== null))
  }
  dates.push(subjectClosedDate(await cx.rows(presenter.did), T, presenter.vsId, base.presenterMatches))
  if (view.digestRow?.expires != null) dates.push(view.digestRow.expires)

  // the VTJSC signer and its DID Document
  let signerMatch: SignerMatch | null = null
  let signerMaterial: DidMaterial | null = null
  if (schema && record?.signerDid) {
    const sm = await signerMatchesEcosystem(cx, record.signerDid, schema.ecosystemId)
    if (sm.matches) {
      signerMatch = sm
      dates.push(sm.transitionUntil)
      signerMaterial = await cx.material(record.signerDid)
    } else dates.push(sm.closedUntil)
  }

  // the keys the proofs of the credential and of its VTJSC verified with
  if (cred.proof.ok === true) dates.push(keysEnd(usedKeys(cred.proof)))
  if (stored) dates.push(keysEnd(stored.vtjscKeys ?? []))
  else if (schema && record?.proof.ok === true) dates.push(keysEnd(usedKeys(record.proof)))

  // the Ecosystem of an essential schema is in the whitelist (by id, so a rotation of its DID does not matter)
  const ecosystemId = stored ? stored.ecosystemId : (schema?.ecosystemId ?? null)
  const whitelisted = ecsKind === null || (ecosystemId !== null && cx.ctx.ecsWhitelist.includes(ecosystemId))

  // the HOLDER entry: the lowest id among those check 10 does not exclude, else the lowest id
  let holder: AccreditationRow | null = null
  let holderExclusions: Exclusion[] = []
  if (schema?.holderOnboardingMode === HOLDER_PROCESS_MODE) {
    const judged = await Promise.all(view.passing.map(async (h) => ({ h, found: await holderExclusionsOf(cx, h) })))
    const clear = judged.filter((j) => j.found.length === 0)
    const chosen = clear[0] ?? judged[0]
    if (chosen) {
      holder = chosen.h
      holderExclusions = chosen.found
    }
    // the entries check 10 does not exclude give the date; when none passes, the end of one that passed until then
    if (clear.length > 0) {
      if (clear.every((j) => j.h.effectiveUntil !== null)) {
        dates.push(latest(clear.map((j) => j.h.effectiveUntil as Ns)))
      }
    } else if (judged.length === 0) dates.push(latest(view.ended))
  }

  // exclusions, read at H
  const exclusions: Exclusion[] = []
  const issuerVsId = anchoring?.payerVsId ?? issuerEntry?.vsId ?? null
  const issuerCorp = issuerEntry?.corporationId ?? null
  if (issuerVsId !== null && issuerCorp !== null) {
    exclusions.push(
      ...(await participationExclusions(
        cx,
        'ISSUER',
        issuerVsId,
        issuerCorp,
        schema?.id ?? null,
        'ISSUER',
        anchoring?.issuerAccreditationId ?? null
      ))
    )
  }
  if (issuerAcc?.excludedAbove && issuerCorp !== null)
    exclusions.push(aboveExclusion('VALIDATOR', issuerAcc, issuerCorp))
  exclusions.push(...holderExclusions)

  return {
    ...base,
    ...view,
    record,
    stored,
    ecsKind,
    public: stored ? stored.public : schema?.presentationMode === PUBLIC_MODE,
    jsonSchema,
    signerMatch,
    signerMaterial,
    conformant: await conformsTo(cx, cred, jsonSchema),
    whitelisted,
    holder,
    exclusions,
    dates,
  }
}

// The facts of the own parts: the schema stored with the credential, whatever the VTJSC record is at H, and no exclusion
async function ownFacts(cx: EvalCx, f: Facts): Promise<Facts> {
  const id = f.cred.vtjscSchemaId
  const schema = id === null ? null : await cx.schema(id)
  const same = schema !== null && schema.id === f.schema?.id
  const view = same ? f : await viewOf(cx, f, schema)
  const jsonSchema = same && f.jsonSchema !== null ? f.jsonSchema : schema ? await cx.jsonSchema(schema.id) : null
  return {
    ...f,
    ...view,
    stored: null,
    public: schema?.presentationMode === PUBLIC_MODE,
    jsonSchema,
    conformant: same && f.jsonSchema !== null ? f.conformant : await conformsTo(cx, f.cred, jsonSchema),
    holder: view.passing[0] ?? null,
    exclusions: [],
  }
}

const present: Record<InputId, (f: Facts) => boolean> = {
  subjectMatch: (f) => f.cred.subjectId !== null && f.subjectToEntry !== null && f.presenterMatches,
  issuerMatch: (f) => f.issuerLookup.length > 0,
  issuerDocument: (f) => docInForce(f.issuerMaterial),
  schemaRecord: (f) => f.schema !== null,
  schemaJson: (f) => f.jsonSchema !== null,
  document: (f) => f.cred.document !== null,
  vtjscRecord: (f) => f.record !== null,
  vtjscSignerMatch: (f) => f.signerMatch !== null,
  vtjscDocument: (f) => docInForce(f.signerMaterial),
  anchoring: (f) => f.anchoring !== null,
}

// What each check tests once its inputs are there
const tests: Record<CheckId, (f: Facts, cx: EvalCx) => Check> = {
  subject: () => ok,
  issuerProof: (f, cx) =>
    f.cred.proof.ok !== true || !keyHolds(f.issuerMaterial, f.cred.proof, cx.time)
      ? failedProof(f.cred.proof, 'SIGNATURE_INVALID', 'TR-2')
      : ok,
  schema: (f) => (!f.public ? bad('SCHEMA_NOT_PUBLIC', 'VT-CRED-W3C-LINKED-VP') : ok),
  conformance: (f) => (f.conformant ? ok : bad('CREDENTIAL_NOT_CONFORMANT', 'TR-3')),
  vtjscSigner: (f, cx) =>
    f.record?.proof.ok !== true || !keyHolds(f.signerMaterial, f.record.proof, cx.time)
      ? failedProof(f.record?.proof, 'VTJSC_SIGNATURE_INVALID', 'TR-3')
      : ok,
  whitelist: (f) => (f.whitelisted ? ok : bad('ECOSYSTEM_NOT_WHITELISTED', 'TR-7')),
  validity: (f, cx) => {
    if (!f.cred.datesValid) return bad('CREDENTIAL_DATE_INVALID', 'TR-2')
    const T = cx.time
    const until = f.cred.validUntil
    if (until !== null && (until < T || (until === T && !f.cred.validUntilRest)))
      return bad('CREDENTIAL_EXPIRED', 'TR-2')
    return ok
  },
  anchoring: (f, cx) => {
    const schema = f.schema as SchemaRow
    if (schema.credentialAnchoring !== REVOCABLE) return ok
    const row = f.digestRow
    if (!row) return bad('NOT_ANCHORED', 'TR-4')
    if (row.revoked !== null) return bad('DIGEST_REVOKED', 'TR-4')
    if (row.deleted || (row.expires !== null && row.expires <= cx.time)) return bad('DIGEST_EXPIRED', 'TR-4')
    return ok
  },
  issuerAuth: (f) => {
    const schema = f.schema as SchemaRow
    const anchoring = f.anchoring as AnchoringRow
    if (anchoring.issuerAccreditationId !== null) {
      const a = f.issuerAcc
      const valid = a !== null && a.role === 'ISSUER' && a.vsId === anchoring.payerVsId && a.schemaId === schema.id
      return valid ? ok : bad('ISSUER_NOT_AUTHORIZED', 'TR-5')
    }
    if (anchoring.issuerVsId !== null && schema.issuerOnboardingMode === OPEN_MODE) return ok
    return bad('ISSUER_NOT_AUTHORIZED', 'TR-5')
  },
  holder: (f) =>
    f.schema?.holderOnboardingMode === HOLDER_PROCESS_MODE && f.holder === null
      ? bad('HOLDER_NOT_RECOGNIZED', 'TR-9')
      : ok,
  exclusion: () => ok,
}

// A proof that failed when it was verified is not tested against the signer's DID Document at H
const proofStoredFailed: Partial<Record<InputId, (f: Facts) => boolean>> = {
  issuerDocument: (f) => f.cred.proof.ok === false,
  vtjscDocument: (f) => f.record?.proof.ok === false,
}

// Checks 3 and 4 of a record that no `vtjscs` lists are those stored at the re-evaluation of the DID
const storedCheck = (f: Facts, id: CheckId): CheckOutcome | null =>
  f.stored === null ? null : id === 'schema' || id === 'conformance' || id === 'vtjscSigner' ? f.stored[id] : null

function runCheck(row: CheckRow, table: CheckTable, f: Facts, cx: EvalCx): Check {
  const fixed = storedCheck(f, row.id)
  if (fixed) {
    if (fixed.code !== null) return bad(fixed.code as FailureCode, fixed.rule as string, fixed.unknown)
    // the end of a key is no part of the stored outcome
    const over = row.id === 'vtjscSigner' && endedAt(keysEnd(f.stored?.vtjscKeys ?? []), cx.time)
    return over ? bad('VTJSC_SIGNATURE_INVALID', 'TR-3') : ok
  }
  for (const n of row.needs) {
    if (present[n.input](f) || proofStoredFailed[n.input]?.(f)) continue
    if (n.unknownCode && !cx.ctx.historyComplete) return bad(n.unknownCode, n.rule, true)
    return bad(n.code, n.rule)
  }
  const own = tests[row.id](f, cx)
  if (!own.pass) return own
  const hit = f.exclusions.filter((e) => table.exclusionAt[e.position] === row.id)
  if (hit.length === 0) return ok
  return bad('EXCLUDED', hit.every((e) => e.position === 'HOLDER' && !e.above) ? 'TR-9' : 'TR-12')
}

// the parts of these checks are all other parts; the exclusions of check 10 are too
const OTHER_CHECKS: ReadonlySet<CheckId> = new Set<CheckId>(['vtjscSigner', 'whitelist', 'exclusion'])

const passesNames = (row: CheckRow, c: Check): boolean =>
  c.pass || (c.code !== undefined && row.namesAlso?.includes(c.code) === true)

const failureOf = (c: Check | undefined): Failure | null =>
  c && !c.pass ? { rule: c.rule as string, code: c.code as FailureCode } : null

// The own result (IDX-VT-EVAL-14): every own part tested under the own schema, whatever failed first
async function ownResult(cx: EvalCx, f: Facts): Promise<Pick<CredLocal, 'ownFailure' | 'ownEnds' | 'ownNamed'>> {
  const own = await ownFacts(cx, f)
  const rows = cx.table.rows.filter((r) => !OTHER_CHECKS.has(r.id))
  // check 2 has the stored outcome of the proof as its own part; the matching and the keys are other parts
  const proof = f.cred.proof.ok === true ? ok : failedProof(f.cred.proof, 'SIGNATURE_INVALID', 'TR-2')
  const results = new Map<CheckId, Check>(
    rows.map((r) => [r.id, r.id === 'issuerProof' ? proof : runCheck(r, cx.table, own, cx)])
  )
  const passes = (id: CheckId): boolean => results.get(id)?.pass === true

  // in the order of the checks
  const ownEnds: OwnEnd[] = []
  const end = (id: CheckId, atTime: Ns | null, rule: string, code: FailureCode) => {
    if (atTime !== null && passes(id)) ownEnds.push({ atTime, rule, code })
  }
  const formers = [own.subjectToEntry, own.presenterEntry].map((e) => (e?.role === 'FORMER' ? e.transitionUntil : null))
  end('subject', earliest(formers), 'VT-CRED-W3C-LINKED-VP', 'SUBJECT_MISMATCH')
  end('validity', clampOrNull(f.cred.validUntil), 'TR-2', 'CREDENTIAL_EXPIRED')
  end('anchoring', own.digestRow?.expires ?? null, 'TR-4', 'DIGEST_EXPIRED')
  const open = own.passing.some((h) => h.effectiveUntil === null)
  const holderEnd = open ? null : latest(own.passing.map((h) => h.effectiveUntil as Ns))
  end('holder', holderEnd, 'TR-9', 'HOLDER_NOT_RECOGNIZED')

  return {
    ownFailure: failureOf(rows.map((r) => results.get(r.id) as Check).find((c) => !c.pass)),
    ownEnds,
    ownNamed: rows.every((r) => !r.names || passesNames(r, results.get(r.id) as Check)),
  }
}

// `presentedUntil`: the end of the keys of the Linked VPs that carry the credential
export async function evalCredential(
  cx: EvalCx,
  cred: CredentialRow,
  presenter: PairRef,
  presentedUntil: Ns | null = null
): Promise<CredLocal> {
  const f = await gather(cx, cred, presenter)
  const { schema, anchoring, w3c } = f
  const issuerEntry = f.issuerEntry
  const subjectChosen = f.subjectToEntry ?? chooseEntry(f.subjectEntries)
  const selfIssued = f.issuerEntries.some((e) => f.subjectEntries.some((s) => s.vsId === e.vsId))
  const issuer: IssuerInfo = { did: cred.issuerDid, ...entryInfo(issuerEntry) }
  const subject: SubjectInfo = { did: cred.subjectId, ...entryInfo(subjectChosen) }

  const rows = cx.table.rows
  const results = new Map<CheckId, Check>(rows.map((r) => [r.id, runCheck(r, cx.table, f, cx)]))
  const checks = rows.map((r) => results.get(r.id) as Check)
  const notChecked = !w3c
  const firstBad = checks.findIndex((c) => !c.pass)
  const failing = notChecked
    ? bad('SCHEMA_NOT_PUBLIC', 'VT-CRED-W3C-LINKED-VP')
    : firstBad < 0
      ? null
      : checks[firstBad]
  const failure: Failure | null = failing ? { rule: failing.rule as string, code: failing.code as FailureCode } : null

  const ecsKind = f.ecsKind
  const counted =
    w3c &&
    results.get('subject')?.pass === true &&
    schema !== null &&
    f.public &&
    (ecsKind === 'SERVICE' || ecsKind === 'ORGANIZATION' || ecsKind === 'PERSONA')
  const namesPass = w3c && rows.every((r) => !r.names || passesNames(r, results.get(r.id) as Check))
  const own = notChecked ? { ownFailure: failure, ownEnds: [], ownNamed: false } : await ownResult(cx, f)

  return {
    cred,
    presenter,
    checks,
    order: rows.map((r) => r.id),
    failedAt: !notChecked && firstBad >= 0 ? rows[firstBad].id : null,
    failure,
    unknown: !notChecked && firstBad >= 0 && checks[firstBad].unknown === true,
    passes: !notChecked && firstBad < 0,
    notChecked,
    schema,
    ecsKind,
    counted,
    selfIssued,
    exempt: counted && selfIssued,
    issuer,
    issuerEntries: new Set(f.issuerEntries.map((e) => e.vsId)),
    subject,
    subjectToPresenter: f.subjectToEntry
      ? { role: f.subjectToEntry.role, transitionUntil: f.subjectToEntry.transitionUntil }
      : null,
    anchoring,
    duplicates: f.kept?.duplicates ?? 0,
    digestRow: f.digestRow,
    digest: f.digest,
    issuerAccreditationId: anchoring?.issuerAccreditationId ?? null,
    holderAccreditationId: f.holder?.id ?? null,
    exclusions: f.exclusions,
    expiresAt: expiresOf([...f.dates, presentedUntil]),
    namesPass,
    ...own,
  }
}

// The earliest end date, past dates included: the result keeps the date of a window that has closed
export const expiresOf = (dates: (Ns | null)[]): Ns | null => earliest(dates)
