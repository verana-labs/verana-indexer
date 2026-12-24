// The checks of one credential for one presenting pair, in the order of the check table. Every check is evaluated on its
// own, whatever check fails first (the names rule needs it); the reported failure is the first one that fails. The check
// of the issuer's trust is derived by the evaluator.

import { windowEndOf } from '../../modules/vs/vid_history'
import type { CheckOutcome, UnlistedOutcome } from '../material/evaluate'
import type { CheckId, CheckRow, CheckTable, InputId } from './check_table'
import { conforms } from './conformance'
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
import { clampOrNull, compareIds, earliest, latest } from './util'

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
}

// Every verification method a proof used is still listed in the DID Document in force: same `id` and `digestSri`
function keyListed(material: DidMaterial | null, proof: ProofOutcome): boolean {
  const used =
    proof.keys && proof.keys.length > 0
      ? proof.keys
      : proof.verificationMethod === null || proof.digestSri === null
        ? []
        : [{ verificationMethod: proof.verificationMethod, digestSri: proof.digestSri }]
  if (!material || used.length === 0) return false
  return used.every((u) => material.keys.some((k) => k.id === u.verificationMethod && k.digestSri === u.digestSri))
}

// A proof that failed when it was verified keeps the code of that failure until it is verified again
const failedProof = (p: ProofOutcome | undefined, code: FailureCode): FailureCode =>
  p?.error === 'DID_DOCUMENT_NOT_FETCHED' ? 'DID_DOCUMENT_NOT_FETCHED' : code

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

// Everything the checks read, gathered once; every check is a function of it
interface Facts {
  cred: CredentialRow
  presenter: PairRef
  w3c: boolean
  issuerLookup: RowMatch[]
  record: VtjscRow | null
  schema: SchemaRow | null
  // checks 3 and 4, classification and schema fixed for a record that no `vtjscs` lists
  stored: UnlistedOutcome | null
  ecsKind: EcsKind | null
  public: boolean
  jsonSchema: string | null
  kept: Kept | null
  anchoring: AnchoringRow | null
  issuerEntries: EntryMatch[]
  subjectEntries: EntryMatch[]
  issuerEntry: EntryMatch | null
  subjectToEntry: EntryMatch | null
  // the presenting DID matches the presenting entry at T
  presenterMatches: boolean
  issuerMaterial: DidMaterial | null
  signerMatch: SignerMatch | null
  signerMaterial: DidMaterial | null
  conformant: boolean
  whitelisted: boolean
  digestRow: DigestRow | null
  issuerAcc: AccreditationRow | null
  holder: AccreditationRow | null
  exclusions: Exclusion[]
  dates: (Ns | null)[]
}

// A `vtjscs` lists the record: the schema its copy in force names belongs to an ecosystem whose listing block is at or
// before H
async function listedAt(cx: EvalCx, record: VtjscRow | null): Promise<boolean> {
  if (record === null || record.vprSchemaId === null) return false
  const schema = await cx.schema(record.vprSchemaId)
  const from = schema === null ? undefined : record.listedFrom[schema.ecosystemId]
  return from !== undefined && from <= cx.ctx.height
}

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

async function gather(cx: EvalCx, cred: CredentialRow, presenter: PairRef): Promise<Facts> {
  const T = cx.time
  const issuerLookup = cred.issuerDid === null ? [] : await cx.lookupOf(cred.issuerDid)
  const subjectLookup = cred.subjectId === null ? [] : await cx.lookupOf(cred.subjectId)

  // the record and the schema it names for the credential at H
  const record: VtjscRow | null = cred.vtjscUrl ? await cx.vtjsc(cred.vtjscUrl) : null
  const stored = cred.unlisted !== null && !(await listedAt(cx, record)) ? cred.unlisted : null
  const schema = stored ? await storedSchema(cx, stored) : await namedSchema(cx, cred, record)
  const ecsKind = stored ? (stored.ecsKind as EcsKind | null) : (schema?.ecsKind ?? null)
  const jsonSchema = schema && !stored ? await cx.jsonSchema(schema.id) : null

  // the kept anchoring
  const digest = schema && cred.digests ? cred.digests[schema.digestAlgorithm] : null
  const kept = schema && digest !== null ? await keepAnchorings(cx, digest, schema.id, issuerLookup) : null
  const anchoring = kept?.anchoring ?? null
  const t = anchoring ? anchoring.time : null

  // matches of the issuer and the subject: the anchored rule with t, else the lookup at T
  const issuerMatches = t === null ? issuerLookup : anchoredRule(issuerLookup, t)
  const subjectMatches = t === null ? subjectLookup : anchoredRule(subjectLookup, t)
  const issuerEntries = groupByEntry(issuerMatches)
  const subjectEntries = groupByEntry(subjectMatches)
  const issuerEntry = anchoring
    ? (issuerEntries.find((e) => e.vsId === anchoring.payerVsId) ?? null)
    : chooseEntry(issuerEntries)
  const subjectToEntry = subjectEntries.find((e) => e.vsId === presenter.vsId) ?? null
  const presenterEntry = groupByEntry(await cx.lookupOf(presenter.did)).find((e) => e.vsId === presenter.vsId) ?? null
  const presenterMatches = presenterEntry !== null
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
  dates.push(subjectClosedDate(await cx.rows(presenter.did), T, presenter.vsId, presenterMatches))

  const issuerMaterial = cred.issuerDid === null ? null : await cx.material(cred.issuerDid)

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

  // the Ecosystem of an essential schema is in the whitelist (by id, so a rotation of its DID does not matter)
  const ecosystemId = stored ? stored.ecosystemId : (schema?.ecosystemId ?? null)
  const whitelisted = ecsKind === null || (ecosystemId !== null && cx.ctx.ecsWhitelist.includes(ecosystemId))

  // the digest the kept anchoring relied on
  let digestRow: DigestRow | null = null
  if (schema && anchoring && schema.credentialAnchoring === REVOCABLE) {
    digestRow = anchoring.digestEntryId === null ? null : await cx.digestRow(anchoring.digestEntryId)
    if (digestRow?.expires != null) dates.push(digestRow.expires)
  }

  // the ISSUER entry the anchoring names
  let issuerAcc: AccreditationRow | null = null
  if (schema && anchoring && anchoring.issuerAccreditationId !== null) {
    issuerAcc = await cx.accreditation(anchoring.issuerAccreditationId)
  }

  // the HOLDER entry: live and within its window at T, effective at t, validated by the anchoring's ISSUER entry
  let holder: AccreditationRow | null = null
  let holderExclusions: Exclusion[] = []
  if (schema?.holderOnboardingMode === HOLDER_PROCESS_MODE) {
    const passing: AccreditationRow[] = []
    const ended: Ns[] = []
    if (anchoring && cred.subjectId !== null && anchoring.issuerAccreditationId !== null) {
      const ids = subjectEntries.map((e) => e.vsId)
      if (ids.length) {
        for (const h of await cx.accreditationsOf(ids, schema.id, 'HOLDER')) {
          if (h.validatorAccreditationId !== anchoring.issuerAccreditationId) continue
          const from = h.effectiveFrom
          if (from === null || from > anchoring.time) continue
          if (h.effectiveUntil !== null && anchoring.time >= h.effectiveUntil) continue
          const end = earliest([h.effectiveUntil, h.deleted ? (h.deletedAt ?? null) : null])
          if (h.deleted !== true && (h.effectiveUntil === null || h.effectiveUntil > T)) passing.push(h)
          else if (end !== null && end <= T && from <= end) ended.push(end)
        }
      }
    }
    passing.sort((a, b) => compareIds(a.id, b.id))
    const judged = await Promise.all(passing.map(async (h) => ({ h, found: await holderExclusionsOf(cx, h) })))
    // the lowest id among those check 10 does not exclude, else the lowest id
    const clear = judged.filter((j) => j.found.length === 0)
    const chosen = clear[0] ?? judged[0]
    if (chosen) {
      holder = chosen.h
      holderExclusions = chosen.found
    }
    // the entries check 10 does not exclude give the date; with none, the end of one that passed check 9 until then
    if (clear.length > 0) {
      if (clear.every((j) => j.h.effectiveUntil !== null)) {
        dates.push(latest(clear.map((j) => j.h.effectiveUntil as Ns)))
      }
    } else dates.push(latest(ended))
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

  const conformant = jsonSchema !== null && cred.document !== null && conforms(jsonSchema, cred.document, cred.key).ok

  return {
    cred,
    presenter,
    w3c: cred.container === 'W3C_VTC',
    issuerLookup,
    record,
    schema,
    stored,
    ecsKind,
    public: stored ? stored.public : schema?.presentationMode === PUBLIC_MODE,
    jsonSchema,
    kept,
    anchoring,
    issuerEntries,
    subjectEntries,
    issuerEntry,
    subjectToEntry,
    presenterMatches,
    issuerMaterial,
    signerMatch,
    signerMaterial,
    conformant,
    whitelisted,
    digestRow,
    issuerAcc,
    holder,
    exclusions,
    dates,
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
  issuerProof: (f) =>
    f.cred.proof.ok !== true || !keyListed(f.issuerMaterial, f.cred.proof)
      ? bad(failedProof(f.cred.proof, 'SIGNATURE_INVALID'), 'TR-2')
      : ok,
  schema: (f) => (!f.public ? bad('SCHEMA_NOT_PUBLIC', 'VT-CRED-W3C-LINKED-VP') : ok),
  conformance: (f) => (f.conformant ? ok : bad('CREDENTIAL_NOT_CONFORMANT', 'TR-3')),
  vtjscSigner: (f) =>
    f.record?.proof.ok !== true || !keyListed(f.signerMaterial, f.record.proof)
      ? bad(failedProof(f.record?.proof, 'VTJSC_SIGNATURE_INVALID'), 'TR-3')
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
  if (fixed) return fixed.code === null ? ok : bad(fixed.code as FailureCode, fixed.rule as string, fixed.unknown)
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

export async function evalCredential(cx: EvalCx, cred: CredentialRow, presenter: PairRef): Promise<CredLocal> {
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
  const namesPass =
    w3c &&
    rows.every((r) => {
      if (!r.names) return true
      const c = results.get(r.id) as Check
      return c.pass || (c.code !== undefined && r.namesAlso?.includes(c.code) === true)
    })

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
    digest: schema && cred.digests ? cred.digests[schema.digestAlgorithm] : null,
    issuerAccreditationId: anchoring?.issuerAccreditationId ?? null,
    holderAccreditationId: f.holder?.id ?? null,
    exclusions: f.exclusions,
    expiresAt: expiresOf(f.dates),
    namesPass,
  }
}

// The earliest end date, past dates included: the result keeps the date of a window that has closed
export const expiresOf = (dates: (Ns | null)[]): Ns | null => earliest(dates)
