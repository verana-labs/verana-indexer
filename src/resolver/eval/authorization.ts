// issuerAuthorizations: the NO_DIGEST authorization test of one schema for a DID, at the evaluated time

import { windowEndOf } from '../../modules/vs/vid_history'
import { OPEN_MODE } from './credential'
import type { Evaluator, PairEval } from './evaluator'
import type { Exclusion } from './exclusion'
import { aboveExclusion, participationExclusions } from './exclusion'
import { groupByEntry, lookup, noDigestRule } from './matching'
import type { AcceptanceRow, AccreditationRow, Failure, FailureCode, IdentifierRow, Ns } from './types'
import { compareIds, earliest, latest } from './util'

export interface IssuerAuthorizationResult {
  schemaId: string
  ecosystemId: string
  credentialAnchoring: string
  authorized: boolean
  issuerAccreditationId: string | null
  gfAcceptance: {
    ecosystemId: string
    corporationId: string
    acceptance: AcceptanceRow
  } | null
  exclusions: Exclusion[]
  expiresAtTime: Ns | null
  failure: Failure | null
}

const SECOND = 1_000_000_000n

const failure = (rule: string, code: FailureCode): Failure => ({ rule, code })

// Each part of `expiresAtTime` that can end is one helper (IDX-VT-EVAL-5): a date that is still to come, or the past
// date of an end with nothing in its place

// The latest `effective_until` among the entries that pass, none when one of them has none or none passes
const entriesEnd = (passing: AccreditationRow[]): Ns | null =>
  passing.length > 0 && passing.every((a) => a.effectiveUntil !== null)
    ? latest(passing.map((a) => a.effectiveUntil as Ns))
    : null

// With no entry that passes, the latest end of an entry that authorized the issuer until then: its `effective_until`, or
// its deletion when earlier. `effective_from` is in whole seconds, so an entry that ended in that second never did
function entriesEndedDate(entries: AccreditationRow[], at: Ns): Ns | null {
  const ends: Ns[] = []
  for (const a of entries) {
    const end = earliest([a.effectiveUntil, a.deleted ? (a.deletedAt ?? null) : null])
    if (end !== null && end <= at && a.effectiveFrom !== null && a.effectiveFrom < end - (end % SECOND)) ends.push(end)
  }
  return latest(ends)
}

// The acceptance deadline while in grace, or the past one when it passed with no acceptance; none for the controller
function acceptanceDate(acceptance: AcceptanceRow | null, at: Ns): Ns | null {
  if (acceptance === null || acceptance.isController || acceptance.acceptanceDeadline === null) return null
  if (acceptance.outcome === 'in_grace') return acceptance.acceptanceDeadline
  return acceptance.outcome === 'not_accepted' && acceptance.acceptanceDeadline <= at
    ? acceptance.acceptanceDeadline
    : null
}

// The DID matches no entry at T: the latest end of a window of its rows that closed
function closedWindowsDate(rows: IdentifierRow[], at: Ns): Ns | null {
  return latest(
    rows
      .filter((r) => r.acquiredAt <= at && r.replacedAt !== null && at >= (windowEndOf(r) as Ns))
      .map((r) => windowEndOf(r) as Ns)
  )
}

export async function issuerAuthorization(
  ev: Evaluator,
  pe: PairEval,
  schemaId: string
): Promise<IssuerAuthorizationResult | null> {
  const cx = ev.cx
  const schema = await cx.schema(schemaId)
  if (!schema) return null
  const T = cx.time
  const rows = await cx.rows(pe.ref.did)
  const entries = groupByEntry(noDigestRule(rows, lookup(rows, T), T))
  const accs: AccreditationRow[] = entries.length
    ? await cx.accreditationsOf(
        entries.map((e) => e.vsId),
        schema.id,
        'ISSUER'
      )
    : []
  const recognized = accs.filter((a) => a.recognized).sort((a, b) => compareIds(a.id, b.id))
  const pick = recognized.find((a) => !a.excludedAbove) ?? recognized[0] ?? null
  const entry =
    (pick ? entries.find((e) => e.vsId === pick.vsId) : null) ??
    entries.find((e) => e.vsId === pe.ref.vsId) ??
    entries[0] ??
    null
  const open = schema.issuerOnboardingMode === OPEN_MODE

  const exclusions: Exclusion[] = []
  let authorized = pick !== null
  // the OPEN mode authorizes while neither the participation nor the corporation is excluded
  let openHolds = false
  if (entry && (!pick || open)) {
    const found = await participationExclusions(
      cx,
      'ISSUER',
      entry.vsId,
      entry.corporationId,
      schema.id,
      'ISSUER',
      null
    )
    openHolds = open && found.length === 0
    if (!pick) {
      authorized = openHolds
      if (!authorized && (open || accs.length > 0)) exclusions.push(...found)
    }
  }
  if (pick?.excludedAbove && entry) exclusions.push(aboveExclusion('VALIDATOR', pick, entry.corporationId))

  const acceptance = entry ? await cx.acceptance(schema.ecosystemId, entry.corporationId) : null
  const accepted = acceptance !== null && (acceptance.isController || acceptance.outcome !== 'not_accepted')

  let fail: Failure | null = null
  if (!authorized) fail = failure('TR-5', 'ISSUER_NOT_AUTHORIZED')
  else if (!accepted) fail = failure('TR-5', 'GF_NOT_ACCEPTED')
  else if (pick?.excludedAbove) fail = failure('TR-12', 'EXCLUDED')
  else if (!(await ev.trusted(pe.ref))) fail = failure('TR-6', 'ISSUER_NOT_VS')

  // while the OPEN mode authorizes, the ISSUER entries give no date, neither past nor future
  const viaOpen = openHolds
  const expiresAtTime = earliest([
    viaOpen ? null : pick !== null ? entriesEnd(recognized.filter((a) => !a.excludedAbove)) : entriesEndedDate(accs, T),
    acceptanceDate(acceptance, T),
    entry?.role === 'FORMER' ? entry.transitionUntil : null,
    entries.length === 0 ? closedWindowsDate(rows, T) : null,
    pe.failure ? null : pe.expiresAt,
  ])
  return {
    schemaId: schema.id,
    ecosystemId: schema.ecosystemId,
    credentialAnchoring: schema.credentialAnchoring,
    authorized: fail === null,
    issuerAccreditationId: pick?.id ?? null,
    gfAcceptance:
      entry && acceptance ? { ecosystemId: schema.ecosystemId, corporationId: entry.corporationId, acceptance } : null,
    exclusions,
    expiresAtTime,
    failure: fail,
  }
}
