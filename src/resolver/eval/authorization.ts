// issuerAuthorizations: the NO_DIGEST authorization test of one schema for a DID, at the evaluated time

import { OPEN_MODE } from './credential'
import type { Evaluator, PairEval } from './evaluator'
import type { Exclusion } from './exclusion'
import { aboveExclusion, participationExclusions } from './exclusion'
import { groupByEntry, lookup, noDigestRule } from './matching'
import type { AcceptanceRow, AccreditationRow, Failure, FailureCode, Ns } from './types'
import { compareIds, earliest } from './util'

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

const failure = (rule: string, code: FailureCode): Failure => ({ rule, code })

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
  if (!pick && entry) {
    const found = await participationExclusions(
      cx,
      'ISSUER',
      entry.vsId,
      entry.corporationId,
      schema.id,
      'ISSUER',
      null
    )
    authorized = open && found.length === 0
    if (!authorized && (open || accs.length > 0)) exclusions.push(...found)
  }
  if (pick?.excludedAbove && entry) exclusions.push(aboveExclusion('VALIDATOR', pick, entry.corporationId))

  const acceptance = entry ? await cx.acceptance(schema.ecosystemId, entry.corporationId) : null
  const accepted = acceptance !== null && (acceptance.isController || acceptance.outcome !== 'not_accepted')

  let fail: Failure | null = null
  if (!authorized) fail = failure('TR-5', 'ISSUER_NOT_AUTHORIZED')
  else if (!accepted) fail = failure('TR-5', 'GF_NOT_ACCEPTED')
  else if (pick?.excludedAbove) fail = failure('TR-12', 'EXCLUDED')
  else if (!(await ev.trusted(pe.ref))) fail = failure('TR-6', 'ISSUER_NOT_VS')

  const expiresAtTime = earliest([
    pick?.effectiveUntil ?? null,
    acceptance?.outcome === 'in_grace' && !acceptance.isController ? acceptance.acceptanceDeadline : null,
    entry?.role === 'FORMER' ? entry.transitionUntil : null,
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
