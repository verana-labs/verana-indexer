// An independent evaluator of the TRQP rule tables over a State (spec rules of Authorization and Recognition)
import type { AccreditationSpec, State } from '../m8/_contract'
import { T } from '../m8/_world'

export const ROLE: Record<string, string | null> = {
  issue: 'ISSUER',
  verify: 'VERIFIER',
  grant_issue: 'ISSUER_GRANTOR',
  grant_verify: 'VERIFIER_GRANTOR',
  govern: null,
}
export const ACTIONS = Object.keys(ROLE)

export const MESSAGES = {
  unsupported_action: 'unsupported action',
  unsupported_resource: 'resource does not match the profile grammar',
  resource_other_network: 'resource is not on this network',
  resource_not_found: 'resource not found',
  authority_not_ecosystem: 'authority_id is not the current identifier of the ecosystem that controls the resource',
  entity_not_service: 'entity_id is not the current identifier of a verifiable service entry',
  authority_not_service: 'authority_id is not the current identifier of a verifiable service entry',
  out_of_scope_recognition: 'out of spec-v5 recognition scope (corporation → ecosystem only)',
}

const ZERO = '0.000000000000000000'
const SCALE = 10n ** 18n
const big = (d: string): bigint => {
  const [i, f = ''] = d.split('.')
  return BigInt(i) * SCALE + BigInt(f.padEnd(18, '0').slice(0, 18))
}
export const show = (v: bigint): string => `${v / SCALE}.${(v % SCALE).toString().padStart(18, '0')}`
// tu x peg rounded down to 18 digits
export const fiatOf = (tu: string, peg: string): string => show((big(tu) * big(peg)) / SCALE)
const barredDeposit = (d: { unrepaidSlash: string; excluded: boolean } | null | undefined): boolean =>
  Boolean(d && (big(d.unrepaidSlash) > 0n || d.excluded))

// DIDs whose own credentials pass the condition of VERIFIER_ONBOARDING_MODE_CREDENTIAL: schema ids they present themselves, trusted
export type Presenting = Record<string, string[]>

export interface Expected {
  authorized?: boolean
  recognized?: boolean
  message?: string
  verana: Record<string, unknown>
}

const entryOf = (s: State, did: string, height: number) =>
  s.services.find((v) =>
    v.vids.some(
      (r) => r.vid === did && r.acquiredHeight <= height && (r.replacedHeight === null || r.replacedHeight > height)
    )
  )

const GRAMMAR = /^vpr:verana:[a-z0-9-]+:cs:[0-9]+$/

// Resource -> schema, or the message of why not
export function resourceOf(
  s: State,
  vprId: string,
  resource: string
): { message: string | null; schemaId: string | null } {
  if (!GRAMMAR.test(resource)) return { message: MESSAGES.unsupported_resource, schemaId: null }
  const [, , vpr, , n] = resource.split(':')
  if (vpr !== vprId) return { message: MESSAGES.resource_other_network, schemaId: null }
  const cs = /^(0|[1-9][0-9]{0,17})$/.test(n) ? s.schemas.find((x) => x.id === n) : undefined
  return cs ? { message: null, schemaId: cs.id } : { message: MESSAGES.resource_not_found, schemaId: null }
}

const empty = (h: number): Record<string, unknown> => ({
  evaluated_block: String(h),
  schema_id: null,
  ecosystem_id: null,
  vs_id: null,
  corporation_id: null,
  controller: null,
  onboarding_mode: null,
  accreditation_id: null,
  accreditation_state: null,
  effective_from: null,
  effective_until: null,
  excluded_above: null,
  participation_barred: null,
  corporation_barred: null,
  barred_in_ecosystem: null,
  gf_accepted: null,
  credential_schema_id: null,
  tu: null,
  fiat_value: null,
})

export function authorize(
  s: State,
  vprId: string,
  height: number,
  req: { authority_id: string; entity_id: string; action: string; resource: string },
  presenting: Presenting = {}
): Expected {
  const v = empty(height)
  const supported = req.action in ROLE
  const answer = (x: Expected): Expected =>
    supported ? x : { ...x, authorized: false, message: MESSAGES.unsupported_action }
  const res = resourceOf(s, vprId, req.resource)
  if (res.message || !res.schemaId) return answer({ authorized: false, message: res.message ?? undefined, verana: v })
  const cs = s.schemas.find((x) => x.id === res.schemaId)
  const e = cs && s.ecosystems.find((x) => x.id === cs.ecosystemId)
  if (!cs || !e) return answer({ authorized: false, message: MESSAGES.resource_not_found, verana: v })
  const role = supported ? ROLE[req.action] : null
  const mode = role === null ? null : role.startsWith('ISSUER') ? cs.issuerOnboardingMode : cs.verifierOnboardingMode
  v.schema_id = cs.id
  v.ecosystem_id = e.id
  v.onboarding_mode = mode
  const aEntry = entryOf(s, req.authority_id, height)
  const authorityOk = aEntry?.id === e.vsId
  const vs = entryOf(s, req.entity_id, height)
  let message: string | undefined
  if (!authorityOk) message = MESSAGES.authority_not_ecosystem
  else if (!vs) message = MESSAGES.entity_not_service
  if (!vs) return answer({ authorized: false, message, verana: v })
  const co = vs.corporationId
  const ctlCo = s.services.find((x) => x.id === e.vsId)?.corporationId
  const ctl = co === ctlCo
  v.vs_id = vs.id
  v.corporation_id = co
  v.controller = ctl
  if (!supported) {
    const ecoBar = s.ecosystemBars.some((b) => b.ecosystemId === e.id && b.corporationId === co)
    const acc = s.acceptances.find((a) => a.ecosystemId === e.id && a.corporationId === co)
    v.corporation_barred = barredDeposit(s.corporations.find((c) => c.id === co)?.deposit)
    v.barred_in_ecosystem = ecoBar
    v.gf_accepted = ctl || Boolean(acc && acc.outcome !== 'not_accepted')
    return answer({ authorized: false, verana: v })
  }
  const pRole = role ?? 'ECOSYSTEM'
  const entries: AccreditationSpec[] = s.accreditations
    .filter((a) => a.vsId === vs.id && a.schemaId === cs.id && a.role === pRole)
    .sort((a, b) => Number(a.id) - Number(b.id))
  const live = (a: AccreditationSpec): boolean => a.accreditationState === 'ACTIVE' && !a.deleted
  const entryActive = entries.some(live)
  const picked = entries.find((a) => live(a) && !a.excludedAbove) ?? entries[entries.length - 1] ?? null
  const noExcluded = picked ? !picked.excludedAbove : false
  if (picked) {
    v.accreditation_id = picked.id
    v.accreditation_state = picked.accreditationState
    v.effective_from = picked.effectiveFrom
    v.effective_until = picked.effectiveUntil
    v.excluded_above = picked.excludedAbove
  }
  const part = s.participations.find((p) => p.vsId === vs.id && p.schemaId === cs.id && p.role === pRole)
  const corp = s.corporations.find((c) => c.id === co)
  const partBarred = barredDeposit(part)
  const corpBarred = barredDeposit(corp?.deposit)
  const ecoBar = s.ecosystemBars.some((b) => b.ecosystemId === e.id && b.corporationId === co)
  const acc = s.acceptances.find((a) => a.ecosystemId === e.id && a.corporationId === co)
  const gf = ctl || Boolean(acc && acc.outcome !== 'not_accepted')
  v.participation_barred = partBarred
  v.corporation_barred = corpBarred
  v.barred_in_ecosystem = ecoBar
  v.gf_accepted = gf
  v.tu = part?.tu ?? ZERO
  v.fiat_value = fiatOf(part?.tu ?? ZERO, s.tuPeg)
  const credIds = (presenting[req.entity_id] ?? [])
    .filter((id) => cs.verifierCredentialSchemaIds.includes(id))
    .sort((a, b) => Number(a) - Number(b))
  if (mode === 'VERIFIER_ONBOARDING_MODE_CREDENTIAL' && req.action === 'verify')
    v.credential_schema_id = credIds[0] ?? null
  const noBar = ctl || !ecoBar
  const gfOk = ctl || gf
  let ok: boolean
  switch (req.action) {
    case 'govern':
      ok = ctl
      break
    case 'grant_issue':
    case 'grant_verify':
      ok = entryActive && noExcluded && noBar && gfOk
      break
    default:
      if (mode === 'ISSUER_ONBOARDING_MODE_OPEN') ok = !partBarred && !corpBarred && noBar && gfOk
      else if (mode === 'VERIFIER_ONBOARDING_MODE_OPEN') ok = !partBarred && !corpBarred && noBar
      else if (mode === 'VERIFIER_ONBOARDING_MODE_CREDENTIAL')
        ok = credIds.length > 0 && !partBarred && !corpBarred && noBar
      else ok = entryActive && noExcluded && noBar && gfOk
  }
  return { authorized: authorityOk && ok, message, verana: v }
}

export function recognize(
  s: State,
  vprId: string,
  height: number,
  req: { authority_id: string; entity_id: string; action: string; resource: string }
): Expected {
  const v: Record<string, unknown> = {
    evaluated_block: String(height),
    schema_id: null,
    ecosystem_id: null,
    ecosystem_vs_id: null,
    corporation_id: null,
    authority_vs_id: null,
    ecosystem_active_egf_version: null,
    controlling_since: null,
    identifier_since: null,
    ecosystem_archived: null,
    schema_archived: null,
  }
  const answer = (x: Expected): Expected =>
    req.action in ROLE ? x : { ...x, recognized: false, message: MESSAGES.unsupported_action }
  const res = resourceOf(s, vprId, req.resource)
  if (res.message || !res.schemaId) return answer({ recognized: false, message: res.message ?? undefined, verana: v })
  const cs = s.schemas.find((x) => x.id === res.schemaId)
  const e = cs && s.ecosystems.find((x) => x.id === cs.ecosystemId)
  if (!cs || !e) return answer({ recognized: false, message: MESSAGES.resource_not_found, verana: v })
  const ctlCo = s.services.find((x) => x.id === e.vsId)?.corporationId ?? null
  const open = e.vsHistory.find((r) => r.fromHeight <= height && (r.untilHeight === null || r.untilHeight > height))
  Object.assign(v, {
    schema_id: cs.id,
    ecosystem_id: e.id,
    ecosystem_vs_id: e.vsId,
    corporation_id: ctlCo,
    ecosystem_active_egf_version: e.activeVersion,
    controlling_since: e.created,
    identifier_since: open ? T(open.fromHeight) : null,
    ecosystem_archived: e.archived,
    schema_archived: cs.archived,
  })
  const x = entryOf(s, req.authority_id, height)
  if (x) v.authority_vs_id = x.id
  const dEntry = entryOf(s, req.entity_id, height)
  if (dEntry?.id !== e.vsId) return answer({ recognized: false, message: MESSAGES.out_of_scope_recognition, verana: v })
  if (!x) return answer({ recognized: false, message: MESSAGES.authority_not_service, verana: v })
  return answer({ recognized: x.corporationId === ctlCo, verana: v })
}
