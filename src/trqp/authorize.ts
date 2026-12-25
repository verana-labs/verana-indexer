import { fiatValue } from '../modules/td/rounding'
import { type Facts, holds, ruleOf } from './conditions'
import type { MessageKey } from './messages'
import { parseRequest } from './request'
import { checkResource } from './resource'
import { emptyBreadcrumb, respond, seconds, type TrqpResponse } from './response'
import { trqpSchemas } from './schemas'
import { selectPoint } from './time'
import type { TrqpAccreditation, TrqpReader } from './types'

const FIELDS = [
  'schema_id',
  'ecosystem_id',
  'vs_id',
  'corporation_id',
  'controller',
  'onboarding_mode',
  'accreditation_id',
  'accreditation_state',
  'effective_from',
  'effective_until',
  'excluded_above',
  'participation_barred',
  'corporation_barred',
  'barred_in_ecosystem',
  'gf_accepted',
  'credential_schema_id',
  'tu',
  'fiat_value',
]
const ZERO = '0.000000000000000000'
const byId = (a: TrqpAccreditation, b: TrqpAccreditation): number => (BigInt(a.id) < BigInt(b.id) ? -1 : 1)

// IDX-TRQP-QRY-1: may the service entity_id act as `action` on the schema of `resource` under the ecosystem authority_id.
// A well-formed request outside the profile is a 200 false with the descriptor's message; a bad request throws TrqpBadRequest.
export async function authorize(
  reader: TrqpReader,
  body: unknown,
  header: string[] | undefined
): Promise<TrqpResponse> {
  const req = parseRequest('authorization', body)
  const point = await selectPoint(reader.blocks, req.time?.ns ?? null, header)
  const profile = trqpSchemas().profile
  const supported = profile.actions.authorization.includes(req.action)
  const out = (value: boolean, message?: MessageKey, verana: Record<string, unknown> = {}): TrqpResponse =>
    respond(
      req,
      point,
      { key: 'authorized', value: supported && value, message: supported ? message : 'unsupported_action' },
      { ...emptyBreadcrumb(FIELDS, point.height), ...verana }
    )

  const resource = checkResource(req.resource, reader.blocks.vprId)
  if (resource.kind === 'unsupported') return out(false, 'unsupported_resource')
  if (resource.kind === 'other_network') return out(false, 'resource_other_network')
  if (resource.kind === 'not_found') return out(false, 'resource_not_found')

  const reads = reader.at(point)
  const cs = await reads.schema(resource.schemaId)
  const e = cs && (await reads.ecosystem(cs.ecosystemId))
  if (!cs || !e) return out(false, 'resource_not_found')

  const role = supported ? profile.actions.action_role_map[req.action] : null
  const modeField = supported ? profile.actions.action_mode_field[req.action] : null
  const mode = modeField === 'issuer_onboarding_mode' ? cs.issuerMode : modeField ? cs.verifierMode : null
  const header0 = { schema_id: cs.id, ecosystem_id: e.id, onboarding_mode: mode }

  const authority = await reads.entryOfDid(req.authorityId)
  const authorityOk = authority?.id === e.vsId
  const vs = await reads.entryOfDid(req.entityId)
  const message: MessageKey | undefined = !authorityOk
    ? 'authority_not_ecosystem'
    : !vs
      ? 'entity_not_service'
      : undefined
  if (!vs) return out(false, message, header0)

  const co = vs.corporationId
  const ctl = co === (await reads.entry(e.vsId))?.corporationId
  const corporationBarred = await reads.corporationBarred(co)
  const barredInEcosystem = await reads.ecosystemBarred(e.id, co)
  const gfAccepted = ctl || (await reads.gfAccepted(e.id, co))
  if (!supported) {
    return out(false, undefined, {
      ...header0,
      vs_id: vs.id,
      corporation_id: co,
      controller: ctl,
      corporation_barred: corporationBarred,
      barred_in_ecosystem: barredInEcosystem,
      gf_accepted: gfAccepted,
    })
  }
  const pRole = role ?? 'ECOSYSTEM'
  const entries = (await reads.accreditations(vs.id, cs.id, pRole)).sort(byId)
  const active = (a: TrqpAccreditation): boolean => a.state === 'ACTIVE' && !a.deleted
  const picked = entries.find((a) => active(a) && !a.excludedAbove) ?? entries[entries.length - 1] ?? null
  const deposit = await reads.deposit(vs.id, cs.id, pRole)
  const participationBarred = deposit?.barred === true
  const tu = deposit?.tu ?? ZERO

  const rule = ruleOf(req.action, mode)
  let credentialSchemaId: string | null = null
  let credentialPasses = false
  if (req.action === 'verify' && mode === 'VERIFIER_ONBOARDING_MODE_CREDENTIAL') {
    const passing = await reader.credentials.passing(point, req.entityId, vs.id, cs.verifierCredentialSchemaIds)
    const ids = passing.map((p) => p.schemaId).filter((id) => cs.verifierCredentialSchemaIds.includes(id))
    ids.sort((a, b) => (BigInt(a) < BigInt(b) ? -1 : 1))
    credentialSchemaId = ids[0] ?? null
    credentialPasses = credentialSchemaId !== null
  }
  const facts: Facts = {
    entry_active: entries.some(active),
    no_excluded_validator_above: entries.some((a) => active(a) && !a.excludedAbove),
    participation_not_barred: !participationBarred,
    corporation_not_barred: !corporationBarred,
    no_ecosystem_bar_unless_controller: ctl || !barredInEcosystem,
    gf_accepted_unless_controller: gfAccepted,
    credential_passes_trust_resolution: credentialPasses,
    controls_ecosystem: ctl,
  }
  return out(authorityOk && holds(rule, facts), message, {
    ...header0,
    vs_id: vs.id,
    corporation_id: co,
    controller: ctl,
    accreditation_id: picked?.id ?? null,
    accreditation_state: picked?.state ?? null,
    effective_from: seconds(picked?.effectiveFrom ?? null),
    effective_until: seconds(picked?.effectiveUntil ?? null),
    excluded_above: picked?.excludedAbove ?? null,
    participation_barred: participationBarred,
    corporation_barred: corporationBarred,
    barred_in_ecosystem: barredInEcosystem,
    gf_accepted: gfAccepted,
    credential_schema_id: credentialSchemaId,
    tu,
    fiat_value: fiatValue(tu, await reads.peg()),
  })
}
