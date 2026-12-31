import { type ChainEvent, type DecodedMsg, eventKey } from '../types'
import { GROUP_EVENT_TYPES, GROUP_MSG_TYPES } from './group_types'
import { attrOf, isExecTry, msgField } from './msg_fields'

// A message field and the event attribute that carry the same key value
export interface KeyPair {
  field: string
  attr: string
  // bech32 text: compared in lower case
  address?: boolean
}

// The event that ends a message's events in a split batch; `event` is `<module>/<type>`, SDK events use their module
// name (`group`) and full type. A message whose key is chain-assigned or absent has no key pairs: the type alone matches
export interface Closing {
  event: string
  keys: KeyPair[]
}

const k = (field: string, attr: string): KeyPair => ({ field, attr })
const addr = (field: string, attr: string): KeyPair => ({ field, attr, address: true })
const c = (event: string, ...keys: KeyPair[]): Closing => ({ event, keys })

const idOf = (attr: string): KeyPair => k('id', attr)

// Source column of the Event table (spec L1217-1352), module-call rows excluded
const VPR_CLOSES: Record<string, Closing> = {
  '/verana.ac.v1.MsgStartOnboarding': c('ac/start_onboarding'),
  '/verana.ac.v1.MsgRenewOnboarding': c('ac/renew_onboarding', idOf('accreditation_id')),
  '/verana.ac.v1.MsgValidateOnboarding': c('ac/validate_onboarding', idOf('accreditation_id')),
  '/verana.ac.v1.MsgWithdrawOnboardingRequest': c('ac/withdraw_onboarding_request', idOf('accreditation_id')),
  '/verana.ac.v1.MsgCreateRootAccreditation': c('ac/create_root_accreditation'),
  '/verana.ac.v1.MsgSelfCreateAccreditation': c('ac/self_create_accreditation'),
  '/verana.ac.v1.MsgSetAccreditationEffectiveUntil': c(
    'ac/set_accreditation_effective_until',
    idOf('accreditation_id')
  ),
  '/verana.ac.v1.MsgRevokeAccreditation': c('ac/revoke_accreditation', idOf('accreditation_id')),
  '/verana.ac.v1.MsgSlashParticipationTrustDeposit': c(
    'ac/slash_participation_trust_deposit',
    k('vs_id', 'vs_id'),
    k('schema_id', 'schema_id')
  ),
  '/verana.ac.v1.MsgSetParticipationExclusion': c(
    'ac/set_participation_exclusion',
    k('vs_id', 'vs_id'),
    k('schema_id', 'schema_id')
  ),
  '/verana.ac.v1.MsgTriggerResolver': c('ac/trigger_resolver', k('vs_id', 'vs_id')),
  '/verana.ac.v1.MsgRecordCredentialIssuance': c('ac/credential_issuance'),
  '/verana.ac.v1.MsgRecordCredentialPresentation': c('ac/credential_presentation'),
  '/verana.ac.v1.MsgUpdateParams': c('ac/update_accreditation_module_parameters'),

  '/verana.co.v1.MsgCreateCorporation': c('co/create_corporation'),
  '/verana.co.v1.MsgUpdateCorporation': c('co/update_corporation', k('vs_id', 'vs_id')),
  '/verana.co.v1.MsgSetSponsor': c('co/set_sponsor'),
  '/verana.co.v1.MsgUpdateParams': c('co/update_module_parameters'),

  '/verana.cs.v1.MsgCreateCredentialSchema': c('cs/create_credential_schema'),
  '/verana.cs.v1.MsgUpdateCredentialSchema': c('cs/update_credential_schema', idOf('schema_id')),
  '/verana.cs.v1.MsgArchiveCredentialSchema': c('cs/archive_credential_schema', idOf('schema_id')),
  '/verana.cs.v1.MsgUpdateParams': c('cs/update_module_parameters'),

  '/verana.de.v1.MsgGrantDelegateAuthorization': c('de/grant_delegate_authorization', addr('grantee', 'delegate')),
  '/verana.de.v1.MsgRevokeDelegateAuthorization': c('de/revoke_delegate_authorization', addr('grantee', 'delegate')),
  '/verana.de.v1.MsgGrantSponsorship': c(
    'de/grant_sponsorship',
    k('sponsored_corporation_id', 'sponsored_corporation_id')
  ),
  '/verana.de.v1.MsgRevokeSponsorship': c(
    'de/revoke_sponsorship',
    k('sponsored_corporation_id', 'sponsored_corporation_id')
  ),

  '/verana.de.v1.MsgUpdateParams': c('de/update_module_parameters'),

  '/verana.di.v1.MsgStoreDigest': c('di/store_digest', k('digest', 'digest')),
  '/verana.di.v1.MsgRevokeDigest': c('di/revoke_digest', k('digest', 'digest')),
  '/verana.di.v1.MsgUpdateParams': c('di/update_module_parameters'),

  '/verana.ds.v1.MsgUpdateParams': c('ds/update_module_parameters'),

  '/verana.ec.v1.MsgCreateEcosystem': c('ec/create_ecosystem'),
  '/verana.ec.v1.MsgUpdateEcosystem': c('ec/update_ecosystem', idOf('ecosystem_id'), k('vs_id', 'vs_id')),
  '/verana.ec.v1.MsgArchiveEcosystem': c('ec/archive_ecosystem', idOf('ecosystem_id')),
  '/verana.ec.v1.MsgUpdateParams': c('ec/update_module_parameters'),

  '/verana.gf.v1.MsgAddGovernanceFrameworkDocument': c('gf/add_governance_framework_document'),
  '/verana.gf.v1.MsgIncreaseActiveGovernanceFrameworkVersion': c('gf/increase_active_governance_framework_version'),
  '/verana.gf.v1.MsgAcceptGovernanceFrameworkVersion': c('gf/accept_governance_framework_version'),
  '/verana.gf.v1.MsgAcceptCorporationGovernanceFramework': c(
    'gf/accept_corporation_governance_framework',
    k('corporation_id', 'corporation_id')
  ),
  '/verana.gf.v1.MsgUpdateParams': c('gf/update_module_parameters'),

  '/verana.poa.v1.MsgAddValidator': c('poa/add_validator', addr('validator_address', 'validator')),
  '/verana.poa.v1.MsgRemoveValidator': c('poa/remove_validator', addr('validator_address', 'validator')),
  '/verana.poa.v1.MsgSelfRemoveValidator': c('poa/remove_validator', addr('validator_address', 'validator')),

  '/verana.td.v1.MsgSlashTrustDeposit': c('td/slash_trust_deposit', k('corporation_id', 'corporation_id')),
  '/verana.td.v1.MsgRepaySlash': c('td/repay_slash'),
  '/verana.td.v1.MsgSetCorporationExclusion': c('td/set_corporation_exclusion', k('corporation_id', 'corporation_id')),
  '/verana.td.v1.MsgUpdateParams': c('td/update_module_parameters'),

  '/verana.vs.v1.MsgRegisterVerifiableService': c('vs/register_verifiable_service'),
  '/verana.vs.v1.MsgUpdateVerifiableService': c('vs/update_verifiable_service', k('vs_id', 'vs_id')),
  '/verana.vs.v1.MsgRotateVerifiableIdentifier': c('vs/rotate_verifiable_identifier', k('vs_id', 'vs_id')),
  '/verana.vs.v1.MsgUpdateParams': c('vs/update_module_parameters'),

  '/verana.xr.v1.MsgCreateExchangeRate': c('xr/create_exchange_rate'),
  '/verana.xr.v1.MsgUpdateExchangeRate': c('xr/update_exchange_rate', idOf('xr_id')),
  '/verana.xr.v1.MsgRescaleExchangeRate': c('xr/rescale_exchange_rate', idOf('xr_id')),
  '/verana.xr.v1.MsgSetExchangeRateState': c('xr/set_exchange_rate_state', idOf('xr_id')),
  '/verana.xr.v1.MsgGrantExchangeRateAuthorization': c(
    'xr/grant_exchange_rate_authorization',
    k('xr_id', 'xr_id'),
    addr('feeder', 'feeder')
  ),
  '/verana.xr.v1.MsgRevokeExchangeRateAuthorization': c(
    'xr/revoke_exchange_rate_authorization',
    k('xr_id', 'xr_id'),
    addr('feeder', 'feeder')
  ),
  '/verana.xr.v1.MsgUpdateParams': c('xr/update_module_parameters'),
}

// Messages that emit no event of any module: an inner one leaves no trace in the events of its message
export const EVENTLESS_MSGS: readonly string[] = ['/cosmos.slashing.v1beta1.MsgUnjail']

const G = (type: string): string => `group/${type}`
const E = GROUP_EVENT_TYPES
const M = GROUP_MSG_TYPES
const groupPolicy = addr('group_policy_address', 'address')

// x/group messages that close on their own SDK event (rule 5); the execution variants are in closingOf
const SDK_CLOSES: Record<string, Closing> = {
  '/cosmos.group.v1.MsgCreateGroup': c(G(E.CreateGroup)),
  '/cosmos.group.v1.MsgCreateGroupPolicy': c(G(E.CreateGroupPolicy)),
  '/cosmos.group.v1.MsgCreateGroupWithPolicy': c(G(E.CreateGroupPolicy)),
  [M.UpdateGroupMembers]: c(G(E.UpdateGroup), k('group_id', 'group_id')),
  [M.UpdateGroupMetadata]: c(G(E.UpdateGroup), k('group_id', 'group_id')),
  [M.UpdateGroupAdmin]: c(G(E.UpdateGroup), k('group_id', 'group_id')),
  [M.UpdateGroupPolicyAdmin]: c(G(E.UpdateGroupPolicy), groupPolicy),
  [M.UpdateGroupPolicyDecisionPolicy]: c(G(E.UpdateGroupPolicy), groupPolicy),
  [M.UpdateGroupPolicyMetadata]: c(G(E.UpdateGroupPolicy), groupPolicy),
  [M.SubmitProposal]: c(G(E.SubmitProposal)),
  [M.Vote]: c(G(E.Vote), k('proposal_id', 'proposal_id')),
  [M.WithdrawProposal]: c(G(E.WithdrawProposal), k('proposal_id', 'proposal_id')),
  [M.Exec]: c(G(E.Exec), k('proposal_id', 'proposal_id')),
  [M.LeaveGroup]: c(G(E.LeaveGroup), k('group_id', 'group_id'), addr('address', 'address')),
}

export const CLOSES: Readonly<Record<string, Closing>> = { ...VPR_CLOSES, ...SDK_CLOSES }

// Event key of an event: `<module>/<type>`; SDK events other than x/group are identified by their type
export function eventKeyOf(ev: ChainEvent): string {
  const module = ev.module ?? ev.attrs.module ?? sdkModule(ev.type)
  return module ? eventKey(module, ev.type) : ev.type
}

function sdkModule(type: string): string | null {
  if (type.startsWith('cosmos.group.v1.')) return 'group'
  // poa events carry no module attribute
  if (type === 'add_validator' || type === 'remove_validator') return 'poa'
  return null
}

// The closing event of a message, null when it has none
export function closingOf(msg: DecodedMsg): Closing | null {
  const base = CLOSES[msg.typeUrl] ?? null
  if (!base) return null
  if (msg.typeUrl === M.SubmitProposal && isExecTry(msg)) return c(G(E.Exec))
  if (msg.typeUrl === M.Vote && isExecTry(msg)) return c(G(E.Exec), k('proposal_id', 'proposal_id'))
  if (msg.typeUrl === '/cosmos.group.v1.MsgCreateGroupWithPolicy' && msgField(msg, 'group_policy_as_admin') === 'true')
    return c(G(E.UpdateGroupPolicy))
  return base
}

const norm = (v: string, address?: boolean): string => (address ? v.toLowerCase() : v)

// A key missing on either side, or unset (empty or 0) in the message, does not exclude a match
export function closes(closing: Closing, msg: DecodedMsg, ev: ChainEvent): boolean {
  if (eventKeyOf(ev) !== closing.event) return false
  return closing.keys.every((pair) => {
    const m = msgField(msg, pair.field)
    const a = attrOf(ev, pair.attr)
    if (m === null || a === null || m === '' || m === '0') return true
    return norm(m, pair.address) === norm(a, pair.address)
  })
}
