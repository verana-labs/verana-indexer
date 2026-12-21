// Which events are sources of which channel (spec: Resolver Change Stream, the trigger tables of IDX-VT-EVAL-11)
import type { StreamEvent } from './types'

export const eventKey = (e: { module: string; type: string }): string => `${e.module}/${e.type}`

const set = (...keys: string[]): ReadonlySet<string> => new Set(keys)

// An Accreditation entry changes; the sweep of an expired entry removes it from its participation
export const ACCREDITATION_ENTRY = set(
  'ac/start_onboarding',
  'ac/renew_onboarding',
  'ac/validate_onboarding',
  'ac/withdraw_onboarding_request',
  'ac/create_root_accreditation',
  'ac/self_create_accreditation',
  'ac/set_accreditation_effective_until',
  'ac/revoke_accreditation',
  'ac/expire_accreditation'
)

// A participation is slashed, repaid, excluded or lifted
export const PARTICIPATION = set(
  'ac/slash_participation_trust_deposit',
  'ac/set_participation_exclusion',
  'td/repay_slash'
)

// A slash, repayment, exclusion or lifting reaches the entries below the one it names, through their flags
export const EXCLUSION = set(
  'ac/slash_participation_trust_deposit',
  'ac/set_participation_exclusion',
  'td/slash_trust_deposit',
  'td/repay_slash',
  'td/set_corporation_exclusion'
)

// The resolver is asked for the entry's DID again
export const RESOLVER = set(
  'ac/trigger_resolver',
  'vs/rotate_verifiable_identifier',
  'vs/register_verifiable_service',
  'co/create_corporation'
)

// The owner corporation changes
export const CORPORATION = set(
  'co/update_corporation',
  'co/set_sponsor',
  'de/revoke_sponsorship',
  'gf/accept_governance_framework_version',
  'gf/increase_active_governance_framework_version',
  'gf/add_governance_framework_document',
  'td/slash_trust_deposit',
  'td/repay_slash',
  'td/set_corporation_exclusion',
  'ac/slash_participation_trust_deposit'
)

// Plain trust units and fiat cost move: mints and the messages that escrow
export const DEPOSIT = set(
  'td/mint_trust_units',
  'ac/start_onboarding',
  'ac/renew_onboarding',
  'ac/validate_onboarding',
  'ac/withdraw_onboarding_request',
  'ac/revoke_accreditation',
  'ac/create_root_accreditation',
  'ac/self_create_accreditation',
  'ac/credential_issuance',
  'ac/credential_presentation'
)

export const IDENTIFIER = set(
  'vs/register_verifiable_service',
  'co/create_corporation',
  'vs/rotate_verifiable_identifier'
)

export const ECOSYSTEM = set(
  'ec/create_ecosystem',
  'ec/update_ecosystem',
  'ec/archive_ecosystem',
  'cs/create_credential_schema',
  'cs/update_credential_schema',
  'cs/archive_credential_schema',
  'gf/add_governance_framework_document',
  'gf/increase_active_governance_framework_version'
)

export const STATISTICS = set(
  'ac/credential_issuance',
  'ac/credential_presentation',
  'ac/validate_onboarding',
  'ac/slash_participation_trust_deposit',
  'td/repay_slash',
  'td/slash_trust_deposit'
)

export const SERVICE = set('vs/register_verifiable_service', 'co/create_corporation', 'vs/update_verifiable_service')

// A digest of a stored credential is anchored or revoked
export const DIGEST = set('di/revoke_digest', 'ac/credential_issuance')

// The events that create or change an entity of a seeded type: a GENESIS item of that type is a source of the channels
// these events are a source of, and of no other. A type that no event of a channel changes is absent.
const BAR = set(...PARTICIPATION, ...EXCLUSION)
const GOVERNANCE = set(
  'gf/accept_governance_framework_version',
  'gf/increase_active_governance_framework_version',
  'gf/add_governance_framework_document'
)
const TRUST_DEPOSIT = set(
  'td/mint_trust_units',
  'td/slash_trust_deposit',
  'td/repay_slash',
  'td/set_corporation_exclusion'
)
export const GENESIS_EVENTS: Readonly<Record<string, ReadonlySet<string>>> = {
  VERIFIABLE_SERVICE: set(...IDENTIFIER, ...SERVICE),
  CORPORATION: set('co/create_corporation', 'co/update_corporation', 'co/set_sponsor'),
  GOVERNANCE_FRAMEWORK_VERSION: GOVERNANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT: GOVERNANCE,
  ECOSYSTEM_ACCEPTANCE: GOVERNANCE,
  NETWORK_GOVERNANCE: GOVERNANCE,
  SPONSORSHIP: set('co/set_sponsor', 'de/revoke_sponsorship'),
  TRUST_DEPOSIT,
  PARTICIPATION_TRUST_DEPOSIT: set(...PARTICIPATION, ...DEPOSIT),
  ECOSYSTEM_BAR: BAR,
  ACCREDITATION: ACCREDITATION_ENTRY,
  ECOSYSTEM: ECOSYSTEM,
  CREDENTIAL_SCHEMA: ECOSYSTEM,
  DIGEST,
  EXCHANGE_RECORD: STATISTICS,
}

const ID = /^[1-9][0-9]*$/
export const isId = (v: string | undefined): v is string => v !== undefined && ID.test(v)

export const digestOf = (e: StreamEvent): string | undefined =>
  e.type === 'revoke_digest' ? e.attrs.digest : e.attrs.credential_digest

// Every event that is a source of some channel
export const STREAM_SOURCES: ReadonlySet<string> = new Set([
  ...ACCREDITATION_ENTRY,
  ...PARTICIPATION,
  ...EXCLUSION,
  ...RESOLVER,
  ...CORPORATION,
  ...DEPOSIT,
  ...IDENTIFIER,
  ...ECOSYSTEM,
  ...STATISTICS,
  ...SERVICE,
  ...DIGEST,
])
