// The action, reason and relation vocabulary the action tables consume.

// The actions of the tables, in MsgType order (the node enum, `proto/verana/de/v1/msg_type.proto`)
export const ACTION_MSG_TYPES = [
  'MSG_TYPE_START_ONBOARDING',
  'MSG_TYPE_RENEW_ONBOARDING',
  'MSG_TYPE_VALIDATE_ONBOARDING',
  'MSG_TYPE_WITHDRAW_ONBOARDING_REQUEST',
  'MSG_TYPE_CREATE_ROOT_ACCREDITATION',
  'MSG_TYPE_SET_ACCREDITATION_EFFECTIVE_UNTIL',
  'MSG_TYPE_REVOKE_ACCREDITATION',
  'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE',
  'MSG_TYPE_SLASH_PARTICIPATION_TRUST_DEPOSIT',
  'MSG_TYPE_SELF_CREATE_ACCREDITATION',
  'MSG_TYPE_TRIGGER_RESOLVER',
  'MSG_TYPE_REPAY_SLASH',
  'MSG_TYPE_SET_PARTICIPATION_EXCLUSION',
] as const
export type ActionMsgType = (typeof ACTION_MSG_TYPES)[number]

// The reasons shared by the tables of Unavailable action reasons, Onboarding eligibility and Check VS Account Message come
// in one order

// Unavailable action reasons, in table order
export const REASON_CODES = [
  'WRONG_STATE',
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'ONBOARDING_PENDING',
  'NO_TRUST_UNITS',
  'OWNER_NETWORK_DEBT',
] as const
export type ReasonCode = (typeof REASON_CODES)[number]

// Onboarding eligibility reasons, in table order
export const ELIGIBILITY_REASONS = [
  'NGF_BLOCKED',
  'EGF_REQUIRED',
  'BARRED_IN_ECOSYSTEM',
  'PARTICIPATION_BARRED',
  'CORPORATION_BARRED',
  'VALIDATOR_NOT_ACTIVE',
  'COUNTERPARTY_BARRED',
  'ONBOARDING_PENDING',
  'SUCCESSOR_BLOCKED',
  'ENTRY_LIMIT',
] as const
export type EligibilityReason = (typeof ELIGIBILITY_REASONS)[number]

export const CREATION_PATHS = ['ROOT', 'SELF_CREATED', 'ONBOARDING'] as const
export type CreationPath = (typeof CREATION_PATHS)[number]

export interface UnavailableAction {
  msg_type: ActionMsgType
  reasons: ReasonCode[]
}
