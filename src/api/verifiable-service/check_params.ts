import { Buffer } from 'node:buffer'
import {
  type Body,
  badRequest,
  enumParser,
  ParseError,
  type Parser,
  param,
  parseBoolean,
  parseUint64,
  parseUint64OrZero,
} from '../framework'

export const MSG_TYPES = [
  'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE',
  'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION',
  'MSG_TYPE_VALIDATE_ONBOARDING',
  'MSG_TYPE_STORE_DIGEST',
  'MSG_TYPE_REVOKE_DIGEST',
  'MSG_TYPE_TRIGGER_RESOLVER',
] as const
export type CheckMsgType = (typeof MSG_TYPES)[number]

export const MSG_TYPE_URLS: Record<CheckMsgType, string> = {
  MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE: '/verana.ac.v1.MsgRecordCredentialIssuance',
  MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION: '/verana.ac.v1.MsgRecordCredentialPresentation',
  MSG_TYPE_VALIDATE_ONBOARDING: '/verana.ac.v1.MsgValidateOnboarding',
  MSG_TYPE_STORE_DIGEST: '/verana.di.v1.MsgStoreDigest',
  MSG_TYPE_REVOKE_DIGEST: '/verana.di.v1.MsgRevokeDigest',
  MSG_TYPE_TRIGGER_RESOLVER: '/verana.ac.v1.MsgTriggerResolver',
}

const BASE64 = /^[A-Za-z0-9+/]+={0,2}$/

// Canonical standard base64 with padding, any length (the length of a digest is not checked)
const parseBase64: Parser<string> = (raw) => {
  const fail = (m: string): never => {
    throw new ParseError(m)
  }
  if (raw.length > 1024) return fail('must have at most 1024 characters')
  if (!BASE64.test(raw) || raw.length % 4 !== 0) return fail('must be standard base64 with padding')
  if (Buffer.from(raw, 'base64').toString('base64') !== raw) return fail('must be canonical base64')
  return raw
}

export const CHECK_PARAMS = [
  param('vs_id', parseUint64, { required: true }),
  param('msg_type', enumParser(MSG_TYPES), { required: true }),
  param('schema_id', parseUint64),
  param('issuer_accreditation_id', parseUint64),
  param('issuer_vs_id', parseUint64),
  param('verifier_accreditation_id', parseUint64),
  param('verifier_vs_id', parseUint64),
  param('vua_issuer_accreditation_id', parseUint64),
  param('credential_digest', parseBase64),
  param('anchored', parseBoolean),
  param('id', parseUint64),
  param('digest', parseBase64),
  param('accreditation_id', parseUint64),
  param('gas_limit', parseUint64OrZero),
  param('fee_granted', parseBoolean),
]

// The parameters a message takes besides vs_id, msg_type, gas_limit and fee_granted
const TAKES: Record<CheckMsgType, { required: string[]; optional: string[] }> = {
  MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE: {
    required: ['schema_id'],
    optional: ['issuer_accreditation_id', 'issuer_vs_id', 'vua_issuer_accreditation_id', 'credential_digest'],
  },
  MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION: {
    required: ['schema_id'],
    optional: [
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'vua_issuer_accreditation_id',
      'anchored',
    ],
  },
  MSG_TYPE_VALIDATE_ONBOARDING: { required: ['id'], optional: [] },
  MSG_TYPE_STORE_DIGEST: { required: [], optional: ['digest'] },
  MSG_TYPE_REVOKE_DIGEST: { required: ['digest'], optional: ['accreditation_id'] },
  MSG_TYPE_TRIGGER_RESOLVER: { required: [], optional: ['id'] },
}

const COMMON = ['vs_id', 'msg_type', 'gas_limit', 'fee_granted']

const present = (p: Body, name: string): boolean => p[name] !== undefined

// The parameter matrix of the six messages: a missing, foreign or contradictory parameter is HTTP 400
export function checkMatrix(p: Body): void {
  const type = p.msg_type as CheckMsgType
  const takes = TAKES[type]
  const allowed = new Set([...COMMON, ...takes.required, ...takes.optional])
  for (const name of Object.keys(p)) {
    if (p[name] !== undefined && !allowed.has(name)) throw badRequest(`${name} is not a parameter of ${type}`)
  }
  for (const name of takes.required) if (!present(p, name)) throw badRequest(`${name} is required for ${type}`)
  const exactlyOne = (a: string, b: string, what: string): void => {
    if (present(p, a) === present(p, b)) throw badRequest(`exactly one of ${a} and ${b} is required for ${what}`)
  }
  if (type === 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE') exactlyOne('issuer_accreditation_id', 'issuer_vs_id', 'issuance')
  if (type === 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION') {
    exactlyOne('issuer_accreditation_id', 'issuer_vs_id', 'presentation')
    exactlyOne('verifier_accreditation_id', 'verifier_vs_id', 'presentation')
  }
  if (type === 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE' && p.issuer_vs_id !== undefined && p.issuer_vs_id !== p.vs_id)
    throw badRequest('issuer_vs_id must be vs_id')
  if (
    type === 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION' &&
    p.verifier_vs_id !== undefined &&
    p.verifier_vs_id !== p.vs_id
  )
    throw badRequest('verifier_vs_id must be vs_id')
}
