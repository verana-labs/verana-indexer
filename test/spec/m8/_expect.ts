// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
import { type EvalPoint, evaluate } from './_contract'
import { validator } from './_schemas'

export const fmt = (errors: { instancePath: string; message?: string }[] | null | undefined): string =>
  (errors ?? []).map((e) => `${e.instancePath || '/'} ${e.message}`).join('; ')

export function conforms(name: string, def: string | undefined, value: unknown): void {
  const v = validator(name, def)
  const ok = v(value)
  if (!ok) throw new Error(`does not conform to ${name}${def ? `#${def}` : ''}: ${fmt(v.errors)}`)
}

// Resolve through the evaluator: 200, the body conforms to response.schema.json
export async function resolved(point: EvalPoint, body: Record<string, unknown>): Promise<any> {
  const out = await evaluate(point, body)
  if (out.status !== 200) throw new Error(`resolve answered ${out.status}: ${JSON.stringify(out.body)}`)
  conforms('response', undefined, out.body)
  return out.body
}

export const failureOf = (r: any): { rule: string; code: string } | null =>
  r.failure ? { rule: r.failure.rule, code: r.failure.code } : null

// Failure rule per code at the check that reports it (spec, Credential evaluation)
export const RULE: Record<string, string> = {
  SUBJECT_MISMATCH: 'VT-CRED-W3C-LINKED-VP',
  SIGNATURE_INVALID: 'TR-2',
  IDENTIFIER_NOT_MATCHED: 'TR-10',
  SCHEMA_NOT_RESOLVED: 'TR-3',
  SCHEMA_NOT_PUBLIC: 'VT-CRED-W3C-LINKED-VP',
  CREDENTIAL_NOT_CONFORMANT: 'TR-3',
  VTJSC_ISSUER_MISMATCH: 'TR-3',
  VTJSC_SIGNATURE_INVALID: 'TR-3',
  ECOSYSTEM_NOT_WHITELISTED: 'TR-7',
  CREDENTIAL_NOT_YET_VALID: 'TR-2',
  CREDENTIAL_EXPIRED: 'TR-2',
  NOT_ANCHORED: 'TR-4',
  ANCHORING_UNKNOWN: 'TR-4',
  DIGEST_REVOKED: 'TR-4',
  DIGEST_EXPIRED: 'TR-4',
  ISSUER_NOT_AUTHORIZED: 'TR-5',
  GF_NOT_ACCEPTED: 'TR-5',
  HOLDER_NOT_RECOGNIZED: 'TR-9',
  EXCLUDED: 'TR-12',
  ISSUER_NOT_VS: 'TR-6',
  NOT_A_DID: 'VS-REQ-1',
  DID_DOCUMENT_NOT_FETCHED: 'VS-REQ-1',
  SERVICE_CREDENTIAL_MISSING: 'VS-REQ-2',
  SERVICE_CREDENTIAL_NOT_UNIQUE: 'VS-REQ-2',
  IDENTITY_CREDENTIAL_NOT_ALLOWED: 'VS-REQ-4',
  CORPORATION_MISMATCH: 'VS-REQ-4',
}

// MISSING and NOT_UNIQUE: VS-REQ-3 when the Service credential is self-issued, VS-REQ-4 when issued by A
export const IDENTITY_RULE = { selfIssued: 'VS-REQ-3', issuedByA: 'VS-REQ-4' } as const
