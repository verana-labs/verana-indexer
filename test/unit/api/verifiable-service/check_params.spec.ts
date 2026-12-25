import { describe, expect, test } from '@jest/globals'
import { ApiError } from '../../../../src/api/framework'
import { checkMatrix, MSG_TYPE_URLS, MSG_TYPES } from '../../../../src/api/verifiable-service/check_params'

const ISS = 'MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE'
const PRES = 'MSG_TYPE_RECORD_CREDENTIAL_PRESENTATION'
const base = (msg_type: string, rest: Record<string, unknown> = {}) => ({ vs_id: 7n, msg_type, ...rest })
const status = (p: Record<string, unknown>): number => {
  try {
    checkMatrix(p)
    return 200
  } catch (e) {
    if (e instanceof ApiError) return e.status
    throw e
  }
}

describe('the parameters each message takes', () => {
  test('the six messages name their type urls', () => {
    expect(MSG_TYPES).toHaveLength(6)
    expect(MSG_TYPE_URLS.MSG_TYPE_STORE_DIGEST).toBe('/verana.di.v1.MsgStoreDigest')
    expect(MSG_TYPE_URLS[ISS]).toBe('/verana.ac.v1.MsgRecordCredentialIssuance')
  })

  test.each([
    ['issuance by entry', base(ISS, { schema_id: 3n, issuer_accreditation_id: 4n }), 200],
    ['issuance by service', base(ISS, { schema_id: 3n, issuer_vs_id: 7n }), 200],
    ['issuance with both', base(ISS, { schema_id: 3n, issuer_vs_id: 7n, issuer_accreditation_id: 4n }), 400],
    ['issuance with none', base(ISS, { schema_id: 3n }), 400],
    ['issuance without schema', base(ISS, { issuer_accreditation_id: 4n }), 400],
    ['issuance naming another service', base(ISS, { schema_id: 3n, issuer_vs_id: 8n }), 400],
    ['issuance with a verifier', base(ISS, { schema_id: 3n, issuer_vs_id: 7n, verifier_vs_id: 7n }), 400],
    ['issuance with anchored', base(ISS, { schema_id: 3n, issuer_vs_id: 7n, anchored: true }), 400],
    [
      'presentation',
      base(PRES, { schema_id: 3n, issuer_vs_id: 9n, verifier_accreditation_id: 5n, anchored: false }),
      200,
    ],
    ['presentation without verifier', base(PRES, { schema_id: 3n, issuer_vs_id: 9n }), 400],
    [
      'presentation verifier of another service',
      base(PRES, { schema_id: 3n, issuer_vs_id: 9n, verifier_vs_id: 8n }),
      400,
    ],
    [
      'presentation with credential_digest',
      base(PRES, { schema_id: 3n, issuer_vs_id: 9n, verifier_vs_id: 7n, credential_digest: 'AAAA' }),
      400,
    ],
    ['validate onboarding', base('MSG_TYPE_VALIDATE_ONBOARDING', { id: 2n }), 200],
    ['validate onboarding without id', base('MSG_TYPE_VALIDATE_ONBOARDING'), 400],
    ['store digest', base('MSG_TYPE_STORE_DIGEST'), 200],
    ['store digest with a digest', base('MSG_TYPE_STORE_DIGEST', { digest: 'AAAA' }), 400],
    ['revoke digest', base('MSG_TYPE_REVOKE_DIGEST', { digest: 'AAAA', accreditation_id: 3n }), 200],
    ['revoke digest without digest', base('MSG_TYPE_REVOKE_DIGEST'), 400],
    ['trigger resolver', base('MSG_TYPE_TRIGGER_RESOLVER'), 200],
    ['trigger resolver by entry', base('MSG_TYPE_TRIGGER_RESOLVER', { id: 3n }), 200],
    ['trigger resolver with a schema', base('MSG_TYPE_TRIGGER_RESOLVER', { schema_id: 3n }), 400],
    ['gas and grant on any message', base('MSG_TYPE_STORE_DIGEST', { gas_limit: 5n, fee_granted: true }), 200],
  ])('%s is %i', (_, p, expected) => {
    expect(status(p as Record<string, unknown>)).toBe(expected)
  })
})
