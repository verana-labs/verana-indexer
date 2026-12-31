import { describe, expect, test } from '@jest/globals'
import { durationSeconds } from '../../../../src/modules/_values'
import { ECS_DIGESTS } from '../../../../src/modules/cs/json_schema'
import { computedOnce, fieldsOfExport, fieldsOfMessage, optionalUint32 } from '../../../../src/modules/cs/values'

describe('durationSeconds (S3, S5)', () => {
  test('a duration of every form is whole seconds', () => {
    const cases: [unknown, number][] = [
      [undefined, 0],
      [null, 0],
      ['', 0],
      ['0s', 0],
      ['3600s', 3600],
      ['3600.000s', 3600],
      ['3600', 3600],
      [60, 60],
      [{ seconds: 90n, nanos: 0 }, 90],
      [{ nanos: 0 }, 0],
    ]
    for (const [input, want] of cases) expect(durationSeconds(input)).toBe(BigInt(want))
  })

  test('a value that is not whole seconds is refused', () => {
    expect(() => durationSeconds('1.5s')).toThrow()
    expect(() => durationSeconds('abc')).toThrow()
  })
})

describe('optionalUint32 (S3)', () => {
  test.each([
    [undefined, 0],
    [null, 0],
    [{}, 0],
    [{ value: 0 }, 0],
    [{ value: 365 }, 365],
    [7, 7],
  ])('%j is %s', (input, want) => {
    expect(optionalUint32(input)).toBe(want)
  })
})

const doc = (extra: string): string =>
  `{"$id":"vpr:verana:c:cs:1","$schema":"https://json-schema.org/draft/2020-12/schema","description":"d","title":"t"${extra}}`

describe('computedOnce (S12-S15)', () => {
  test('takes $id, title and description from the top level and the digest from the rest', () => {
    const a = computedOnce(doc(''))
    expect(a).toMatchObject({ json_schema_id: 'vpr:verana:c:cs:1', title: 't', description: 'd', ecs_kind: null })
    expect(a.json_schema_digest_sri).toMatch(/^sha384-[A-Za-z0-9+/]{64}$/)
    const other = computedOnce(doc('').replace('vpr:verana:c:cs:1', 'vpr:verana:z:cs:9'))
    expect(other.json_schema_digest_sri).toBe(a.json_schema_digest_sri)
    expect(other.json_schema_id).toBe('vpr:verana:z:cs:9')
  })

  test('a nested $id does not count', () => {
    const a = computedOnce(doc(',"properties":{"$id":"x"}'))
    expect(a.json_schema_id).toBe('vpr:verana:c:cs:1')
    expect(a.json_schema_digest_sri).not.toBe(computedOnce(doc('')).json_schema_digest_sri)
  })

  test('S15 the five essential digests give their kind', () => {
    for (const [kind, digest] of Object.entries(ECS_DIGESTS)) {
      expect(digest).toMatch(/^sha384-/)
      expect(kind).toMatch(/^(SERVICE|ORGANIZATION|PERSONA|USER_AGENT|BADGE)$/)
    }
  })

  test('no $id string, title or description is refused', () => {
    expect(() => computedOnce('{"title":"t","description":"d"}')).toThrow()
    expect(() => computedOnce('{"$id":"x","description":"d"}')).toThrow()
    expect(() => computedOnce('{"$id":"x","title":"t","description":3}')).toThrow()
  })
})

describe('fieldsOfMessage and fieldsOfExport (S3, S20, S22)', () => {
  const message = {
    ecosystemId: '8',
    issuerOnboardingMode: 2,
    verifierOnboardingMode: 1,
    holderOnboardingMode: 1,
    pricingAssetType: 2,
    pricingAsset: 'uvna',
    digestAlgorithm: 'sha384',
    verifierCredentialSchemaIds: ['4'],
    subjectKind: 2,
    credentialFormat: 2,
    credentialAnchoring: 0,
  }

  test('an enum the decoder leaves out is its zero value; the periods default to 0', () => {
    const f = fieldsOfMessage(message, undefined)
    expect(f).toMatchObject({
      ecosystem_id: 8n,
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
      presentation_mode: 'PRESENTATION_MODE_UNSPECIFIED',
      credential_anchoring: 'CREDENTIAL_ANCHORING_UNSPECIFIED',
      pricing_asset_type: 'COIN',
      presentation_validity_period: 0n,
      issuer_grantor_accreditation_validity_period: 0,
      verifier_credential_schema_ids: ['4'],
    })
  })

  test('S34 the anchoring of the event wins', () => {
    expect(fieldsOfMessage(message, 'CREDENTIAL_ANCHORING_NO_DIGEST').credential_anchoring).toBe(
      'CREDENTIAL_ANCHORING_NO_DIGEST'
    )
  })

  test('a pricing asset type the node never sends is refused', () => {
    expect(() => fieldsOfMessage({ ...message, pricingAssetType: 1 }, undefined)).toThrow()
  })

  test('the export keeps names, periods, archived and root ids', () => {
    const f = fieldsOfExport({
      ecosystem_id: '3',
      archived: true,
      presentation_validity_period: '3600s',
      pricing_asset_type: 'FIAT',
      pricing_asset: 'USD',
      digest_algorithm: 'sha512',
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
      verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
      holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
      subject_kind: 'SUBJECT_KIND_PERSON',
      presentation_mode: 'PRESENTATION_MODE_UNSPECIFIED',
      credential_format: 'CREDENTIAL_FORMAT_SD_JWT',
      credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      issuer_accreditation_validity_period: 5,
      verifier_credential_schema_ids: ['1', '2'],
      root_accreditation_ids: ['9'],
    })
    expect(f).toMatchObject({
      ecosystem_id: 3n,
      archived: true,
      presentation_validity_period: 3600n,
      pricing_asset_type: 'FIAT',
      credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      issuer_accreditation_validity_period: 5,
      holder_accreditation_validity_period: 0,
      verifier_credential_schema_ids: ['1', '2'],
      root_accreditation_ids: ['9'],
    })
  })
})
