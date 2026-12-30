import { expect, test } from '@jest/globals'
import { issuerAuthorization } from '../../../../src/resolver/eval/authorization'

const ns = (iso: string): bigint => BigInt(Date.parse(iso)) * 1_000_000n
const NOON = ns('2026-01-01T12:00:00Z')

// The end date of an issuer whose only entry was validated at `from` and revoked at `deletedAt`
async function endOf(from: bigint, deletedAt: bigint): Promise<bigint | null> {
  const entry = {
    id: '9',
    vsId: '2',
    schemaId: '1',
    role: 'ISSUER',
    effectiveFrom: from,
    effectiveUntil: null,
    deleted: true,
    deletedAt,
    recognized: false,
    excludedAbove: false,
  }
  const cx = {
    time: NOON,
    schema: async () => ({
      id: '1',
      ecosystemId: '4',
      credentialAnchoring: 'CREDENTIAL_ANCHORING_NO_DIGEST',
      issuerOnboardingMode: 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS',
    }),
    rows: async () => [
      { vsId: '2', corporationId: '2', vid: 'did:web:a', acquiredAt: 0n, replacedAt: null, transitionUntil: null },
    ],
    accreditationsOf: async () => [entry],
    participationExcluded: async () => false,
    corporationExcluded: async () => false,
    acceptance: async () => ({ isController: true, outcome: 'accepted', acceptanceDeadline: null }),
  }
  const pair = { ref: { did: 'did:web:a', vsId: '2' }, failure: null, expiresAt: null }
  const out = await issuerAuthorization({ cx, trusted: async () => true } as never, pair as never, '1')
  expect(out?.failure?.code).toBe('ISSUER_NOT_AUTHORIZED')
  return out?.expiresAtTime ?? null
}

test('an entry validated and revoked in one block gives no date, whatever the fraction of its block time', async () => {
  const from = ns('2026-01-01T10:00:00Z')
  expect(await endOf(from, from + 734_000_000n)).toBeNull()
  expect(await endOf(from, from)).toBeNull()
  const later = from + 5_912_000_000n
  expect(await endOf(from, later)).toBe(later)
})
