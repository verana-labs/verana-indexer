// AccreditationRole in the chain's numeric order (verana.td.v1.AccreditationRole 1..6)
export const ACCREDITATION_ROLES = [
  'ISSUER',
  'VERIFIER',
  'ISSUER_GRANTOR',
  'VERIFIER_GRANTOR',
  'ECOSYSTEM',
  'HOLDER',
] as const

export type AccreditationRole = (typeof ACCREDITATION_ROLES)[number]

export const ONBOARDING_STATES = ['PENDING', 'VALIDATED'] as const

// end_reason per entity (spec "Deleted and Expired Entries")
export const ACCREDITATION_END_REASONS = ['REVOKED', 'SLASHED', 'EXPIRED', 'WITHDRAWN', 'GENESIS_REMOVED'] as const
export const PARTICIPATION_END_REASONS = ['EMPTIED', 'GENESIS_REMOVED'] as const

const BY_NAME = new Map<string, AccreditationRole>(ACCREDITATION_ROLES.map((r) => [r, r]))

// The role name of a name or of the number 1..6; null for anything else (0 is unspecified)
export function roleName(value: unknown): AccreditationRole | null {
  if (typeof value === 'string') {
    const named = BY_NAME.get(value)
    if (named) return named
    if (!/^\d+$/.test(value)) return null
    return ACCREDITATION_ROLES[Number(value) - 1] ?? null
  }
  if (typeof value === 'number' || typeof value === 'bigint') return ACCREDITATION_ROLES[Number(value) - 1] ?? null
  return null
}

// SQL that ranks a role column in the numeric order, for ORDER BY and range filters
export const roleOrderSql = (column: string): string =>
  `CASE ${column} ${ACCREDITATION_ROLES.map((r, i) => `WHEN '${r}' THEN ${i + 1}`).join(' ')} ELSE 0 END`
