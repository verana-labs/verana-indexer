// Fields the earlier suites check against an older milestone: served from M5a1 and M5a2 on
export const M5A1_SERVED: Record<string, string[]> = {
  VerifiableService: ['roles'],
  Ecosystem: ['participant_corporations', 'barred_corporations'],
  CredentialSchema: ['root_accreditation_ids'],
  Corporation: ['trust_deposit'],
  CheckAcceptance: ['barred_in_ecosystem', 'may_act'],
}

// The exchange counters and the mint link, served from M6 on
const M6_SERVED: Record<string, string[]> = {
  VerifiableService: ['issued', 'verified'],
  Ecosystem: ['issued', 'verified'],
  CredentialSchema: ['issued', 'verified'],
  Accreditation: ['issued', 'verified'],
  Mint: ['exchange_id'],
}

// The fields of M5b: counters, accreditation state and flags, creation path, action arrays, active root
const ROLES = ['', '_ecosystem', '_issuer_grantor', '_issuer', '_verifier_grantor', '_verifier', '_holder']
const family = (name: string, roles = ROLES): string[] => roles.map((r) => `${name}${r}`)
export const M5B_SERVED: Record<string, string[]> = {
  Ecosystem: [...family('accreditations'), ...family('participations'), 'tu', 'ecosystem_slash_events', 'fiat_value'],
  CredentialSchema: [
    ...family('accreditations'),
    ...family('participations'),
    'tu',
    'ecosystem_slash_events',
    'active_root_accreditation_id',
  ],
  Corporation: [...family('accreditations'), ...family('participations'), 'pending_validations'],
  Accreditation: [
    ...family('accreditations'),
    'tu',
    'ecosystem_slash_events',
    ...family(
      'children',
      ROLES.filter((r) => r !== '_ecosystem')
    ),
    'accreditation_state',
    'renewal_pending',
    'active',
    'recognized',
    'excluded_above',
    'barred',
    'creation_path',
    'corporation_available_actions',
    'validator_available_actions',
    'controller_available_actions',
  ],
}

// The resolved names and the trust data, served from M8 on
const TRUST_NAMES = ['resolved_names', 'trust_data']
const TRUST_SERVED: Record<string, string[]> = {
  VerifiableService: TRUST_NAMES,
  Corporation: TRUST_NAMES,
  Ecosystem: TRUST_NAMES,
  Accreditation: TRUST_NAMES,
}

const later = (object: string): string[] => [
  ...(M5B_SERVED[object] ?? []),
  ...(M6_SERVED[object] ?? []),
  ...(TRUST_SERVED[object] ?? []),
]

const drop = (body: unknown, names: string[]): unknown => {
  if (names.length === 0 || body === null || typeof body !== 'object' || Array.isArray(body)) return body
  return Object.fromEntries(Object.entries(body).filter(([k]) => !names.includes(k)))
}

export const withoutM6 = (object: string, body: unknown): unknown => drop(body, later(object))

// Only the exchange counters and the mint link: the counters of accreditations stay to be compared
export const withoutExchange = (object: string, body: unknown): unknown =>
  drop(body, [...(M6_SERVED[object] ?? []), ...(TRUST_SERVED[object] ?? [])])

export const withoutM5a1 = (object: string, body: unknown): unknown =>
  drop(body, [...(M5A1_SERVED[object] ?? []), ...later(object)])
