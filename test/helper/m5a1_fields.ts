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

const drop = (body: unknown, names: string[]): unknown => {
  if (names.length === 0 || body === null || typeof body !== 'object' || Array.isArray(body)) return body
  return Object.fromEntries(Object.entries(body).filter(([k]) => !names.includes(k)))
}

export const withoutM6 = (object: string, body: unknown): unknown => drop(body, M6_SERVED[object] ?? [])

export const withoutM5a1 = (object: string, body: unknown): unknown =>
  drop(body, [...(M5A1_SERVED[object] ?? []), ...(M6_SERVED[object] ?? [])])
