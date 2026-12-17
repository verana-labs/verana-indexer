// Fields the earlier suites check against an older milestone: served from M5a1 and M5a2 on
export const M5A1_SERVED: Record<string, string[]> = {
  VerifiableService: ['roles'],
  Ecosystem: ['participant_corporations', 'barred_corporations'],
  CredentialSchema: ['root_accreditation_ids'],
  Corporation: ['trust_deposit'],
  CheckAcceptance: ['barred_in_ecosystem', 'may_act'],
}

export function withoutM5a1(object: string, body: unknown): unknown {
  const served = M5A1_SERVED[object]
  if (!served || body === null || typeof body !== 'object' || Array.isArray(body)) return body
  return Object.fromEntries(Object.entries(body).filter(([k]) => !served.includes(k)))
}
