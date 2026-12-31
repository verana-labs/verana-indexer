import type { EvalCx } from './context'
import type { AccreditationRole, AccreditationRow } from './types'

export interface Exclusion {
  position: 'ISSUER' | 'HOLDER' | 'VALIDATOR'
  kind: 'PARTICIPATION' | 'CORPORATION'
  corporationId: string
  vsId: string | null
  schemaId: string | null
  role: AccreditationRole | null
  accreditationId: string | null
  // found above the entry (excluded_above) and not in the position's own participation or corporation
  above: boolean
}

// The participation and the corporation of an entry, as an ISSUER or HOLDER position
export async function participationExclusions(
  cx: EvalCx,
  position: 'ISSUER' | 'HOLDER',
  vsId: string,
  corporationId: string,
  schemaId: string | null,
  role: AccreditationRole,
  accreditationId: string | null
): Promise<Exclusion[]> {
  const out: Exclusion[] = []
  if (schemaId !== null && (await cx.participationExcluded(vsId, schemaId, role))) {
    out.push({ position, kind: 'PARTICIPATION', corporationId, vsId, schemaId, role, accreditationId, above: false })
  }
  if (await cx.corporationExcluded(corporationId)) {
    out.push({
      position,
      kind: 'CORPORATION',
      corporationId,
      vsId: null,
      schemaId: null,
      role: null,
      accreditationId,
      above: false,
    })
  }
  return out
}

// excluded_above of an entry: the position VALIDATOR (of an ISSUER entry) or HOLDER. The item names what the walk met
// first, found through the ancestor entry it met it at.
export function aboveExclusion(
  position: 'VALIDATOR' | 'HOLDER',
  acc: AccreditationRow,
  corporationId: string
): Exclusion {
  const kind = acc.excludedAboveKind ?? 'PARTICIPATION'
  const at = acc.excludedAboveAt ?? acc
  return {
    position,
    kind,
    corporationId: acc.excludedAboveAt?.corporationId ?? corporationId,
    vsId: kind === 'PARTICIPATION' ? at.vsId : null,
    schemaId: kind === 'PARTICIPATION' ? at.schemaId : null,
    role: kind === 'PARTICIPATION' ? at.role : null,
    accreditationId: at.id,
    above: true,
  }
}
