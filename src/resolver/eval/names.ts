import { str as text } from '../material/canonical'
import type { CredLocal } from './credential'
import type { Evaluator } from './evaluator'
import type { PairRef, ResolvedNames } from './types'

// Resolved Names of the entry's identifier. The three names need both relied-on credentials, each passing checks
// 1 to 5 and 7 to 9 (an expired digest counts as passing 7); checks 6, 10 and 11 leave them in place.
// The four members are null together when the names are null, and when nothing was evaluated for the identifier (not a
// DID, no DID Document in force); a credential that does not conform to its schema gives no names.
export async function resolvedNamesOf(ev: Evaluator, ref: PairRef): Promise<ResolvedNames> {
  const pe = await ev.pair(ref)
  const none: ResolvedNames = { service_name: null, controller_name: null, controller_kind: null, trusted: null }
  if (pe.local.notDid || !pe.local.inForce) return none
  const sc: CredLocal | null = pe.sc
  const idc: CredLocal | null = pe.idc
  if (pe.failure || !sc || !idc || !sc.namesPass || !idc.namesPass) return none
  const kind = idc.ecsKind === 'ORGANIZATION' ? 'ORGANIZATION' : idc.ecsKind === 'PERSONA' ? 'PERSONA' : null
  if (!kind) return none
  return {
    service_name: text(sc.cred.claims.name),
    controller_name: text(kind === 'ORGANIZATION' ? idc.cred.claims.legalName : idc.cred.claims.name),
    controller_kind: kind,
    trusted: await ev.trusted(ref),
  }
}
