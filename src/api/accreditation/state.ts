import type { StateReads } from '../../modules/ac/derived'
import type { Body } from '../framework'

// The state fields of the Accreditation objects of a response: the flags and the creation path of each entry at the
// response block, by entry id
export async function stateFieldsOf(reads: StateReads, entryIds: number[]): Promise<Map<number, Body>> {
  const flags = await reads.flagsOf(entryIds)
  const paths = await reads.pathsOf(entryIds)
  const out = new Map<number, Body>()
  for (const [id, f] of flags) {
    out.set(id, {
      accreditation_state: f.accreditation_state,
      renewal_pending: f.renewal_pending,
      active: f.active,
      recognized: f.recognized,
      excluded_above: f.excluded_above,
      barred: f.barred,
      creation_path: paths.get(id) ?? null,
    })
  }
  return out
}
