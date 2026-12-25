import { parseTimeNs } from '../../core/decode/time'
import { fieldOf } from '../../core/encode'
import { list, text, unsetTime, wholeSecondsNs } from '../_values'

const listOf = (appState: unknown, name: string) => list(fieldOf(fieldOf(appState, 'gf'), name))

// Ids of the versions created at genesis: the first network version and version 1 of each corporation
export function versionsAtGenesis(appState: unknown): Set<string> {
  const ids = new Set<string>()
  const network = fieldOf(fieldOf(appState, 'gf'), 'network_governance')
  const listed = fieldOf(network, 'network_governance_framework_versions')
  if (Array.isArray(listed) && listed.length > 0) ids.add(text(listed[0]))
  for (const v of listOf(appState, 'versions')) {
    const corporation = text(v.corporation_id)
    if (corporation !== '' && corporation !== '0' && Number(v.version) === 1) ids.add(text(v.id))
  }
  return ids
}

// A time of a version or document created at genesis: unset or equal to the genesis time becomes whole seconds of it
export function seedTime(value: unknown, genesisTimeNs: bigint, atGenesis: boolean): bigint | null {
  if (unsetTime(value)) return atGenesis ? wholeSecondsNs(genesisTimeNs) : null
  const ns = parseTimeNs(text(value))
  return atGenesis && ns === genesisTimeNs ? wholeSecondsNs(ns) : ns
}
