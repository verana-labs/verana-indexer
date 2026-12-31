import type { GenesisKind } from '../types'

// An exported genesis carries the td gas price in native units; a first genesis does not
export function genesisKind(appState: unknown): GenesisKind {
  const td = (appState as { td?: unknown } | null | undefined)?.td
  if (td === null || typeof td !== 'object') return 'FIRST'
  const native = (td as Record<string, unknown>).network_gas_price_native
  return native !== undefined && native !== null ? 'EXPORTED' : 'FIRST'
}

// A first genesis starts a complete history; an exported one carries no earlier history
export const historyCompleteAt = (kind: GenesisKind): boolean => kind === 'FIRST'
