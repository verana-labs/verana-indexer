// The vpr_id the genesis carries, null when it has none
export function vprIdOfAppState(appState: unknown): string | null {
  const state = appState as { gf?: { network_governance?: { vpr_id?: unknown } | null } | null } | null | undefined
  const id = state?.gf?.network_governance?.vpr_id
  return typeof id === 'string' && id !== '' ? id : null
}

// What the node derives when a first genesis leaves vpr_id empty: the chain id without its -<n> ending
export const vprIdFromChainId = (chainId: string): string => chainId.replace(/-[1-9][0-9]*$/, '')

// The vpr_id of a first genesis
export const resolveVprId = (appState: unknown, chainId: string): string =>
  vprIdOfAppState(appState) ?? vprIdFromChainId(chainId)
