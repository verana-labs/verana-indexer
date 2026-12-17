const text = (v: unknown): string | null => (typeof v === 'string' && v !== '' ? v : null)

const at = (root: unknown, ...path: string[]): unknown => {
  let cur = root
  for (const name of path) {
    if (cur === null || typeof cur !== 'object') return undefined
    cur = (cur as Record<string, unknown>)[name]
  }
  return cur
}

// The vpr_id the genesis carries, null when it has none (the pinned node has none)
export function vprIdOfAppState(appState: unknown): string | null {
  return (
    text(at(appState, 'vpr_id')) ??
    text(at(appState, 'global_variables', 'vpr_id')) ??
    text(at(appState, 'gf', 'network_governance', 'vpr_id'))
  )
}

// app_state value, else the configured one, else `fallback` (the stored id, or the chain id of the first segment)
export function resolveVprId(appState: unknown, configured: string | undefined, fallback: string): string {
  return vprIdOfAppState(appState) ?? text(configured) ?? fallback
}
