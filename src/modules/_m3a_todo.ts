// Events of M3a no unit handles yet, skipped meanwhile. A unit that adds a handler removes its keys here; a key both
// handled and listed fails the registry.
export const M3A_TODO: Record<string, string[]> = {
  ec: [],
  cs: [],
  xr: [],
}

export const m3aTodo = (module: string): string[] => M3A_TODO[module] ?? []
