// Events of M2 no unit handles yet, skipped meanwhile. A unit that adds a handler removes its key here; a key both
// handled and listed fails the registry.
export const M2_TODO: Record<string, string[]> = {}

export const m2Todo = (module: string): string[] => M2_TODO[module] ?? []
