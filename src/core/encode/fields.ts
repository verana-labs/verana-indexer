export const camel = (name: string): string => name.replace(/_([a-z0-9])/g, (_, c: string) => c.toUpperCase())

// Reads a field of a decoded value or node JSON by its snake_case name, falling back to camelCase
export function fieldOf(value: unknown, name: string): unknown {
  if (value === null || typeof value !== 'object') return undefined
  const rec = value as Record<string, unknown>
  return rec[name] ?? rec[camel(name)]
}
