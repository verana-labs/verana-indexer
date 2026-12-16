import { PENDING_EVENTS } from './events'

// Event keys of a module that no later milestone has built yet; a handled key is no longer pending
export function pendingSkips(module: string, handlers: Record<string, unknown> = {}): string[] {
  return (PENDING_EVENTS[module] ?? []).filter((key) => !(key in handlers))
}
