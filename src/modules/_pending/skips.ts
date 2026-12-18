import { PENDING_EVENTS } from './events'
import { DE_FOREIGN_EVENTS } from './foreign'

// Event keys of a module that no later milestone has built yet; a handled key is no longer pending. The events the de
// module handles for another module are skipped by it until it does.
export function pendingSkips(module: string, handlers: Record<string, unknown> = {}): string[] {
  return (PENDING_EVENTS[module] ?? []).filter((key) => !(key in handlers) && !DE_FOREIGN_EVENTS.includes(key))
}
