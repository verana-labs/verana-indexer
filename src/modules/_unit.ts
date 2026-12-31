import type { Handler, ModuleDef, MsgHook, SeedCtx, SeedRecord } from '../core/types'

// What one unit adds to a module: its event handlers, message hooks, genesis seeding and restart step. A module that
// is built by several units merges them, so that no unit edits a file of another.
export interface ModuleUnit {
  handlers: Record<string, Handler>
  msgHooks?: Record<string, MsgHook>
  seed?: (appState: unknown, ctx: SeedCtx) => SeedRecord[] | Promise<SeedRecord[]>
  seedEffects?: (appState: unknown, ctx: SeedCtx) => void | Promise<void>
  onRestart?: ModuleDef['onRestart']
}

export type MergedUnits = Required<Pick<ModuleUnit, 'handlers' | 'msgHooks' | 'seed' | 'seedEffects'>> &
  Pick<ModuleUnit, 'onRestart'>

// A handler or hook given by two units, or two restart steps, is an error naming the module
export function mergeModuleUnits(module: string, units: ModuleUnit[]): MergedUnits {
  const handlers: Record<string, Handler> = {}
  const msgHooks: Record<string, MsgHook> = {}
  for (const unit of units) {
    for (const [key, handler] of Object.entries(unit.handlers)) {
      if (key in handlers) throw new Error(`${module}: handler ${key} given twice`)
      handlers[key] = handler
    }
    for (const [url, hook] of Object.entries(unit.msgHooks ?? {})) {
      if (url in msgHooks) throw new Error(`${module}: msg hook ${url} given twice`)
      msgHooks[url] = hook
    }
  }
  const restarts = units.flatMap((u) => (u.onRestart ? [u.onRestart] : []))
  if (restarts.length > 1) throw new Error(`${module}: more than one restart step`)
  const seeders = units.flatMap((u) => (u.seed ? [u.seed] : []))
  const effects = units.flatMap((u) => (u.seedEffects ? [u.seedEffects] : []))
  return {
    handlers,
    msgHooks,
    onRestart: restarts[0],
    seed: async (appState, ctx) => {
      const out: SeedRecord[] = []
      for (const seeder of seeders) out.push(...(await seeder(appState, ctx)))
      return out
    },
    seedEffects: async (appState, ctx) => {
      for (const effect of effects) await effect(appState, ctx)
    },
  }
}
