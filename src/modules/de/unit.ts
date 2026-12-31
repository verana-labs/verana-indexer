import type { Handler, MsgHook, SeedCtx, SeedRecord } from '../../core/types'

// What one unit of the de module adds to it: its event handlers, message hooks and genesis seeding
export interface DeUnit {
  handlers: Record<string, Handler>
  msgHooks?: Record<string, MsgHook>
  // the fee deduction of a transaction: the `tx` event that carries `fee`, in the ante batch
  onFee?: Handler
  seed?: (appState: unknown, ctx: SeedCtx) => SeedRecord[] | Promise<SeedRecord[]>
  seedEffects?: (appState: unknown, ctx: SeedCtx) => void | Promise<void>
}

export function mergeUnits(
  units: DeUnit[]
): Required<Pick<DeUnit, 'handlers' | 'msgHooks'>> & Pick<DeUnit, 'seed' | 'seedEffects' | 'onFee'> {
  const handlers: Record<string, Handler> = {}
  const msgHooks: Record<string, MsgHook> = {}
  for (const unit of units) {
    for (const [key, handler] of Object.entries(unit.handlers)) {
      if (key in handlers) throw new Error(`de: handler ${key} given twice`)
      handlers[key] = handler
    }
    for (const [url, hook] of Object.entries(unit.msgHooks ?? {})) {
      if (url in msgHooks) throw new Error(`de: msg hook ${url} given twice`)
      msgHooks[url] = hook
    }
  }
  const fees = units.flatMap((u) => (u.onFee ? [u.onFee] : []))
  if (fees.length > 1) throw new Error('de: more than one fee handler')
  const seeders = units.flatMap((u) => (u.seed ? [u.seed] : []))
  const effects = units.flatMap((u) => (u.seedEffects ? [u.seedEffects] : []))
  return {
    handlers,
    msgHooks,
    onFee: fees[0],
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
