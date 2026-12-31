import type { BlockCtx, ModuleDef, SeedCtx, Segment, TickSource } from '../../../core/types'

// What a unit adds to the accreditation module besides its handlers: seed effects, a restart step and tick sources.
// Each unit owns one file and the merge below joins them, so no unit edits a file of another.
export interface DerivedPart {
  seedEffects?: (appState: unknown, ctx: SeedCtx) => void | Promise<void>
  onRestart?: (ctx: BlockCtx, segment: Segment) => void | Promise<void>
  ticks?: TickSource[]
}

export interface MergedDerived {
  seedEffects: NonNullable<ModuleDef['seedEffects']>
  onRestart: NonNullable<ModuleDef['onRestart']>
  ticks: TickSource[]
}

// Seed effects and restart steps run in the order of the parts; a tick source named twice is an error
export function mergeDerivedParts(parts: DerivedPart[]): MergedDerived {
  const ticks = parts.flatMap((p) => p.ticks ?? [])
  const names = new Set<string>()
  for (const t of ticks) {
    if (names.has(t.name)) throw new Error(`ac: tick source ${t.name} given twice`)
    names.add(t.name)
  }
  return {
    ticks,
    seedEffects: async (appState, ctx) => {
      for (const p of parts) await p.seedEffects?.(appState, ctx)
    },
    onRestart: async (ctx, segment) => {
      for (const p of parts) await p.onRestart?.(ctx, segment)
    },
  }
}
