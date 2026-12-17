import { buildRegistry, loadRegistry, type Registry } from '../../src/core/registry'
import type { ModuleDef } from '../../src/core/types'
import { slotHandlers } from '../../src/modules/de/slots'

const MODULE_PARAMS = 'MODULE_PARAMS'
const UPDATE_PARAMS = /\/update_(\w+_)?module_parameters$/

// A module as the first two milestones knew it: its params only. Its other events are skipped, its entities seed
// nothing and no hook or tick runs. The recordings then give the item counts and ids the M1 tests were written for.
function paramsOnly(mod: ModuleDef): ModuleDef {
  const handlers = Object.fromEntries(Object.entries(mod.handlers).filter(([key]) => UPDATE_PARAMS.test(key)))
  const dropped = Object.keys(mod.handlers).filter((key) => !(key in handlers))
  const seed = mod.seed
  return {
    ...mod,
    handlers,
    msgHooks: undefined,
    skips: [...mod.skips, ...dropped],
    // a seeder may write rows itself, so only a module with params keeps one
    seed:
      seed && mod.entities.some((e) => e.type === MODULE_PARAMS)
        ? async (appState, ctx) => (await seed(appState, ctx)).filter((r) => r.entityType === MODULE_PARAMS)
        : undefined,
    seedEffects: undefined,
    ticks: [],
    onRestart: undefined,
  }
}

// The de module keeps its slot handlers and the tx handler; the entity handlers of later milestones and the seed are off
function deSlotsOnly(mod: ModuleDef): ModuleDef {
  const keep = (key: string) => key in slotHandlers || key === 'sdk/tx'
  const handlers = Object.fromEntries(Object.entries(mod.handlers).filter(([key]) => keep(key)))
  const dropped = Object.keys(mod.handlers).filter((key) => !keep(key))
  return { ...mod, handlers, skips: [...mod.skips, ...dropped], seed: undefined }
}

const ENTITY_MODULES = new Set(['co', 'vs', 'group', 'poa', 'ec', 'cs', 'xr', 'gf', 'ac'])

// A module that keeps its handlers but seeds only its params, as the first milestones did
const SEED_PARAMS_ONLY = new Set(['ac', 'td'])

function seedParamsOnly(mod: ModuleDef): ModuleDef {
  const seed = mod.seed
  if (!seed) return mod
  return {
    ...mod,
    seed: async (appState, ctx) => (await seed(appState, ctx)).filter((r) => r.entityType === MODULE_PARAMS),
  }
}

// `modules` limits the switch-off to some of them: a test that writes the state of one module itself keeps the others
export async function loadM1Registry(modules: string[] = [...ENTITY_MODULES]): Promise<Registry> {
  const full = await loadRegistry()
  const off = new Set(modules)
  const seedless = new Set([...SEED_PARAMS_ONLY].filter((name) => !off.has(name)))
  return buildRegistry(
    full.modules.map((m) =>
      off.has(m.name) ? paramsOnly(m) : m.name === 'de' ? deSlotsOnly(m) : seedless.has(m.name) ? seedParamsOnly(m) : m
    )
  )
}
