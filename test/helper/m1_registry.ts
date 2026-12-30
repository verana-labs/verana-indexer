import { buildRegistry, loadRegistry, type Registry } from '../../src/core/registry'
import type { ModuleDef } from '../../src/core/types'
import { seedDeParams } from '../../src/modules/de/params'
import { slotHandlers } from '../../src/modules/de/slots'
import { tdCloseEpochParams } from '../../src/modules/td/params'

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

// The de module keeps its params, slot handlers and tx handler; the entity handlers and seed of later milestones are off
function deSlotsOnly(mod: ModuleDef): ModuleDef {
  const keep = (key: string) => UPDATE_PARAMS.test(key) || key in slotHandlers || key === 'sdk/tx'
  const handlers = Object.fromEntries(Object.entries(mod.handlers).filter(([key]) => keep(key)))
  const dropped = Object.keys(mod.handlers).filter((key) => !keep(key))
  return { ...mod, handlers, skips: [...mod.skips, ...dropped], seed: async (appState) => seedDeParams(appState) }
}

// The td module of the first milestones: the parameters and the epoch close. The ledger handlers read the entries and
// schemas of the modules that are off here, so they are skipped.
const TD_KEPT = new Set(['td/close_epoch'])

function tdWithoutLedger(mod: ModuleDef): ModuleDef {
  const keep = (key: string) => UPDATE_PARAMS.test(key) || TD_KEPT.has(key)
  const handlers = Object.fromEntries(Object.entries(mod.handlers).filter(([key]) => keep(key)))
  const dropped = Object.keys(mod.handlers).filter((key) => !keep(key))
  return { ...mod, handlers, skips: [...mod.skips, ...dropped] }
}

const ENTITY_MODULES = new Set(['co', 'vs', 'group', 'poa', 'ec', 'cs', 'xr', 'gf', 'ac', 'di', 'ex', 'ds'])

// A module that keeps its handlers but seeds only its params, as the first milestones did
const SEED_PARAMS_ONLY = new Set(['ac', 'td'])

// The td close writes the Epoch row and the state too; here it only applies the rate, as in the first milestones
const withoutEpochs = (mod: ModuleDef): ModuleDef =>
  mod.name === 'td'
    ? { ...mod, handlers: { ...mod.handlers, 'td/close_epoch': tdCloseEpochParams }, seedEffects: undefined }
    : mod

function seedParamsOnly(full: ModuleDef): ModuleDef {
  const mod = withoutEpochs(full)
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
      off.has(m.name)
        ? paramsOnly(m)
        : m.name === 'de'
          ? deSlotsOnly(m)
          : seedless.has(m.name)
            ? seedParamsOnly(m.name === 'td' ? tdWithoutLedger(m) : m)
            : m
    )
  )
}
