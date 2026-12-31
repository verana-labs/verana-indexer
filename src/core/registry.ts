import { existsSync, readdirSync, statSync } from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { type EntityDef, type Handler, type ModuleDef, type MsgHook, splitEventKey } from './types'

export interface ModuleLayout {
  dir: string
  ext: '.ts' | '.js'
}

export interface Registry {
  // sorted by name
  modules: ModuleDef[]
  // modules with a seeder, dependencies first
  seedOrder: ModuleDef[]
  // every def of an entity type; several only when each is a singleton with its own key
  entities: Map<string, EntityDef[]>
  handlers: Map<string, Handler>
  // message type URL to its hook
  msgHooks: Map<string, MsgHook>
  skips: Set<string>
  handler(key: string): Handler | undefined
  // the def of an entity type; fails when the type is shared, use defFor
  entity(type: string): EntityDef | undefined
  // the def of an entity type for a key: a singleton def matches its own key only; fails on ambiguity
  defFor(entityType: string, key: string): EntityDef | undefined
}

// what to do when a layout finds nothing
export const LAYOUT_HINT =
  'from the root of the repository, run a build with NODE_ENV=production and the sources with NODE_ENV=development'

export function defaultLayout(env: NodeJS.ProcessEnv = process.env, cwd: string = process.cwd()): ModuleLayout {
  if (env.NODE_ENV === 'production') return { dir: path.join(cwd, 'dist', 'src', 'modules'), ext: '.js' }
  return { dir: path.join(cwd, 'src', 'modules'), ext: '.ts' }
}

// <dir>/<name>/index<ext> for every subdirectory, sorted; `_` and `.` prefixes are ignored
export function discoverModuleFiles(layout: ModuleLayout): { name: string; file: string }[] {
  if (!existsSync(layout.dir)) return []
  const found: { name: string; file: string }[] = []
  for (const name of readdirSync(layout.dir).sort()) {
    if (name.startsWith('_') || name.startsWith('.')) continue
    const sub = path.join(layout.dir, name)
    if (!statSync(sub).isDirectory()) continue
    const file = path.join(sub, `index${layout.ext}`)
    if (!existsSync(file)) throw new Error(`module ${name}: no index${layout.ext} in ${sub}`)
    found.push({ name, file })
  }
  return found
}

const specifier = (file: string): string => (process.platform === 'win32' ? pathToFileURL(file).href : file)

export type ModuleLoader = (file: string) => Promise<unknown>

const importModule: ModuleLoader = (file) => import(specifier(file))

export async function loadModules(layout: ModuleLayout, loader: ModuleLoader = importModule): Promise<ModuleDef[]> {
  const defs: ModuleDef[] = []
  for (const { name, file } of discoverModuleFiles(layout)) {
    const loaded = (await loader(file)) as { default?: ModuleDef } | undefined
    const def = loaded?.default
    if (!def || typeof def !== 'object') throw new Error(`module ${name}: ${file} has no default export`)
    if (def.name !== name) throw new Error(`module ${name}: definition is named "${def.name}"`)
    defs.push(def)
  }
  return defs
}

// Dependencies first; ties by name. A cycle is an error naming it.
export function topologicalOrder(defs: ModuleDef[]): ModuleDef[] {
  const byName = new Map(defs.map((d) => [d.name, d]))
  const state = new Map<string, 'visiting' | 'done'>()
  const order: ModuleDef[] = []
  const stack: string[] = []

  const visit = (name: string): void => {
    const seen = state.get(name)
    if (seen === 'done') return
    if (seen === 'visiting') {
      const from = stack.indexOf(name)
      throw new Error(`seedAfter cycle: ${[...stack.slice(from), name].join(' -> ')}`)
    }
    state.set(name, 'visiting')
    stack.push(name)
    const def = byName.get(name) as ModuleDef
    for (const dep of [...new Set(def.seedAfter)].sort()) visit(dep)
    stack.pop()
    state.set(name, 'done')
    order.push(def)
  }

  for (const name of [...byName.keys()].sort()) visit(name)
  return order
}

export function buildRegistry(input: ModuleDef[]): Registry {
  const modules = [...input].sort((a, b) => a.name.localeCompare(b.name))
  const names = new Set<string>()
  for (const def of modules) {
    if (names.has(def.name)) throw new Error(`module ${def.name} registered twice`)
    names.add(def.name)
  }

  const entities = new Map<string, EntityDef[]>()
  const entityOwner = new Map<string, string>()
  const tables = new Map<string, string>()
  const handlers = new Map<string, Handler>()
  const handlerOwner = new Map<string, string>()
  const msgHooks = new Map<string, MsgHook>()
  const hookOwner = new Map<string, string>()
  const skips = new Map<string, string>()
  for (const def of modules) {
    for (const entity of def.entities) {
      const typeOwner = entityOwner.get(entity.type)
      const siblings = entities.get(entity.type) ?? []
      if (typeOwner) {
        const shared = entity.key.singleton !== undefined && siblings.every((e) => e.key.singleton !== undefined)
        if (!shared) throw new Error(`entity type ${entity.type} defined in ${typeOwner} and ${def.name}`)
        if (siblings.some((e) => e.key.singleton === entity.key.singleton))
          throw new Error(`entity type ${entity.type} singleton ${entity.key.singleton} defined twice`)
      }
      const tableUser = tables.get(entity.table)
      if (tableUser) throw new Error(`table ${entity.table} used by ${tableUser} and ${def.name}`)
      entities.set(entity.type, [...siblings, entity])
      tables.set(entity.table, def.name)
      entityOwner.set(entity.type, def.name)
    }
    for (const [key, handler] of Object.entries(def.handlers)) {
      if (!splitEventKey(key)) throw new Error(`module ${def.name}: handler key "${key}" is not <module>/<type>`)
      const owner = handlerOwner.get(key)
      if (owner) throw new Error(`handler ${key} registered by ${owner} and ${def.name}`)
      handlers.set(key, handler)
      handlerOwner.set(key, def.name)
    }
    for (const [typeUrl, hook] of Object.entries(def.msgHooks ?? {})) {
      if (!/^\/[A-Za-z0-9_.]+$/.test(typeUrl))
        throw new Error(`module ${def.name}: msg hook "${typeUrl}" is not a type URL`)
      const owner = hookOwner.get(typeUrl)
      if (owner) throw new Error(`msg hook ${typeUrl} registered by ${owner} and ${def.name}`)
      msgHooks.set(typeUrl, hook)
      hookOwner.set(typeUrl, def.name)
    }
    for (const key of def.skips) {
      if (!splitEventKey(key)) throw new Error(`module ${def.name}: skip key "${key}" is not <module>/<type>`)
      skips.set(key, def.name)
    }
  }

  for (const [key, owner] of skips) {
    const handledBy = handlerOwner.get(key)
    if (handledBy) throw new Error(`event ${key} is skipped by ${owner} and handled by ${handledBy}`)
  }

  for (const def of modules) {
    for (const dep of def.seedAfter) {
      if (!names.has(dep)) throw new Error(`module ${def.name}: seedAfter names unknown module ${dep}`)
    }
  }
  const seedOrder = topologicalOrder(modules).filter((d) => d.seed)

  return {
    modules,
    seedOrder,
    entities,
    handlers,
    msgHooks,
    skips: new Set(skips.keys()),
    handler: (key) => handlers.get(key),
    entity: (type) => {
      const defs = entities.get(type)
      if (defs && defs.length > 1) throw new Error(`entity type ${type} is shared by ${defs.length} defs, use defFor`)
      return defs?.[0]
    },
    defFor: (entityType, key) => {
      const found = (entities.get(entityType) ?? []).filter(
        (e) => e.key.singleton === undefined || e.key.singleton === key
      )
      if (found.length > 1) throw new Error(`entity type ${entityType} key ${key} matches ${found.length} defs`)
      return found[0]
    },
  }
}

export async function loadRegistry(layout: ModuleLayout = defaultLayout(), loader?: ModuleLoader): Promise<Registry> {
  return buildRegistry(await loadModules(layout, loader))
}
