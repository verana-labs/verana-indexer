import { existsSync, readdirSync } from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import type { Route } from './route'

export interface RouteLayout {
  // src or dist/src
  root: string
  ext: '.ts' | '.js'
}

export function defaultRouteLayout(env: NodeJS.ProcessEnv = process.env, cwd: string = process.cwd()): RouteLayout {
  if (env.NODE_ENV === 'production') return { root: path.join(cwd, 'dist', 'src'), ext: '.js' }
  return { root: path.join(cwd, 'src'), ext: '.ts' }
}

// src/api/indexer/*.route and src/modules/*/routes, sorted; `_` and `.` prefixes are ignored
export function discoverRouteFiles(layout: RouteLayout): string[] {
  const files: string[] = []
  const indexerDir = path.join(layout.root, 'api', 'indexer')
  if (existsSync(indexerDir)) {
    for (const name of readdirSync(indexerDir).sort()) {
      if (name.startsWith('_') || name.startsWith('.')) continue
      if (name.endsWith(`.route${layout.ext}`)) files.push(path.join(indexerDir, name))
    }
  }
  const modulesDir = path.join(layout.root, 'modules')
  if (existsSync(modulesDir)) {
    for (const name of readdirSync(modulesDir).sort()) {
      if (name.startsWith('_') || name.startsWith('.')) continue
      const file = path.join(modulesDir, name, `routes${layout.ext}`)
      if (existsSync(file)) files.push(file)
    }
  }
  return files
}

export type RouteLoader = (file: string) => Promise<unknown>

const specifier = (file: string): string => (process.platform === 'win32' ? pathToFileURL(file).href : file)
const importFile: RouteLoader = (file) => import(specifier(file))

// A file default-exports one route or a list of them
export async function loadRoutes(
  layout: RouteLayout = defaultRouteLayout(),
  loader: RouteLoader = importFile
): Promise<Route[]> {
  const routes: Route[] = []
  for (const file of discoverRouteFiles(layout)) {
    const loaded = (await loader(file)) as { default?: Route | Route[] } | undefined
    const exported = loaded?.default
    if (!exported) throw new Error(`${file} has no default export`)
    routes.push(...(Array.isArray(exported) ? exported : [exported]))
  }
  buildRouteTable(routes)
  return routes
}

// Path to route; a path defined twice fails the start
export function buildRouteTable(routes: Route[]): Map<string, Route> {
  const table = new Map<string, Route>()
  for (const route of routes) {
    if (table.has(route.path)) throw new Error(`route ${route.path} is defined twice`)
    table.set(route.path, route)
  }
  return table
}
