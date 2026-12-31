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

// src/api/{indexer,verifiable-trust,trqp}/*.route and src/modules/*/routes, sorted; `_` and `.` prefixes are ignored
export function discoverRouteFiles(layout: RouteLayout): string[] {
  const files: string[] = []
  for (const dir of ['indexer', 'verifiable-trust', 'trqp']) {
    const routeDir = path.join(layout.root, 'api', dir)
    if (!existsSync(routeDir)) continue
    for (const name of readdirSync(routeDir).sort()) {
      if (name.startsWith('_') || name.startsWith('.')) continue
      if (name.endsWith(`.route${layout.ext}`)) files.push(path.join(routeDir, name))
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

// Route paths to routes. A path with `{name}` segments is a template: the exact paths win over the templates, and two
// templates that could match one path fail the start
export class RouteTable extends Map<string, Route> {
  private readonly templates: Route[] = []

  add(route: Route): void {
    if (this.has(route.path)) throw new Error(`route ${route.path} is defined twice`)
    if (route.pathParams.length > 0) {
      for (const other of this.templates) {
        if (overlaps(route, other)) throw new Error(`routes ${route.path} and ${other.path} match the same paths`)
      }
      this.templates.push(route)
    }
    this.set(route.path, route)
  }

  // The route of a request path and its segments (raw, split on `/`)
  match(path: string): { route: Route; segments: string[] } | null {
    const segments = path.split('/')
    const exact = this.get(path)
    if (exact && exact.pathParams.length === 0) return { route: exact, segments }
    let best: Route | null = null
    let bestLiterals = -1
    for (const route of this.templates) {
      if (route.segments.length !== segments.length) continue
      const fits = route.segments.every((part, i) => (isTemplate(part) ? segments[i] !== '' : part === segments[i]))
      const literals = route.segments.length - route.pathParams.length
      if (fits && literals > bestLiterals) {
        best = route
        bestLiterals = literals
      }
    }
    return best ? { route: best, segments } : null
  }
}

const isTemplate = (segment: string): boolean => segment.startsWith('{')

function overlaps(a: Route, b: Route): boolean {
  if (a.segments.length !== b.segments.length) return false
  return a.segments.every((part, i) => isTemplate(part) || isTemplate(b.segments[i]) || part === b.segments[i])
}

// Path to route; a path defined twice fails the start
export function buildRouteTable(routes: Route[]): RouteTable {
  const table = new RouteTable()
  for (const route of routes) table.add(route)
  return table
}
