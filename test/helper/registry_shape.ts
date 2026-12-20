import { readFileSync } from 'node:fs'
import path from 'node:path'
import Ajv from 'ajv'

export const MILESTONES = [
  'M0',
  'M1a',
  'M1b',
  'M2',
  'M3a',
  'M3b',
  'M4',
  'M5a1',
  'M5a2',
  'M5b',
  'M6',
  'M7',
  'RP',
  'M8a',
  'M8b',
  'M8c',
] as const

// the fields of the trust parameters: an older milestone's shape neither requires nor refuses them
const TRUST_FIELDS = new Set(['resolved_names', 'trust_data'])

export type Milestone = (typeof MILESTONES)[number]

export interface FieldRow {
  object: string
  field: string
  kind: string
  owner: string
  status: string
  specLine: number
  note: string
}

export type FieldRegistry = Map<string, FieldRow[]>

export const FIELDS_TSV = path.join(__dirname, '..', 'fixtures', 'registries', 'fields.tsv')

export function parseFieldRegistry(text: string): FieldRegistry {
  const registry: FieldRegistry = new Map()
  const lines = text.split('\n').filter((l) => l.trim() !== '')
  for (const line of lines.slice(1)) {
    const [object, field, kind, owner, status, specLine, note = ''] = line.split('\t')
    const rows = registry.get(object) ?? []
    rows.push({ object, field, kind, owner, status, specLine: Number(specLine), note })
    registry.set(object, rows)
  }
  return registry
}

let cached: FieldRegistry | null = null

export function loadFieldRegistry(file: string = FIELDS_TSV): FieldRegistry {
  if (file !== FIELDS_TSV) return parseFieldRegistry(readFileSync(file, 'utf8'))
  cached ??= parseFieldRegistry(readFileSync(file, 'utf8'))
  return cached
}

interface Node {
  required: Set<string>
  forbidden: Set<string>
  loose: Set<string>
  children: Map<string, Node>
}

const node = (): Node => ({ required: new Set(), forbidden: new Set(), loose: new Set(), children: new Map() })

type Schema = Record<string, unknown>

function toSchema(
  n: Node,
  types: Record<string, Schema>,
  prefix: string,
  closed: boolean,
  optional: ReadonlySet<string>
): Schema {
  const properties: Record<string, Schema | boolean> = {}
  for (const name of n.required) properties[name] = types[prefix + name] ?? {}
  for (const name of n.forbidden) properties[name] = false
  for (const name of n.loose) properties[name] = {}
  for (const [name, child] of n.children) {
    const nested = toSchema(child, types, `${prefix}${name}.`, closed, optional)
    // a field listed on its own and with dotted members is an object, or null when its own row is all there is
    properties[name] = n.required.has(name) ? { ...nested, type: ['object', 'null'] } : nested
  }
  return {
    type: 'object',
    properties,
    required: [...new Set([...n.required, ...n.children.keys()])].filter((name) => !optional.has(prefix + name)),
    additionalProperties: !closed,
  }
}

export interface ShapeOptions {
  // fields owned by this milestone or an earlier one must be present, later ones absent
  milestone: Milestone
  registry?: FieldRegistry
  // JSON schema of a field by its dotted name
  types?: Record<string, Schema>
  // fields the registry does not list are refused
  closed?: boolean
  // dotted names of fields a response carries only for some requests: checked when present, not required
  optional?: string[]
}

// JSON schema of an object of the field registry at a milestone
export function shapeSchema(objectName: string, options: ShapeOptions): Schema {
  const registry = options.registry ?? loadFieldRegistry()
  const rows = registry.get(objectName)
  if (!rows) throw new Error(`the field registry has no object ${objectName}`)
  const limit = MILESTONES.indexOf(options.milestone)
  if (limit < 0) throw new Error(`unknown milestone ${options.milestone}`)
  const root = node()
  for (const row of rows) {
    const owner = MILESTONES.indexOf(row.owner as Milestone)
    if (owner < 0) throw new Error(`${objectName}.${row.field}: unknown owner ${row.owner}`)
    const parts = row.field.split('.')
    let at = root
    for (const part of parts.slice(0, -1)) {
      let child = at.children.get(part)
      if (!child) {
        child = node()
        at.children.set(part, child)
      }
      at = child
    }
    const leaf = parts[parts.length - 1]
    if (owner <= limit) at.required.add(leaf)
    else if (TRUST_FIELDS.has(leaf)) at.loose.add(leaf)
    else at.forbidden.add(leaf)
  }
  // a parent that only holds later fields is not required
  const prune = (n: Node): boolean => {
    for (const [name, child] of [...n.children]) {
      if (!prune(child)) n.children.delete(name)
    }
    return n.required.size > 0 || n.children.size > 0
  }
  prune(root)
  return toSchema(root, options.types ?? {}, '', options.closed ?? false, new Set(options.optional))
}

const ajv = new Ajv({ strict: false, allErrors: true })

// Fails with the list of problems when the body has not the shape the registry gives the object at the milestone
export function expectRegistryShape(objectName: string, body: unknown, options: ShapeOptions): void {
  const validate = ajv.compile(shapeSchema(objectName, options))
  if (!validate(body)) {
    const errors = (validate.errors ?? []).map((e) => `${e.instancePath || '/'} ${e.message}`).join('; ')
    throw new Error(`${objectName} does not match the registry at ${options.milestone}: ${errors}`)
  }
}
