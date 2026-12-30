// What makes a `json_schema` validate no credential beyond its `$schema` (IDX-VT-EVAL-3, check 3, [TR-3]). Each rule is
// one predicate; a change of the rules of the Verifiable Trust specification deletes a line of RULES. The member rules
// read the JSON document: every object member at any depth, the values of `const`, `enum`, `default` and `examples`
// included. A reference leads to the root or to a subschema only, and the subschemas are those 2020-12 defines.
import { withinLimit } from './linear_regexp'

type Json = Record<string, unknown>
export type Subschema = Json | boolean
const isObject = (v: unknown): v is Json => typeof v === 'object' && v !== null && !Array.isArray(v)
const isSubschema = (v: unknown): v is Subschema => isObject(v) || typeof v === 'boolean'

// The keywords of JSON Schema 2020-12 whose value is a subschema, a list of them, or a map to them
const SINGLE = [
  'additionalProperties',
  'items',
  'contains',
  'propertyNames',
  'not',
  'if',
  'then',
  'else',
  'unevaluatedItems',
  'unevaluatedProperties',
  'contentSchema',
]
const LIST = ['allOf', 'anyOf', 'oneOf', 'prefixItems']
const MAP = ['properties', 'patternProperties', 'dependentSchemas', '$defs']
// those that apply a subschema to the instance location the schema applies to
const SAME_SINGLE = ['not', 'if', 'then', 'else']
const SAME_LIST = ['allOf', 'anyOf', 'oneOf']
const SAME_MAP = ['dependentSchemas']
// those that apply a subschema to an item, a member or a member name of the instance
const INSIDE_SINGLE = [
  'additionalProperties',
  'items',
  'contains',
  'propertyNames',
  'unevaluatedItems',
  'unevaluatedProperties',
]
const INSIDE_LIST = ['prefixItems']
const INSIDE_MAP = ['properties', 'patternProperties']

const REFERENCES = ['$ref', '$dynamicRef', '$recursiveRef']
const ANCHORS = ['$anchor', '$dynamicAnchor']

// The schema is a parsed JSON text: no object is in two places of it
export interface Document {
  // the root and each subschema that is an object, before those inside it
  nodes: Json[]
  // the subschema that holds each `$anchor` or `$dynamicAnchor`, by name
  anchors: Map<string, Json>
  // the subschemas that hold a `$dynamicAnchor`, by name
  dynamicAnchors: Map<string, Json[]>
  // the members of the whole JSON document that the rules read
  members: Members
}

interface Members {
  // a string `$schema` or `$id` below the root
  nested: number
  references: string[]
  anchorNames: string[]
  nonIntegerMultipleOf: number
  patterns: string[]
}

function subschemasOf(node: Json, single: string[], list: string[], map: string[]): Subschema[] {
  const values: unknown[] = single.map((k) => (Object.hasOwn(node, k) ? node[k] : undefined))
  for (const k of [...list, ...map]) {
    const inside = node[k]
    if (Array.isArray(inside) === list.includes(k) && typeof inside === 'object' && inside !== null)
      for (const value of Object.values(inside)) values.push(value)
  }
  return values.filter(isSubschema)
}

// The subschemas directly inside one
export const childrenOf = (node: Json): Subschema[] => subschemasOf(node, SINGLE, LIST, MAP)

// The subschemas that one applies to what is inside the instance
const insideOf = (node: Json): Json[] => subschemasOf(node, INSIDE_SINGLE, INSIDE_LIST, INSIDE_MAP).filter(isObject)

// every object member of the document, at any depth
function membersOf(root: unknown): Members {
  const m: Members = { nested: 0, references: [], anchorNames: [], nonIntegerMultipleOf: 0, patterns: [] }
  const stack: unknown[] = [root]
  while (stack.length > 0) {
    const cur = stack.pop()
    if (Array.isArray(cur)) {
      for (const v of cur) stack.push(v)
      continue
    }
    if (!isObject(cur)) continue
    const names = new Set<string>()
    for (const [key, value] of Object.entries(cur)) {
      if (cur !== root && (key === '$schema' || key === '$id') && typeof value === 'string') m.nested++
      if (REFERENCES.includes(key) && typeof value === 'string') m.references.push(value)
      if (ANCHORS.includes(key) && typeof value === 'string') names.add(value)
      if (key === 'multipleOf' && typeof value === 'number' && !Number.isInteger(value)) m.nonIntegerMultipleOf++
      if (key === 'pattern' && typeof value === 'string') m.patterns.push(value)
      if (key === 'patternProperties' && isObject(value)) for (const name of Object.keys(value)) m.patterns.push(name)
      stack.push(value)
    }
    m.anchorNames.push(...names)
  }
  return m
}

export function documentOf(root: unknown): Document | null {
  if (!isObject(root)) return null
  const doc: Document = { nodes: [], anchors: new Map(), dynamicAnchors: new Map(), members: membersOf(root) }
  const stack: Json[] = [root]
  while (stack.length > 0) {
    const node = stack.pop() as Json
    doc.nodes.push(node)
    if (typeof node.$anchor === 'string' && !doc.anchors.has(node.$anchor)) doc.anchors.set(node.$anchor, node)
    if (typeof node.$dynamicAnchor === 'string') {
      const name = node.$dynamicAnchor
      const held = doc.dynamicAnchors.get(name)
      if (held === undefined) doc.dynamicAnchors.set(name, [node])
      else held.push(node)
      if (!doc.anchors.has(name)) doc.anchors.set(name, node)
    }
    for (const child of childrenOf(node)) if (isObject(child)) stack.push(child)
  }
  return doc
}

// The root or the subschema that a reference that starts with `#` leads to; null when it leads to none
export function targetOf(doc: Document, reference: string): Subschema | null {
  if (!reference.startsWith('#')) return null
  let fragment: string
  try {
    fragment = decodeURIComponent(reference.slice(1))
  } catch (error) {
    if (error instanceof URIError) return null
    throw error
  }
  if (fragment === '') return doc.nodes[0]
  if (!fragment.startsWith('/')) return doc.anchors.get(fragment) ?? null
  return subschemaAt(doc.nodes[0], fragment.slice(1).split('/'))
}

// The subschema at the tokens of a JSON Pointer, each step of which leads to a subschema
function subschemaAt(root: Json, tokens: string[]): Subschema | null {
  let node: unknown = root
  for (let i = 0; i < tokens.length; i++) {
    const keyword = tokens[i]
    if (!isObject(node) || !Object.hasOwn(node, keyword)) return null
    const value = node[keyword]
    if (SINGLE.includes(keyword)) {
      node = value
      continue
    }
    const token = tokens[++i]
    if (token === undefined) return null
    if (LIST.includes(keyword) && Array.isArray(value)) node = /^(?:0|[1-9][0-9]*)$/.test(token) ? value[+token] : null
    else if (MAP.includes(keyword) && isObject(value)) {
      const name = token.replace(/~1/g, '/').replace(/~0/g, '~')
      node = !/~(?![01])/.test(token) && Object.hasOwn(value, name) ? value[name] : null
    } else return null
  }
  return isSubschema(node) ? node : null
}

const referencesOf = (node: Json): { keyword: '$ref' | '$dynamicRef'; value: string }[] =>
  (['$ref', '$dynamicRef'] as const).flatMap((keyword) => {
    const value = node[keyword]
    return typeof value === 'string' ? [{ keyword, value }] : []
  })

// ---- the rules: each is true when the schema validates no credential -------------------------------------------------

// a `$schema` or an `$id` below the root
const nestedSchemaKeyword = (doc: Document): boolean => doc.members.nested > 0

// a `$ref`, `$dynamicRef` or `$recursiveRef` that does not start with `#`
const outsideReference = (doc: Document): boolean => doc.members.references.some((r) => !r.startsWith('#'))

// a reference that starts with `#` and names neither the root, nor a subschema, nor an anchor of one
const danglingReference = (doc: Document): boolean =>
  doc.members.references.some((r) => r.startsWith('#') && targetOf(doc, r) === null)

// a `multipleOf` that is not an integer
const nonIntegerMultipleOf = (doc: Document): boolean => doc.members.nonIntegerMultipleOf > 0

// one anchor name given to two subschemas, by `$anchor` or `$dynamicAnchor`
const sharedAnchor = (doc: Document): boolean => new Set(doc.members.anchorNames).size < doc.members.anchorNames.length

const DEPRECATED = ['definitions', 'dependencies', '$recursiveAnchor', '$recursiveRef']

// the root or a subschema has a member of an earlier draft, whatever its value
const deprecatedMember = (doc: Document): boolean =>
  doc.nodes.some((node) => DEPRECATED.some((name) => Object.hasOwn(node, name)))

// the subschemas that one applies at the same instance location
function edgesOf(doc: Document, node: Json): Json[] {
  const out = subschemasOf(node, SAME_SINGLE, SAME_LIST, SAME_MAP)
  for (const r of referencesOf(node)) {
    const target = targetOf(doc, r.value)
    if (target !== null) out.push(target)
    // a `$dynamicRef` reaches every `$dynamicAnchor` of its name
    if (r.keyword === '$dynamicRef' && r.value.startsWith('#'))
      for (const holder of doc.dynamicAnchors.get(r.value.slice(1)) ?? []) out.push(holder)
  }
  return out.filter(isObject)
}

// The root and the subschemas, each after those it applies at the same instance location. Null when one reaches itself
// through references and same-location keywords; recursion under `properties`, `items` and `propertyNames`, and two paths
// to one subschema, are not such a loop
export function sameLocationOrder(doc: Document): Json[] | null {
  const order: Json[] = []
  const state = new Map<Json, 1 | 2>()
  for (const start of doc.nodes) {
    if (state.has(start)) continue
    const stack = [{ node: start, edges: edgesOf(doc, start), next: 0 }]
    state.set(start, 1)
    while (stack.length > 0) {
      const top = stack[stack.length - 1]
      if (top.next >= top.edges.length) {
        state.set(top.node, 2)
        order.push(top.node)
        stack.pop()
        continue
      }
      const to = top.edges[top.next++]
      const seen = state.get(to)
      if (seen === 1) return null
      if (seen === 2) continue
      state.set(to, 1)
      stack.push({ node: to, edges: edgesOf(doc, to), next: 0 })
    }
  }
  return order
}

// The subschemas that the root can apply at each of the first levels of an instance, the instance itself being the first
export function appliedAt(doc: Document, levels: number): Set<Json>[] {
  const numbers = new Map(doc.nodes.map((node, i) => [node, i]))
  const edges = new Map<Json, Json[]>()
  const applied: Set<Json>[] = []
  // the level at which each set began, by the numbers of the subschemas that it began with
  const known = new Map<string, number>()
  let here = new Set([doc.nodes[0]])
  while (applied.length < levels && here.size > 0) {
    const key = Array.from(here, (node) => numbers.get(node) as number)
      .sort((a, b) => a - b)
      .join()
    const before = known.get(key)
    if (before !== undefined) {
      const period = applied.length - before
      while (applied.length < levels) applied.push(applied[applied.length - period])
      return applied
    }
    known.set(key, applied.length)
    // the set grows while it is read
    for (const node of here) {
      if (!edges.has(node)) edges.set(node, edgesOf(doc, node))
      for (const next of edges.get(node) as Json[]) here.add(next)
    }
    applied.push(here)
    here = new Set([...here].flatMap(insideOf))
  }
  return applied
}

const structuralLoop = (doc: Document): boolean => sameLocationOrder(doc) === null

// a `pattern` or a key of `patternProperties` outside the limit
const patternOutsideLimit = (doc: Document): boolean => doc.members.patterns.some((p) => !withinLimit(p))

export const RULES: readonly { name: string; fails: (doc: Document) => boolean }[] = [
  { name: 'nested $schema or $id', fails: nestedSchemaKeyword },
  { name: 'reference outside the schema', fails: outsideReference },
  { name: 'reference to nothing', fails: danglingReference },
  { name: 'non-integer multipleOf', fails: nonIntegerMultipleOf },
  { name: 'deprecated member', fails: deprecatedMember },
  { name: 'shared anchor', fails: sharedAnchor },
  { name: 'structural loop', fails: structuralLoop },
  { name: 'pattern outside the limit', fails: patternOutsideLimit },
]

// The name of the first rule the schema breaks; null when it breaks none
export function brokenRule(schema: unknown): string | null {
  const doc = documentOf(schema)
  if (doc === null) return 'not an object'
  for (const rule of RULES) if (rule.fails(doc)) return rule.name
  return null
}
