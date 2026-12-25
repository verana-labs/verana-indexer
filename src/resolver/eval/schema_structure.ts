// What makes a `json_schema` validate no credential beyond its `$schema` (IDX-VT-EVAL-3, check 3, [TR-3]). Each rule is
// one predicate; a change of the rules of the Verifiable Trust specification deletes a line of RULES. The member rules
// read the JSON document: every object member at any depth, the values of `const`, `enum`, `default` and `examples`
// included. A reference leads to the root or to a subschema only, and the subschemas are those 2020-12 defines.
import { withinLimit } from './linear_regexp'

type Json = Record<string, unknown>
const isObject = (v: unknown): v is Json => typeof v === 'object' && v !== null && !Array.isArray(v)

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

const REFERENCES = ['$ref', '$dynamicRef', '$recursiveRef']
const ANCHORS = ['$anchor', '$dynamicAnchor']

export interface Document {
  root: unknown
  // JSON Pointer of each subschema that is an object, and the node
  at: Map<string, Json>
  // JSON Pointer of each subschema that is a boolean
  leaves: Set<string>
  // the name of each `$anchor` and `$dynamicAnchor` that a subschema holds, to its pointer
  anchors: Map<string, string>
  // the pointers that carry a `$dynamicAnchor`, by name
  dynamicAnchors: Map<string, string[]>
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

const escapeToken = (t: string): string => t.replace(/~/g, '~0').replace(/\//g, '~1')

function childrenOf(node: Json, pointer: string): { pointer: string; node: unknown }[] {
  const out: { pointer: string; node: unknown }[] = []
  for (const k of SINGLE) if (k in node) out.push({ pointer: `${pointer}/${k}`, node: node[k] })
  for (const k of LIST) {
    const list = node[k]
    if (Array.isArray(list)) for (const [i, n] of list.entries()) out.push({ pointer: `${pointer}/${k}/${i}`, node: n })
  }
  for (const k of MAP) {
    const map = node[k]
    if (isObject(map))
      for (const [name, n] of Object.entries(map))
        out.push({ pointer: `${pointer}/${k}/${escapeToken(name)}`, node: n })
  }
  return out
}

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
      if (key === 'patternProperties' && isObject(value)) m.patterns.push(...Object.keys(value))
      stack.push(value)
    }
    m.anchorNames.push(...names)
  }
  return m
}

export function documentOf(root: unknown): Document | null {
  if (!isObject(root)) return null
  const doc: Document = {
    root,
    at: new Map(),
    leaves: new Set(),
    anchors: new Map(),
    dynamicAnchors: new Map(),
    members: membersOf(root),
  }
  const stack: { node: Json; pointer: string }[] = [{ node: root, pointer: '' }]
  while (stack.length > 0) {
    const cur = stack.pop() as (typeof stack)[number]
    doc.at.set(cur.pointer, cur.node)
    if (typeof cur.node.$anchor === 'string' && !doc.anchors.has(cur.node.$anchor))
      doc.anchors.set(cur.node.$anchor, cur.pointer)
    if (typeof cur.node.$dynamicAnchor === 'string') {
      const name = cur.node.$dynamicAnchor
      doc.dynamicAnchors.set(name, [...(doc.dynamicAnchors.get(name) ?? []), cur.pointer])
      if (!doc.anchors.has(name)) doc.anchors.set(name, cur.pointer)
    }
    for (const c of childrenOf(cur.node, cur.pointer).reverse()) {
      if (isObject(c.node)) stack.push({ node: c.node, pointer: c.pointer })
      else if (typeof c.node === 'boolean') doc.leaves.add(c.pointer)
    }
  }
  return doc
}

// The pointer of the root or subschema a reference that starts with `#` names; null when it names none
function targetOf(doc: Document, reference: string): string | null {
  if (!reference.startsWith('#')) return null
  let fragment: string
  try {
    fragment = decodeURIComponent(reference.slice(1))
  } catch {
    return null
  }
  if (fragment === '') return ''
  if (fragment.startsWith('/')) return doc.at.has(fragment) || doc.leaves.has(fragment) ? fragment : null
  return doc.anchors.get(fragment) ?? null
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

// the edges of a subschema to those it applies at the same instance location
function edgesOf(doc: Document, pointer: string): string[] {
  const node = doc.at.get(pointer)
  if (node === undefined) return []
  const out: string[] = []
  for (const k of SAME_SINGLE) if (isObject(node[k]) || typeof node[k] === 'boolean') out.push(`${pointer}/${k}`)
  for (const k of SAME_LIST) {
    const list = node[k]
    if (Array.isArray(list)) for (const i of list.keys()) out.push(`${pointer}/${k}/${i}`)
  }
  for (const k of SAME_MAP) {
    const map = node[k]
    if (isObject(map)) for (const name of Object.keys(map)) out.push(`${pointer}/${k}/${escapeToken(name)}`)
  }
  for (const r of referencesOf(node)) {
    const target = targetOf(doc, r.value)
    if (target !== null) out.push(target)
    // a `$dynamicRef` reaches every `$dynamicAnchor` of its name
    if (r.keyword === '$dynamicRef' && r.value.startsWith('#'))
      out.push(...(doc.dynamicAnchors.get(r.value.slice(1)) ?? []))
  }
  return out
}

// a subschema reaches itself through references and same-location keywords; recursion under `properties`, `items` and
// `propertyNames`, and two paths to one subschema, are not a loop
function structuralLoop(doc: Document): boolean {
  const state = new Map<string, 1 | 2>()
  for (const start of doc.at.keys()) {
    if (state.has(start)) continue
    const stack: { pointer: string; edges: string[]; next: number }[] = [
      { pointer: start, edges: edgesOf(doc, start), next: 0 },
    ]
    state.set(start, 1)
    while (stack.length > 0) {
      const top = stack[stack.length - 1]
      if (top.next >= top.edges.length) {
        state.set(top.pointer, 2)
        stack.pop()
        continue
      }
      const to = top.edges[top.next++]
      const seen = state.get(to)
      if (seen === 1) return true
      if (seen === 2) continue
      state.set(to, 1)
      stack.push({ pointer: to, edges: edgesOf(doc, to), next: 0 })
    }
  }
  return false
}

// a `pattern` or a key of `patternProperties` outside the limit
const patternOutsideLimit = (doc: Document): boolean => doc.members.patterns.some((p) => !withinLimit(p))

export const RULES: readonly { name: string; fails: (doc: Document) => boolean }[] = [
  { name: 'nested $schema or $id', fails: nestedSchemaKeyword },
  { name: 'reference outside the schema', fails: outsideReference },
  { name: 'reference to nothing', fails: danglingReference },
  { name: 'non-integer multipleOf', fails: nonIntegerMultipleOf },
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
