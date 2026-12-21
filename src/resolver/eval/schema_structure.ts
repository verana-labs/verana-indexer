// What makes a `json_schema` validate no credential beyond its `$schema` (IDX-VT-EVAL-3, check 3). Each rule is one
// predicate of the parsed schema; a change of the rules of the Verifiable Trust specification deletes a line of RULES.
// Keywords are read in subschemas only, never inside the values of `const`, `enum`, `default` or `examples`.
import { LinearRegExp } from './linear_regexp'
import { isUriReference, resolveReference } from './uri_reference'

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

interface Sub {
  // JSON Pointer from the root
  pointer: string
  node: Json
  root: boolean
  // the base URI of the enclosing schema resource, this schema's own `$id` applied; '' when there is none
  base: string
  // the pointer of the resource root it belongs to
  resource: string
}

export interface Document {
  root: unknown
  subs: Sub[]
  at: Map<string, Sub>
  // resolved URI (no fragment) of each schema resource to the pointer of its root
  resources: Map<string, string>
  // `<resource uri>#<name>` of each `$anchor` and `$dynamicAnchor` to a pointer
  anchors: Map<string, string>
  // the pointers that carry a `$dynamicAnchor`, by name
  dynamicAnchors: Map<string, string[]>
}

const escapeToken = (t: string): string => t.replace(/~/g, '~0').replace(/\//g, '~1')
const withoutEmptyFragment = (uri: string): string => (uri.endsWith('#') ? uri.slice(0, -1) : uri)

function childrenOf(node: Json, pointer: string): { key: string; pointer: string; node: unknown }[] {
  const out: { key: string; pointer: string; node: unknown }[] = []
  for (const k of SINGLE) if (k in node) out.push({ key: k, pointer: `${pointer}/${k}`, node: node[k] })
  for (const k of LIST) {
    const list = node[k]
    if (Array.isArray(list))
      for (const [i, n] of list.entries()) out.push({ key: k, pointer: `${pointer}/${k}/${i}`, node: n })
  }
  for (const k of MAP) {
    const map = node[k]
    if (isObject(map))
      for (const [name, n] of Object.entries(map))
        out.push({ key: k, pointer: `${pointer}/${k}/${escapeToken(name)}`, node: n })
  }
  return out
}

export function documentOf(root: unknown): Document | null {
  if (!isObject(root)) return null
  const doc: Document = {
    root,
    subs: [],
    at: new Map(),
    resources: new Map(),
    anchors: new Map(),
    dynamicAnchors: new Map(),
  }
  const stack: { node: Json; pointer: string; base: string; resource: string }[] = [
    { node: root, pointer: '', base: '', resource: '' },
  ]
  while (stack.length > 0) {
    const cur = stack.pop() as (typeof stack)[number]
    let { base, resource } = cur
    const id = cur.node.$id
    if (typeof id === 'string') {
      base = withoutEmptyFragment(resolveReference(base, id))
      resource = cur.pointer
    }
    const sub: Sub = { pointer: cur.pointer, node: cur.node, root: cur.pointer === '', base, resource }
    doc.subs.push(sub)
    doc.at.set(cur.pointer, sub)
    if (cur.pointer === '' || typeof id === 'string') if (!doc.resources.has(base)) doc.resources.set(base, cur.pointer)
    if (typeof cur.node.$anchor === 'string' && !doc.anchors.has(`${base}#${cur.node.$anchor}`))
      doc.anchors.set(`${base}#${cur.node.$anchor}`, cur.pointer)
    if (typeof cur.node.$dynamicAnchor === 'string') {
      const name = cur.node.$dynamicAnchor
      doc.dynamicAnchors.set(name, [...(doc.dynamicAnchors.get(name) ?? []), cur.pointer])
      if (!doc.anchors.has(`${base}#${name}`)) doc.anchors.set(`${base}#${name}`, cur.pointer)
    }
    for (const c of childrenOf(cur.node, cur.pointer).reverse())
      if (isObject(c.node)) stack.push({ node: c.node, pointer: c.pointer, base, resource })
  }
  return doc
}

// The value at a JSON Pointer of the document; undefined when there is none
function valueAt(root: unknown, pointer: string): unknown {
  let cur: unknown = root
  if (pointer === '') return cur
  for (const raw of pointer.slice(1).split('/')) {
    const token = raw.replace(/~1/g, '/').replace(/~0/g, '~')
    if (Array.isArray(cur)) {
      if (!/^(0|[1-9][0-9]*)$/.test(token)) return undefined
      cur = cur[Number(token)]
    } else if (isObject(cur) && Object.hasOwn(cur, token)) cur = cur[token]
    else return undefined
  }
  return cur
}

// The pointer of the schema a `$ref` or `$dynamicRef` of `sub` names, or null when it names none inside the schema
function targetOf(doc: Document, sub: Sub, reference: string): string | null {
  const target = resolveReference(sub.base, reference)
  const hash = target.indexOf('#')
  const resource = hash < 0 ? target : target.slice(0, hash)
  const rootPointer = doc.resources.get(resource)
  if (rootPointer === undefined) return null
  if (hash < 0 || hash === target.length - 1) return rootPointer
  let fragment: string
  try {
    fragment = decodeURIComponent(target.slice(hash + 1))
  } catch {
    return null
  }
  if (fragment.startsWith('/')) {
    const pointer = rootPointer + fragment
    const value = valueAt(doc.root, pointer)
    return isObject(value) || typeof value === 'boolean' ? pointer : null
  }
  return doc.anchors.get(`${resource}#${fragment}`) ?? null
}

const referencesOf = (sub: Sub): { keyword: '$ref' | '$dynamicRef'; value: string }[] =>
  (['$ref', '$dynamicRef'] as const).flatMap((keyword) => {
    const value = sub.node[keyword]
    return typeof value === 'string' ? [{ keyword, value }] : []
  })

// ---- the rules: each is true when the schema validates no credential -------------------------------------------------

// a subschema below the root holds a `$schema`
const nestedSchemaKeyword = (doc: Document): boolean => doc.subs.some((s) => !s.root && '$schema' in s.node)

// a `$ref` or `$dynamicRef` names nothing inside the schema
const outsideReference = (doc: Document): boolean =>
  doc.subs.some((s) => referencesOf(s).some((r) => targetOf(doc, s, r.value) === null))

// the `$id` of a subschema is not a URI-reference
const nonUriId = (doc: Document): boolean =>
  doc.subs.some((s) => '$id' in s.node && (typeof s.node.$id !== 'string' || !isUriReference(s.node.$id)))

// two subschemas share an `$id`, or an `$anchor` under one base URI
function sharedIdentifier(doc: Document): boolean {
  const seen = new Set<string>()
  for (const s of doc.subs) {
    const keys: string[] = []
    if (typeof s.node.$id === 'string') keys.push(`id ${s.base}`)
    if (typeof s.node.$anchor === 'string') keys.push(`anchor ${s.base}#${s.node.$anchor}`)
    for (const k of keys) {
      if (seen.has(k)) return true
      seen.add(k)
    }
  }
  return false
}

// the edges of a schema to those it applies at the same instance location
function edgesOf(doc: Document, pointer: string): string[] {
  const node = valueAt(doc.root, pointer)
  if (!isObject(node)) return []
  const sub = doc.at.get(pointer) ?? ({ pointer, node, root: false, base: baseAt(doc, pointer), resource: '' } as Sub)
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
  for (const r of referencesOf(sub)) {
    const target = targetOf(doc, sub, r.value)
    if (target !== null) out.push(target)
    // a `$dynamicRef` reaches every `$dynamicAnchor` of its name
    if (r.keyword === '$dynamicRef' && r.value.includes('#'))
      out.push(...(doc.dynamicAnchors.get(r.value.slice(r.value.indexOf('#') + 1)) ?? []))
  }
  return out
}

// the base URI at a pointer that no walk of subschemas reached (a target the references name)
function baseAt(doc: Document, pointer: string): string {
  let best: Sub | undefined
  for (const s of doc.subs)
    if (pointer === s.pointer || pointer.startsWith(`${s.pointer}/`))
      if (!best || s.pointer.length > best.pointer.length) best = s
  return best?.base ?? ''
}

// a subschema reaches itself through references and same-location keywords; recursion under `properties`, `items` and
// `propertyNames`, and two paths to one subschema, are not a loop
function structuralLoop(doc: Document): boolean {
  const state = new Map<string, 1 | 2>()
  for (const start of doc.subs.map((s) => s.pointer)) {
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

// a `pattern` or a key of `patternProperties` the indexer cannot build, wherever it appears
function unbuildablePattern(doc: Document): boolean {
  const build = (pattern: string): boolean => {
    try {
      new LinearRegExp(pattern, 'u')
      return false
    } catch {
      return true
    }
  }
  return doc.subs.some(
    (s) =>
      (typeof s.node.pattern === 'string' && build(s.node.pattern)) ||
      (isObject(s.node.patternProperties) && Object.keys(s.node.patternProperties).some(build))
  )
}

export const RULES: readonly { name: string; fails: (doc: Document) => boolean }[] = [
  { name: 'nested $schema', fails: nestedSchemaKeyword },
  { name: 'reference outside the schema', fails: outsideReference },
  { name: '$id not a URI-reference', fails: nonUriId },
  { name: 'shared $id or $anchor', fails: sharedIdentifier },
  { name: 'structural loop', fails: structuralLoop },
  { name: 'pattern not buildable', fails: unbuildablePattern },
]

// The name of the first rule the schema breaks; null when it breaks none
export function brokenRule(schema: unknown): string | null {
  const doc = documentOf(schema)
  if (doc === null) return 'not an object'
  for (const rule of RULES) if (rule.fails(doc)) return rule.name
  return null
}
