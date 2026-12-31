// The evaluation of a value against a JSON Schema 2020-12 schema that breaks no rule of schema_structure.ts.
//
// The schema is one resource and every anchor name is of one subschema, so a `$dynamicRef` leads where a `$ref` does.
// A subschema that references lead to is evaluated once per value: the work is at most the size of the schema times the
// size of the value, however many paths lead to it. Neither the nesting of the schema nor that of the value decides an
// answer: what does not fit on the call stack is evaluated from the inside out.
import { LinearRegExp } from './linear_regexp'
import {
  appliedAt,
  childrenOf,
  type Document,
  documentOf,
  type Subschema,
  sameLocationOrder,
  targetOf,
} from './schema_structure'

type Json = Record<string, unknown>
const isObject = (v: unknown): v is Json => typeof v === 'object' && v !== null && !Array.isArray(v)

function codePoints(text: string): number {
  let n = 0
  for (const _ of text) n++
  return n
}

const TYPES: Record<string, (value: unknown) => boolean> = {
  null: (v) => v === null,
  boolean: (v) => typeof v === 'boolean',
  string: (v) => typeof v === 'string',
  number: (v) => typeof v === 'number',
  integer: (v) => Number.isInteger(v),
  array: (v) => Array.isArray(v),
  object: isObject,
}

// The value and everything inside it, numbered level by level: the items of an array follow one another, and so do the
// values of the members of an object, then their names
class Tree {
  readonly values: unknown[] = []
  // the number of the first item or member value of each value, and at the end the count of all
  readonly first: number[] = []
  // the number of the first value of each level, and at the end the count of all
  readonly levels: number[] = [0]

  constructor(root: unknown) {
    this.values.push(root)
    for (let id = 0; id < this.values.length; id++) {
      if (id === this.levels[this.levels.length - 1]) this.levels.push(this.values.length)
      const value = this.values[id]
      this.first.push(this.values.length)
      if (Array.isArray(value)) for (const item of value) this.values.push(item)
      else if (isObject(value)) {
        const names = Object.keys(value)
        for (const name of names) this.values.push(value[name])
        for (const name of names) this.values.push(name)
      }
    }
    this.first.push(this.values.length)
  }

  isArray(id: number): boolean {
    return Array.isArray(this.values[id])
  }

  isObject(id: number): boolean {
    return isObject(this.values[id])
  }

  // How many items or members a value has
  size(id: number): number {
    const inside = this.first[id + 1] - this.first[id]
    return this.isArray(id) ? inside : inside / 2
  }

  name(id: number, i: number): string {
    return this.values[this.first[id] + this.size(id) + i] as string
  }
}

// What a subschema evaluated of a value: a bit per item or member, at its number among all the values, from the word that
// holds the bit of the first one
type Marks = readonly number[]
const NONE: Marks = []
const ALL: Marks = []

class Seen {
  marks: Marks = NONE
  private own: number[] | null = null

  has(i: number, start: number): boolean {
    return this.marks === ALL || ((this.marks[(i >>> 5) - (start >>> 5)] ?? 0) & (1 << (i & 31))) !== 0
  }

  // `start` is the number of the first item or member and `size` how many there are
  add(i: number, start: number, size: number): void {
    if (this.marks === ALL) return
    this.writable(((start + size + 31) >>> 5) - (start >>> 5))[(i >>> 5) - (start >>> 5)] |= 1 << (i & 31)
  }

  merge(marks: Marks): void {
    if (this.marks === ALL || marks === NONE) return
    if (marks === ALL || this.marks === NONE) {
      this.marks = marks
      this.own = null
      return
    }
    const into = this.writable(marks.length)
    for (let i = 0; i < marks.length; i++) into[i] |= marks[i]
  }

  private writable(length: number): number[] {
    if (this.own === null) {
      this.own = this.marks === NONE ? new Array(length).fill(0) : [...this.marks]
      this.marks = this.own
    }
    return this.own
  }
}

// The results of one subschema: a byte per value, and the marks of all of them side by side
interface Held {
  results: Uint8Array
  marks: Int32Array | null
}
const FAILS = 1
const PASSES = 2
const PASSES_WITH_MARKS = 3
const PASSES_WITH_ALL = 4

// The names of an object with more members than this are looked up in a map
const FEW_MEMBERS = 8

// One evaluation of a value
class Run {
  readonly tree: Tree
  private readonly held: Held[] = []
  private readonly orders = new Map<number, Map<string, number>>()
  // two values are equal exactly when they have the same identity
  private readonly identities = new Map<string, number>()
  private ofValue: number[] | null = null
  private readonly constants = new Map<unknown[], Set<number>>()

  constructor(value: unknown) {
    this.tree = new Tree(value)
  }

  // The result of a subschema for a value, evaluated once
  once(subschema: number, id: number, rule: Rule): Marks | null {
    this.held[subschema] ??= { results: new Uint8Array(this.tree.values.length), marks: null }
    const held = this.held[subschema]
    const start = this.tree.first[id]
    switch (held.results[id]) {
      case FAILS:
        return null
      case PASSES:
        return NONE
      case PASSES_WITH_ALL:
        return ALL
      case PASSES_WITH_MARKS:
        return this.read(held.marks as Int32Array, start, start + this.tree.size(id))
    }
    const marks = rule(id, this)
    if (marks === null) held.results[id] = FAILS
    else if (marks === NONE) held.results[id] = PASSES
    else if (marks === ALL) held.results[id] = PASSES_WITH_ALL
    else {
      held.results[id] = PASSES_WITH_MARKS
      held.marks ??= new Int32Array((this.tree.values.length + 31) >>> 5)
      for (let i = 0; i < marks.length; i++) held.marks[(start >>> 5) + i] |= marks[i]
    }
    return marks
  }

  // The bits from `start` to before `end`, without those of the values beside
  private read(marks: Int32Array, start: number, end: number): Marks {
    const from = start >>> 5
    const read = Array.from(marks.subarray(from, (end + 31) >>> 5))
    read[0] &= -1 << (start & 31)
    if ((end & 31) !== 0) read[read.length - 1] &= (1 << (end & 31)) - 1
    return read
  }

  // The position of the member of an object that has a name, or -1
  position(id: number, name: string): number {
    const size = this.tree.size(id)
    if (size <= FEW_MEMBERS) {
      for (let i = 0; i < size; i++) if (this.tree.name(id, i) === name) return i
      return -1
    }
    let order = this.orders.get(id)
    if (order === undefined) {
      order = new Map()
      for (let i = 0; i < size; i++) order.set(this.tree.name(id, i), i)
      this.orders.set(id, order)
    }
    return order.get(name) ?? -1
  }

  identity(id: number): number {
    this.ofValue ??= this.identitiesOf(this.tree)
    return this.ofValue[id]
  }

  // Whether a value is equal to one of the arrays and objects of a schema
  isOneOf(id: number, all: unknown[]): boolean {
    let known = this.constants.get(all)
    if (known === undefined) {
      known = new Set(all.map((constant) => this.identitiesOf(new Tree(constant))[0]))
      this.constants.set(all, known)
    }
    return known.has(this.identity(id))
  }

  // From the last value to the first, so that what is inside a value comes before it. Key order is free, numbers are
  // doubles. No key is a bare number, whose hash is foreseeable.
  private identitiesOf(tree: Tree): number[] {
    const own = new Array<number>(tree.values.length)
    for (let id = own.length - 1; id >= 0; id--) {
      const value = tree.values[id]
      const start = tree.first[id]
      let key: string
      if (tree.isArray(id)) key = `[${own.slice(start, tree.first[id + 1]).join()}`
      else if (tree.isObject(id)) {
        const size = tree.size(id)
        const members = Array.from({ length: size }, (_, i) => `${own[start + size + i]}:${own[start + i]}`)
        key = `{${members.sort().join()}`
      } else key = typeof value === 'string' ? `"${value}` : `=${value}`
      const known = this.identities.get(key)
      own[id] = known ?? this.identities.size
      if (known === undefined) this.identities.set(key, own[id])
    }
    return own
  }
}

// `null` when the value fails
type Rule = (id: number, run: Run) => Marks | null
type Check = (id: number, seen: Seen, run: Run) => boolean
const PASS: Rule = () => NONE
const FAIL: Rule = () => null

// A nested subschema is evaluated on the call stack, down to one whose results are kept: at most this many levels
const LEVELS = 32

class Compiler {
  private readonly doc: Document
  private readonly rules = new Map<Json, Rule>()
  // the subschemas whose results are kept, each with its number: those that references lead to, and one every LEVELS
  private readonly kept = new Map<Json, number>()
  // whether a keyword of the schema reads what the others evaluated
  private readonly tracks: boolean

  constructor(schema: Json) {
    const doc = documentOf(schema)
    if (doc === null) throw new TypeError('not a schema')
    this.doc = doc
    this.tracks = doc.nodes.some(
      (node) => Object.hasOwn(node, 'unevaluatedProperties') || Object.hasOwn(node, 'unevaluatedItems')
    )
    for (const node of doc.nodes) for (const target of this.targets(node)) this.keep(target)
    const levels = new Map<Subschema, number>()
    for (const node of doc.nodes) {
      const level = this.kept.has(node) ? 1 : (levels.get(node) ?? 0) + 1
      for (const child of childrenOf(node)) {
        levels.set(child, level)
        if (level === LEVELS) this.keep(child)
      }
    }
  }

  // From the last subschema to the first, so that those inside one are compiled before it
  compile(): Rule {
    for (const node of [...this.doc.nodes].reverse()) this.rules.set(node, this.ruleOf(node))
    return this.rule(this.doc.nodes[0])
  }

  // The rules that can apply at each level of a value and whose results are kept, each after those that it applies to the
  // same value
  keptAt(levels: number): Rule[][] {
    const order = (sameLocationOrder(this.doc) ?? []).filter((node) => this.kept.has(node))
    const applied = appliedAt(this.doc, levels)
    const rules = new Map<Set<Json>, Rule[]>()
    for (const here of new Set(applied))
      rules.set(
        here,
        order.filter((node) => here.has(node)).map((node) => this.rule(node))
      )
    return applied.map((here) => rules.get(here) as Rule[])
  }

  private keep(subschema: Subschema): void {
    if (isObject(subschema) && !this.kept.has(subschema)) this.kept.set(subschema, this.kept.size)
  }

  private targets(node: Json): Subschema[] {
    return [node.$ref, node.$dynamicRef].flatMap((reference) => {
      if (typeof reference !== 'string') return []
      const target = targetOf(this.doc, reference)
      if (target === null) throw new TypeError('a reference to nothing')
      return [target]
    })
  }

  // The rule of a compiled subschema
  private rule(schema: unknown): Rule {
    return isObject(schema) ? (this.rules.get(schema) as Rule) : schema === false ? FAIL : PASS
  }

  private ruleOf(schema: Json): Rule {
    const own = this.ownRuleOf(schema)
    const number = this.kept.get(schema)
    return number === undefined || own === PASS ? own : (id, run) => run.once(number, id, own)
  }

  private ownRuleOf(schema: Json): Rule {
    const checks = [
      ...assertionsOf(schema),
      ...this.sameLocation(schema),
      ...this.arrays(schema),
      ...this.objects(schema),
      ...this.unevaluated(schema),
    ]
    if (checks.length === 0) return PASS
    if (!this.tracks) {
      const seen = new Seen()
      return (id, run) => {
        for (let i = 0; i < checks.length; i++) if (!checks[i](id, seen, run)) return null
        return NONE
      }
    }
    return (id, run) => {
      const seen = new Seen()
      for (const check of checks) if (!check(id, seen, run)) return null
      return seen.marks
    }
  }

  private child(schema: Json, keyword: string): Rule | null {
    return Object.hasOwn(schema, keyword) ? this.rule(schema[keyword]) : null
  }

  private list(schema: Json, keyword: string): Rule[] {
    const list = schema[keyword]
    return Array.isArray(list) ? list.map((item) => this.rule(item)) : []
  }

  private map(schema: Json, keyword: string): [string, Rule][] {
    const map = schema[keyword]
    return isObject(map) ? Object.keys(map).map((name) => [name, this.rule(map[name])]) : []
  }

  private sameLocation(schema: Json): Check[] {
    const checks: Check[] = []
    const passes =
      (ruleOf: () => Rule): Check =>
      (id, seen, run) => {
        const marks = ruleOf()(id, run)
        if (marks === null) return false
        seen.merge(marks)
        return true
      }
    for (const target of this.targets(schema)) checks.push(passes(() => this.rule(target)))
    for (const rule of this.list(schema, 'allOf')) if (rule !== PASS) checks.push(passes(() => rule))
    const anyOf = this.list(schema, 'anyOf')
    if (anyOf.length > 0)
      checks.push((id, seen, run) => {
        let passed = false
        for (const rule of anyOf) {
          const marks = rule(id, run)
          if (marks === null) continue
          passed = true
          if (!this.tracks) break
          seen.merge(marks)
        }
        return passed
      })
    const oneOf = this.list(schema, 'oneOf')
    if (oneOf.length > 0)
      checks.push((id, seen, run) => {
        let passed: Marks | null = null
        for (const rule of oneOf) {
          const marks = rule(id, run)
          if (marks === null) continue
          if (passed !== null) return false
          passed = marks
        }
        if (passed === null) return false
        seen.merge(passed)
        return true
      })
    const not = this.child(schema, 'not')
    if (not) checks.push((id, _seen, run) => not(id, run) === null)
    const condition = this.child(schema, 'if')
    const [onPass, onFail] = [this.child(schema, 'then'), this.child(schema, 'else')]
    if (condition)
      checks.push((id, seen, run) => {
        const marks = condition(id, run)
        if (marks !== null) seen.merge(marks)
        const branch = marks === null ? onFail : onPass
        return branch === null || passes(() => branch)(id, seen, run)
      })
    for (const [name, rule] of this.map(schema, 'dependentSchemas'))
      checks.push(
        (id, seen, run) => !run.tree.isObject(id) || run.position(id, name) < 0 || passes(() => rule)(id, seen, run)
      )
    return checks
  }

  private arrays(schema: Json): Check[] {
    const checks: Check[] = []
    // `start` is the number of the first item
    const onArray = (check: (start: number, size: number, seen: Seen, run: Run) => boolean) =>
      checks.push((id, seen, run) => !run.tree.isArray(id) || check(run.tree.first[id], run.tree.size(id), seen, run))
    const prefix = this.list(schema, 'prefixItems')
    if (prefix.length > 0)
      onArray((start, size, seen, run) => {
        const both = Math.min(prefix.length, size)
        if (this.tracks) for (let i = 0; i < both; i++) seen.add(start + i, start, size)
        for (let i = 0; i < both; i++) if (prefix[i](start + i, run) === null) return false
        return true
      })
    const items = this.child(schema, 'items')
    if (items)
      onArray((start, size, seen, run) => {
        if (this.tracks) seen.merge(ALL)
        for (let i = prefix.length; i < size; i++) if (items(start + i, run) === null) return false
        return true
      })
    const contains = this.child(schema, 'contains')
    if (contains) {
      const least = (schema.minContains as number | undefined) ?? 1
      const most = (schema.maxContains as number | undefined) ?? Number.POSITIVE_INFINITY
      onArray((start, size, seen, run) => {
        let count = 0
        for (let i = 0; i < size; i++) {
          if (contains(start + i, run) === null) continue
          if (++count > most) return false
          if (this.tracks) seen.add(start + i, start, size)
        }
        return count >= least
      })
    }
    return checks
  }

  private objects(schema: Json): Check[] {
    const checks: Check[] = []
    // `start` is the number of the value of the first member
    const onObject = (check: (id: number, start: number, size: number, seen: Seen, run: Run) => boolean) =>
      checks.push(
        (id, seen, run) => !run.tree.isObject(id) || check(id, run.tree.first[id], run.tree.size(id), seen, run)
      )
    const properties = new Map(this.map(schema, 'properties'))
    if (properties.size > 0)
      onObject((id, start, size, seen, run) => {
        for (const [name, rule] of properties) {
          const i = run.position(id, name)
          if (i < 0) continue
          if (rule(start + i, run) === null) return false
          if (this.tracks) seen.add(start + i, start, size)
        }
        return true
      })
    const patterns = this.map(schema, 'patternProperties').map(
      ([pattern, rule]) => [new LinearRegExp(pattern), rule] as const
    )
    const additional = this.child(schema, 'additionalProperties')
    if (patterns.length > 0 || additional)
      onObject((id, start, size, seen, run) => {
        for (let i = 0; i < size; i++) {
          const name = run.tree.name(id, i)
          let matched = properties.has(name)
          for (const [pattern, rule] of patterns) {
            if (!pattern.test(name)) continue
            matched = true
            if (rule(start + i, run) === null) return false
            if (this.tracks) seen.add(start + i, start, size)
          }
          if (!matched && additional && additional(start + i, run) === null) return false
        }
        if (this.tracks && additional) seen.merge(ALL)
        return true
      })
    const names = this.child(schema, 'propertyNames')
    if (names)
      onObject((_id, start, size, _seen, run) => {
        for (let i = 0; i < size; i++) if (names(start + size + i, run) === null) return false
        return true
      })
    return checks
  }

  private unevaluated(schema: Json): Check[] {
    const checks: Check[] = []
    const rest = (rule: Rule, applies: (tree: Tree, id: number) => boolean) =>
      checks.push((id, seen, run) => {
        if (!applies(run.tree, id)) return true
        const start = run.tree.first[id]
        const end = start + run.tree.size(id)
        for (let i = start; i < end; i++) if (!seen.has(i, start) && rule(i, run) === null) return false
        seen.merge(ALL)
        return true
      })
    const items = this.child(schema, 'unevaluatedItems')
    if (items) rest(items, (tree, id) => tree.isArray(id))
    const properties = this.child(schema, 'unevaluatedProperties')
    if (properties) rest(properties, (tree, id) => tree.isObject(id))
    return checks
  }
}

// The keywords that read the value alone
function assertionsOf(schema: Json): Check[] {
  const checks: Check[] = []
  const has = (keyword: string) => Object.hasOwn(schema, keyword)
  const on =
    <T>(is: (value: unknown) => value is T) =>
    (keyword: string, check: (value: T, limit: never) => boolean) => {
      if (!has(keyword)) return
      checks.push((id, _seen, run) => {
        const value = run.tree.values[id]
        return !is(value) || check(value, schema[keyword] as never)
      })
    }
  const onNumber = on((v): v is number => typeof v === 'number')
  const onString = on((v): v is string => typeof v === 'string')
  // the number of items or of members
  const onSize = (keyword: string, applies: (tree: Tree, id: number) => boolean, passes: (size: number) => boolean) => {
    if (has(keyword)) checks.push((id, _seen, run) => !applies(run.tree, id) || passes(run.tree.size(id)))
  }
  const ofArray = (tree: Tree, id: number) => tree.isArray(id)
  const ofObject = (tree: Tree, id: number) => tree.isObject(id)

  if (has('type')) {
    const types = [schema.type].flat().map((name) => TYPES[name as string])
    checks.push((id, _seen, run) => types.some((is) => is(run.tree.values[id])))
  }
  for (const all of [has('const') ? [schema.const] : null, has('enum') ? (schema.enum as unknown[]) : null]) {
    if (all === null) continue
    const isScalar = (member: unknown) => typeof member !== 'object' || member === null
    const scalars = new Set(all.filter(isScalar))
    const others = all.filter((member) => !isScalar(member))
    checks.push((id, _seen, run) => {
      const value = run.tree.values[id]
      return isScalar(value) ? scalars.has(value) : others.length > 0 && run.isOneOf(id, others)
    })
  }
  onNumber('multipleOf', (value, divisor: number) => value % divisor === 0)
  onNumber('maximum', (value, limit: number) => value <= limit)
  onNumber('exclusiveMaximum', (value, limit: number) => value < limit)
  onNumber('minimum', (value, limit: number) => value >= limit)
  onNumber('exclusiveMinimum', (value, limit: number) => value > limit)
  onString('maxLength', (value, limit: number) => codePoints(value) <= limit)
  onString('minLength', (value, limit: number) => codePoints(value) >= limit)
  if (has('pattern')) {
    const pattern = new LinearRegExp(schema.pattern as string)
    onString('pattern', (value) => pattern.test(value))
  }
  onSize('maxItems', ofArray, (size) => size <= (schema.maxItems as number))
  onSize('minItems', ofArray, (size) => size >= (schema.minItems as number))
  onSize('maxProperties', ofObject, (size) => size <= (schema.maxProperties as number))
  onSize('minProperties', ofObject, (size) => size >= (schema.minProperties as number))
  if (schema.uniqueItems === true)
    checks.push((id, _seen, run) => {
      if (!run.tree.isArray(id)) return true
      const size = run.tree.size(id)
      const found = new Set<number>()
      for (let i = 0; i < size; i++) found.add(run.identity(run.tree.first[id] + i))
      return found.size === size
    })
  if (has('required')) {
    const names = schema.required as string[]
    checks.push((id, _seen, run) => !run.tree.isObject(id) || names.every((name) => run.position(id, name) >= 0))
  }
  if (has('dependentRequired')) {
    const needs = Object.entries(schema.dependentRequired as Record<string, string[]>)
    checks.push(
      (id, _seen, run) =>
        !run.tree.isObject(id) ||
        needs.every(
          ([name, others]) => run.position(id, name) < 0 || others.every((other) => run.position(id, other) >= 0)
        )
    )
  }
  return checks
}

// Whether a value validates against the schema. Throws when the schema cannot be read
export function evaluatorOf(schema: Json): (value: unknown) => boolean {
  const compiler = new Compiler(schema)
  const rule = compiler.compile()
  return (value) => {
    try {
      return rule(0, new Run(value)) !== null
    } catch {
      // too deep for the call stack
    }
    // what is inside a value before it, and what a subschema applies to a value before that subschema
    const run = new Run(value)
    const { levels } = run.tree
    const kept = compiler.keptAt(levels.length - 1)
    for (let level = kept.length - 1; level >= 0; level--)
      for (let id = levels[level + 1] - 1; id >= levels[level]; id--) for (const inner of kept[level]) inner(id, run)
    return rule(0, run) !== null
  }
}
