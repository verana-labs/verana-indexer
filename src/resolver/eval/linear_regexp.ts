// An ECMA-262 `u` regular expression run on a linear-time engine (RE2JS). The syntax limit is the spec's: no backreference
// and no lookaround; every other construct of the grammar is translated, and a pattern is never refused for lack of an
// engine feature. Semantics are those of JavaScript's own RegExp (`.`, `\s`, `\w`, `\b`, `^`, `$`, `u`-mode escapes).
import { type AST, RegExpParser } from '@eslint-community/regexpp'
import { RE2JS } from 're2js'

export class OutsideSubset extends Error {}
const refuse = (what: string): never => {
  throw new OutsideSubset(what)
}

const MAX_CP = 0x10ffff
type Range = [number, number]

// ECMA white space and line terminators
const SPACE: Range[] = [
  [0x09, 0x0d],
  [0x20, 0x20],
  [0xa0, 0xa0],
  [0x1680, 0x1680],
  [0x2000, 0x200a],
  [0x2028, 0x2029],
  [0x202f, 0x202f],
  [0x205f, 0x205f],
  [0x3000, 0x3000],
  [0xfeff, 0xfeff],
]

const complement = (rs: Range[]): Range[] => {
  const out: Range[] = []
  let from = 0
  for (const [lo, hi] of rs) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  if (from <= MAX_CP) out.push([from, MAX_CP])
  return out
}

const cp = (n: number): string => `\\x{${n.toString(16)}}`
const rangesToItems = (rs: Range[]): string => rs.map(([a, b]) => (a === b ? cp(a) : `${cp(a)}-${cp(b)}`)).join('')
// a class that matches nothing / any code point
const NONE = `[^${cp(0)}-${cp(MAX_CP)}]`
const ANY = `[${cp(0)}-${cp(MAX_CP)}]`
const classOf = (items: string, negate: boolean): string =>
  items === '' ? (negate ? ANY : NONE) : `[${negate ? '^' : ''}${items}]`

// ---- Unicode property escapes: the code points JavaScript itself gives them ------------------------------------------

// The strings of every scalar value in three runs whose text index maps to a code point by a constant
const RUNS: { text: string; first: number; unit: 1 | 2 }[] = (() => {
  const low: string[] = []
  for (let c = 0; c < 0xd800; c++) low.push(String.fromCharCode(c))
  const mid: string[] = []
  for (let c = 0xe000; c <= 0xffff; c++) mid.push(String.fromCharCode(c))
  const high: string[] = []
  for (let c = 0x10000; c <= MAX_CP; c++) high.push(String.fromCodePoint(c))
  return [
    { text: low.join(''), first: 0, unit: 1 },
    { text: mid.join(''), first: 0xe000, unit: 1 },
    { text: high.join(''), first: 0x10000, unit: 2 },
  ]
})()

const propertyCache = new Map<string, Range[]>()

function propertyRanges(spec: string): Range[] {
  const held = propertyCache.get(spec)
  if (held !== undefined) return held
  let runs: RegExp
  let single: RegExp
  try {
    runs = new RegExp(`\\p{${spec}}+`, 'gu')
    single = new RegExp(`^\\p{${spec}}$`, 'u')
  } catch {
    return refuse(`property ${spec}`)
  }
  const out: Range[] = []
  for (const { text, first, unit } of RUNS) {
    for (const m of text.matchAll(runs)) {
      const lo = first + m.index / unit
      out.push([lo, lo + m[0].length / unit - 1])
    }
  }
  // lone surrogates are code points of their own in `u` mode
  for (let c = 0xd800; c <= 0xdfff; c++) {
    if (!single.test(String.fromCharCode(c))) continue
    const last = out[out.length - 1]
    if (last !== undefined && last[1] === c - 1) last[1] = c
    else out.push([c, c])
  }
  out.sort((a, b) => a[0] - b[0])
  const merged: Range[] = []
  for (const r of out) {
    const last = merged[merged.length - 1]
    if (last !== undefined && r[0] <= last[1] + 1) last[1] = Math.max(last[1], r[1])
    else merged.push([r[0], r[1]])
  }
  propertyCache.set(spec, merged)
  return merged
}

function propertyOf(node: AST.CharacterSet & { kind: 'property' }): Range[] {
  const spec = node.value === null || node.value === undefined ? node.key : `${node.key}=${node.value}`
  const rs = propertyRanges(spec)
  return node.negate ? complement(rs) : rs
}

// ---- AST -> RE2 syntax ------------------------------------------------------------------------------------------------

// `rep` is the product of the counts of the native repeats nested at the deepest, which RE2 caps at 1000
interface Emitted {
  s: string
  rep: number
}
const MAX_REPEAT = 1000
const MAX_EXPANDED = 4_000_000

const plain = (s: string): Emitted => ({ s, rep: 1 })

function setRanges(node: AST.EscapeCharacterSet | AST.UnicodePropertyCharacterSet): Range[] {
  if (node.kind === 'property') return propertyOf(node)
  if (node.kind === 'digit') return node.negate ? complement([[0x30, 0x39]]) : [[0x30, 0x39]]
  if (node.kind === 'word') {
    const w: Range[] = [
      [0x30, 0x39],
      [0x41, 0x5a],
      [0x5f, 0x5f],
      [0x61, 0x7a],
    ]
    return node.negate ? complement(w) : w
  }
  return node.negate ? complement(SPACE) : SPACE
}

function classItems(el: AST.CharacterClassElement): string {
  switch (el.type) {
    case 'Character':
      return cp(el.value)
    case 'CharacterClassRange':
      return `${cp(el.min.value)}-${cp(el.max.value)}`
    case 'CharacterSet':
      return rangesToItems(setRanges(el as AST.EscapeCharacterSet | AST.UnicodePropertyCharacterSet))
    default:
      return refuse(el.type)
  }
}

function quantified(inner: Emitted, min: number, max: number, greedy: boolean): Emitted {
  const lazy = greedy ? '' : '?'
  if (max === 0) return plain('(?:)')
  if (min === 0 && max === Number.POSITIVE_INFINITY) return { s: `(?:${inner.s})*${lazy}`, rep: inner.rep }
  if (min === 1 && max === Number.POSITIVE_INFINITY) return { s: `(?:${inner.s})+${lazy}`, rep: inner.rep }
  if (min === 0 && max === 1) return { s: `(?:${inner.s})?${lazy}`, rep: inner.rep }
  const count = max === Number.POSITIVE_INFINITY ? min : max
  if (count <= MAX_REPEAT && inner.rep * count <= MAX_REPEAT) {
    const bound = max === Number.POSITIVE_INFINITY ? `{${min},}` : min === max ? `{${min}}` : `{${min},${max}}`
    return { s: `(?:${inner.s})${bound}${lazy}`, rep: inner.rep * count }
  }
  // beyond what the engine counts (RE2 caps a count at 1000 and the product of nested counts at 1000): the count is
  // split in chunks, which concatenated match what the whole count matches
  const chunk = Math.max(1, Math.floor(MAX_REPEAT / inner.rep))
  const atMost = max === Number.POSITIVE_INFINITY ? 0 : max - min
  if (Math.ceil((min + atMost) / chunk) * (inner.s.length + 8) > MAX_EXPANDED)
    return refuse('repeat too large for the engine')
  const body = `(?:${inner.s})`
  const run = (n: number, bound: (k: number) => string): string => {
    let out = ''
    for (let left = n; left > 0; left -= chunk) out += body + bound(Math.min(chunk, left))
    return out
  }
  const s =
    run(min, (k) => `{${k}}`) +
    (max === Number.POSITIVE_INFINITY ? `${body}*${lazy}` : run(atMost, (k) => `{0,${k}}${lazy}`))
  return { s, rep: inner.rep * Math.min(chunk, Math.max(min, atMost, 1)) }
}

function emit(node: AST.Node): Emitted {
  switch (node.type) {
    case 'Pattern':
      return alternatives(node.alternatives)
    case 'Alternative': {
      const parts = node.elements.map(emit)
      return { s: parts.map((p) => p.s).join(''), rep: Math.max(1, ...parts.map((p) => p.rep)) }
    }
    case 'Group':
    case 'CapturingGroup': {
      const inner = alternatives(node.alternatives)
      return { s: `(?:${inner.s})`, rep: inner.rep }
    }
    case 'Quantifier':
      return quantified(emit(node.element), node.min, node.max, node.greedy)
    case 'Assertion':
      if (node.kind === 'start') return plain('^')
      if (node.kind === 'end') return plain('$')
      if (node.kind === 'word') return plain(node.negate ? '\\B' : '\\b')
      return refuse(node.kind)
    case 'Character':
      return plain(cp(node.value))
    case 'CharacterSet':
      // `.` leaves out the four ECMA line terminators
      if (node.kind === 'any') return plain('[^\\n\\r\\x{2028}\\x{2029}]')
      return plain(classOf(rangesToItems(setRanges(node)), false))
    case 'CharacterClass':
      return plain(classOf(node.elements.map(classItems).join(''), node.negate))
    case 'Backreference':
      return refuse('backreference')
    default:
      return refuse(node.type)
  }
}

function alternatives(alts: AST.Alternative[]): Emitted {
  const parts = alts.map(emit)
  return { s: parts.map((p) => p.s).join('|'), rep: Math.max(1, ...parts.map((p) => p.rep)) }
}

const parser = new RegExpParser({ ecmaVersion: 2025 })

// The RE2 source of an ECMA-262 `u` pattern; throws on a syntax error, a backreference or a lookaround
export function toRe2Source(pattern: string): string {
  const ast = parser.parsePattern(pattern, 0, pattern.length, { unicode: true, unicodeSets: false })
  return emit(ast).s
}

// What Ajv builds for `pattern` and each key of `patternProperties`: `test` is a search, as JavaScript's own
export class LinearRegExp {
  private readonly program: RE2JS
  constructor(
    private readonly pattern: string,
    _flags?: string
  ) {
    this.program = RE2JS.compile(toRe2Source(pattern))
  }
  // Ajv keys its compiled patterns by this text
  toString(): string {
    return `/${this.pattern}/u`
  }
  test(input: string): boolean {
    return this.program.test(input)
  }
}
