// The regular expressions of the limit in [TR-3]: only the constructs it lists, with the meaning ECMA-262 gives them
// under the `u` flag alone, run on a linear-time engine (RE2JS). Nothing is timed or sized: a pattern within the limit
// always builds and always finishes.
import { type AST, RegExpParser } from '@eslint-community/regexpp'
import { RE2JS } from 're2js'

// A pattern with a construct the limit leaves out, or that is no ECMA-262 `u` pattern
export class OutsideLimit extends Error {}
const outside = (what: string): never => {
  throw new OutsideLimit(what)
}

type Range = [number, number]
const MAX_CP = 0x10ffff
// the counts of repetitions that enclose one another, multiplied
const MAX_PRODUCT = 1000

// WhiteSpace and LineTerminator of ECMA-262 with Space_Separator of Unicode 16.0.0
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
const DIGIT: Range[] = [[0x30, 0x39]]
const WORD: Range[] = [
  [0x30, 0x39],
  [0x41, 0x5a],
  [0x5f, 0x5f],
  [0x61, 0x7a],
]
// `.` leaves out the line terminators
const DOT: Range[] = [
  [0, 0x09],
  [0x0b, 0x0c],
  [0x0e, 0x2027],
  [0x202a, MAX_CP],
]

const cp = (n: number): string => `\\x{${n.toString(16)}}`
const NONE = `[^${cp(0)}-${cp(MAX_CP)}]`

function sorted(rs: Range[]): Range[] {
  const out: Range[] = []
  for (const [lo, hi] of [...rs].sort((a, b) => a[0] - b[0])) {
    const last = out[out.length - 1]
    if (last !== undefined && lo <= last[1] + 1) last[1] = Math.max(last[1], hi)
    else out.push([lo, hi])
  }
  return out
}

function complement(rs: Range[]): Range[] {
  const out: Range[] = []
  let from = 0
  for (const [lo, hi] of sorted(rs)) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  if (from <= MAX_CP) out.push([from, MAX_CP])
  return out
}

const classOf = (rs: Range[]): string =>
  rs.length === 0 ? NONE : `[${rs.map(([a, b]) => (a === b ? cp(a) : `${cp(a)}-${cp(b)}`)).join('')}]`

// ---- the constructs of [TR-3] -----------------------------------------------------------------------------------

const ESCAPED = /^\\[\^$\\.*+?()[\]{}|/]$/
const CONTROL = /^\\[tnrfv]$/
const HEX = /^\\x[0-9A-Fa-f]{2}$/
const UNICODE = /^\\u[0-9A-Fa-f]{4}(?:\\u[0-9A-Fa-f]{4})?$/
const UNICODE_BRACED = /^\\u\{[0-9A-Fa-f]+\}$/

// a character written as itself or as one of the escapes the limit lists
function character(node: AST.Character, inClass: boolean): Range {
  const raw = node.raw
  const listed =
    !raw.startsWith('\\') ||
    ESCAPED.test(raw) ||
    CONTROL.test(raw) ||
    HEX.test(raw) ||
    UNICODE.test(raw) ||
    UNICODE_BRACED.test(raw) ||
    (inClass && raw === '\\-')
  if (!listed) outside(`escape ${raw}`)
  return [node.value, node.value]
}

// \d \w \s and their complements
function escapeSet(node: AST.CharacterSet): Range[] {
  if (node.kind === 'property') return outside('Unicode property')
  if (node.kind === 'any') return DOT
  const set = node.kind === 'digit' ? DIGIT : node.kind === 'word' ? WORD : SPACE
  return node.negate ? complement(set) : sorted(set)
}

function classElement(el: AST.CharacterClassElement): Range[] {
  switch (el.type) {
    case 'Character':
      return [character(el, true)]
    case 'CharacterClassRange':
      return [[character(el.min, true)[0], character(el.max, true)[1]]]
    case 'CharacterSet':
      return escapeSet(el)
    default:
      return outside(el.type)
  }
}

// `s` is the RE2 source; `empty` when it matches the empty string only; `product` the largest product of the counts of
// the counted repetitions that enclose one another, those inside the node included
interface Emitted {
  s: string
  empty: boolean
  product: number
}
const piece = (s: string, empty = false, product = 1): Emitted => ({ s, empty, product })
const largest = (parts: Emitted[]): number => (parts.length === 0 ? 1 : Math.max(...parts.map((p) => p.product)))

function emit(node: AST.Node): Emitted {
  switch (node.type) {
    case 'Pattern':
      return alternatives(node.alternatives)
    case 'Alternative': {
      const parts = node.elements.map(emit)
      return piece(
        parts.map((p) => p.s).join(''),
        parts.every((p) => p.empty),
        largest(parts)
      )
    }
    case 'Group': {
      if (node.modifiers !== null && node.modifiers !== undefined) outside('modifier')
      const inner = alternatives(node.alternatives)
      return piece(`(?:${inner.s})`, inner.empty, inner.product)
    }
    case 'CapturingGroup': {
      if (node.name !== null) outside('named group')
      const inner = alternatives(node.alternatives)
      return piece(`(?:${inner.s})`, inner.empty, inner.product)
    }
    case 'Quantifier':
      return quantified(node)
    case 'Assertion':
      if (node.kind === 'start') return piece('^')
      if (node.kind === 'end') return piece('$')
      return outside(node.kind === 'word' ? 'word boundary' : 'lookaround')
    case 'Character':
      return piece(cp(character(node, false)[0]))
    case 'CharacterSet':
      return piece(classOf(escapeSet(node)))
    case 'CharacterClass': {
      const set = sorted(node.elements.flatMap(classElement))
      return piece(classOf(node.negate ? complement(set) : set))
    }
    case 'Backreference':
      return outside('backreference')
    default:
      return outside(node.type)
  }
}

function alternatives(alts: AST.Alternative[]): Emitted {
  const parts = alts.map(emit)
  return piece(
    parts.map((p) => p.s).join('|'),
    parts.every((p) => p.empty),
    largest(parts)
  )
}

function quantified(node: AST.Quantifier): Emitted {
  const { min, max, greedy } = node
  const counted = node.raw.slice(node.element.raw.length).startsWith('{')
  // `{n}` and `{n,m}` count m, `{n,}` counts n; `{0,}` is `*`, which is not counted
  const count = !counted ? 1 : max === Number.POSITIVE_INFINITY ? Math.max(min, 1) : max
  const inner = emit(node.element)
  const product = count * inner.product
  // what repeats nothing, or repeats the empty match, leaves no repetition for the engine to count
  if (max === 0 || inner.empty) return piece('(?:)', true, product)
  const lazy = greedy ? '' : '?'
  const body = `(?:${inner.s})`
  if (min === 0 && max === Number.POSITIVE_INFINITY) return piece(`${body}*${lazy}`, false, product)
  if (min === 1 && max === Number.POSITIVE_INFINITY) return piece(`${body}+${lazy}`, false, product)
  if (min === 0 && max === 1) return piece(`${body}?${lazy}`, false, product)
  const bound = max === Number.POSITIVE_INFINITY ? `{${min},}` : min === max ? `{${min}}` : `{${min},${max}}`
  return piece(`${body}${bound}${lazy}`, false, product)
}

const parser = new RegExpParser({ ecmaVersion: 2025 })

// The RE2 source of a pattern within the limit; throws OutsideLimit otherwise
export function toRe2Source(pattern: string): string {
  let ast: AST.Pattern
  try {
    ast = parser.parsePattern(pattern, 0, pattern.length, { unicode: true, unicodeSets: false })
  } catch (e) {
    throw new OutsideLimit(`not a u pattern: ${(e as Error).message}`)
  }
  const out = emit(ast)
  if (out.product > MAX_PRODUCT) outside(`counts multiply to ${out.product}`)
  return out.s
}

export function withinLimit(pattern: string): boolean {
  try {
    toRe2Source(pattern)
    return true
  } catch (e) {
    if (e instanceof OutsideLimit) return false
    throw e
  }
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
