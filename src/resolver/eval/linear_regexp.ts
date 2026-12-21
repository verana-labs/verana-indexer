// An ECMA-262 (16th edition, 2025) `u` regular expression run on a linear-time engine (RE2JS). The syntax limit is
// the spec's: no backreference and no lookaround; every other construct of the grammar is translated, including the
// `i`, `m` and `s` modifier groups, and a pattern is never refused for lack of an engine feature. Semantics are those
// of JavaScript's own RegExp (`.`, `\s`, `\w`, `\b`, `^`, `$`, `u`-mode escapes) with Unicode 16.0.0 (`unicode16.ts`).
//
// Budget (deterministic, nothing is timed): `size` estimates the instructions of the program, and
//  - a pattern whose size passes MAX_PROGRAM_SIZE, or whose RE2 source passes MAX_SOURCE_LENGTH, cannot be built;
//  - a match of `size` x (input length + 1) steps beyond MAX_MATCH_STEPS is not run.
// Both throw RegexBudgetError. The bound is the indexer's own: the spec lets two indexers differ on a pattern whose
// cost the credential schema does not bound.
import { type AST, RegExpParser } from '@eslint-community/regexpp'
import { RE2JS } from 're2js'
import { complement, contains, foldClosure, MAX_CP, merge, propertyRanges, type Range } from './unicode16'

export class OutsideSubset extends Error {}
const refuse = (what: string): never => {
  throw new OutsideSubset(what)
}

// A pattern too large to build, or a match too large to finish, within the budget above
export class RegexBudgetError extends Error {}

export const MAX_PROGRAM_SIZE = 262_144
export const MAX_SOURCE_LENGTH = 4_000_000
export const MAX_MATCH_STEPS = 134_217_728

// ECMA WhiteSpace and LineTerminator: tab, vertical tab, form feed, U+FEFF, the line terminators and Space_Separator
// (Unicode 16.0.0)
const SPACE: Range[] = merge([
  [0x09, 0x0d],
  [0xfeff, 0xfeff],
  [0x2028, 0x2029],
  ...(propertyRanges('Zs', null) as Range[]),
])
const WORD: Range[] = [
  [0x30, 0x39],
  [0x41, 0x5a],
  [0x5f, 0x5f],
  [0x61, 0x7a],
]

const cp = (n: number): string => `\\x{${n.toString(16)}}`
const rangesToItems = (rs: Range[]): string => rs.map(([a, b]) => (a === b ? cp(a) : `${cp(a)}-${cp(b)}`)).join('')
// a class that matches nothing / any code point
const NONE = `[^${cp(0)}-${cp(MAX_CP)}]`
const classOf = (rs: Range[]): string => (rs.length === 0 ? NONE : `[${rangesToItems(rs)}]`)

// ---- flags, and what the engine cannot say ------------------------------------------------------------------------

interface Flags {
  i: boolean
  m: boolean
  s: boolean
}

// RE2's `^` and `$` of multiline mode know `\n` only and its `\b` knows ASCII word characters only. A pattern whose
// sets do not tell the other ECMA line terminators from `\n` (or U+017F and U+212A from `s` and `k`) is run on the
// input with the others replaced; one that does is not run on an input that has them.
const EXTRA_LT = [0x0d, 0x2028, 0x2029]
const EXTRA_WORD: [number, number][] = [
  [0x17f, 0x73],
  [0x212a, 0x6b],
]
const EXTRA_LT_TEXT = /[\r\u2028\u2029]/
const EXTRA_WORD_TEXT = /[\u017f\u212a]/

class Build {
  multilineAnchor = false
  splitsLT = false
  wordBoundaryI = false
  wordBoundaryPlain = false
  splitsWord = false
  note(rs: Range[]): void {
    for (const t of EXTRA_LT) if (contains(rs, t) !== contains(rs, 0x0a)) this.splitsLT = true
    for (const [x, base] of EXTRA_WORD) if (contains(rs, x) !== contains(rs, base)) this.splitsWord = true
  }
}

// ---- Unicode property escapes ---------------------------------------------------------------------------------------

function propertyOf(node: AST.CharacterSet & { kind: 'property' }): Range[] {
  const value = node.value === null || node.value === undefined ? null : node.value
  const rs = propertyRanges(node.key, value)
  if (rs === null) return refuse(`property ${value === null ? node.key : `${node.key}=${value}`}`)
  return node.negate ? complement(rs) : rs
}

// ---- AST -> RE2 syntax ------------------------------------------------------------------------------------------------

// `rep` is the product of the counts of the native repeats nested at the deepest, which RE2 caps at 1000;
// `n` estimates the instructions of the program
interface Emitted {
  s: string
  rep: number
  n: number
}
const MAX_REPEAT = 1000

const plain = (s: string, n = 1): Emitted => ({ s, rep: 1, n })

// the set an escape or a property names, before `i` closes it
function setRanges(node: AST.EscapeCharacterSet | AST.UnicodePropertyCharacterSet, f: Flags): Range[] {
  if (node.kind === 'property') return propertyOf(node)
  if (node.kind === 'digit') return node.negate ? complement([[0x30, 0x39]]) : [[0x30, 0x39]]
  if (node.kind === 'word') {
    // WordCharacters: with `i`, also what folds onto a word character (U+017F, U+212A)
    const w = f.i ? foldClosure(WORD) : WORD
    return node.negate ? complement(w) : w
  }
  return node.negate ? complement(SPACE) : SPACE
}

function classElement(el: AST.CharacterClassElement, f: Flags): Range[] {
  switch (el.type) {
    case 'Character':
      return [[el.value, el.value]]
    case 'CharacterClassRange':
      return [[el.min.value, el.max.value]]
    case 'CharacterSet':
      return setRanges(el as AST.EscapeCharacterSet | AST.UnicodePropertyCharacterSet, f)
    default:
      return refuse(el.type)
  }
}

// CharacterSetMatcher: with `i` a code point matches when one that folds as it does is in the set; `[^...]` inverts that
function matcher(set: Range[], negate: boolean, f: Flags, b: Build): Emitted {
  const merged = merge(set)
  const closed = f.i ? foldClosure(merged) : merged
  b.note(closed)
  return plain(classOf(negate ? complement(closed) : closed))
}

function quantified(inner: Emitted, min: number, max: number, greedy: boolean): Emitted {
  const lazy = greedy ? '' : '?'
  if (max === 0) return plain('(?:)')
  // instructions of the copies the repeat stands for
  const copies = max === Number.POSITIVE_INFINITY ? min + 1 : max
  const n = (inner.n + 1) * Math.max(copies, 1)
  if (n > MAX_PROGRAM_SIZE) throw new RegexBudgetError(`pattern of about ${n} instructions, limit ${MAX_PROGRAM_SIZE}`)
  if (min === 0 && max === Number.POSITIVE_INFINITY) return { s: `(?:${inner.s})*${lazy}`, rep: inner.rep, n }
  if (min === 1 && max === Number.POSITIVE_INFINITY) return { s: `(?:${inner.s})+${lazy}`, rep: inner.rep, n }
  if (min === 0 && max === 1) return { s: `(?:${inner.s})?${lazy}`, rep: inner.rep, n }
  const count = max === Number.POSITIVE_INFINITY ? min : max
  if (count <= MAX_REPEAT && inner.rep * count <= MAX_REPEAT) {
    const bound = max === Number.POSITIVE_INFINITY ? `{${min},}` : min === max ? `{${min}}` : `{${min},${max}}`
    return { s: `(?:${inner.s})${bound}${lazy}`, rep: inner.rep * count, n }
  }
  // beyond what the engine counts (RE2 caps a count at 1000 and the product of nested counts at 1000): the count is
  // split in chunks, which concatenated match what the whole count matches
  const chunk = Math.max(1, Math.floor(MAX_REPEAT / inner.rep))
  const atMost = max === Number.POSITIVE_INFINITY ? 0 : max - min
  if (Math.ceil((min + atMost) / chunk) * (inner.s.length + 8) > MAX_SOURCE_LENGTH)
    throw new RegexBudgetError('pattern source too large')
  const body = `(?:${inner.s})`
  const run = (k: number, bound: (k: number) => string): string => {
    let out = ''
    for (let left = k; left > 0; left -= chunk) out += body + bound(Math.min(chunk, left))
    return out
  }
  const s =
    run(min, (k) => `{${k}}`) +
    (max === Number.POSITIVE_INFINITY ? `${body}*${lazy}` : run(atMost, (k) => `{0,${k}}${lazy}`))
  return { s, rep: inner.rep * Math.min(chunk, Math.max(min, atMost, 1)), n }
}

// the flags a modifier group sets for what it holds: `(?i-m:...)` adds `i` and removes `m`
function modified(f: Flags, mods: AST.Modifiers | null): Flags {
  if (mods === null) return f
  const { add, remove } = mods
  return {
    i: add.ignoreCase ? true : remove?.ignoreCase ? false : f.i,
    m: add.multiline ? true : remove?.multiline ? false : f.m,
    s: add.dotAll ? true : remove?.dotAll ? false : f.s,
  }
}

function emit(node: AST.Node, f: Flags, b: Build): Emitted {
  switch (node.type) {
    case 'Pattern':
      return alternatives(node.alternatives, f, b)
    case 'Alternative': {
      const parts = node.elements.map((e) => emit(e, f, b))
      return {
        s: parts.map((p) => p.s).join(''),
        rep: Math.max(1, ...parts.map((p) => p.rep)),
        n: parts.reduce((sum, p) => sum + p.n, 0),
      }
    }
    case 'Group': {
      const inner = alternatives(node.alternatives, modified(f, node.modifiers), b)
      return { s: `(?:${inner.s})`, rep: inner.rep, n: inner.n }
    }
    case 'CapturingGroup': {
      const inner = alternatives(node.alternatives, f, b)
      return { s: `(?:${inner.s})`, rep: inner.rep, n: inner.n }
    }
    case 'Quantifier':
      return quantified(emit(node.element, f, b), node.min, node.max, node.greedy)
    case 'Assertion':
      if (node.kind === 'start') {
        b.multilineAnchor ||= f.m
        return plain(f.m ? '(?m:^)' : '^')
      }
      if (node.kind === 'end') {
        b.multilineAnchor ||= f.m
        return plain(f.m ? '(?m:$)' : '$')
      }
      if (node.kind === 'word') {
        if (f.i) b.wordBoundaryI = true
        else b.wordBoundaryPlain = true
        return plain(node.negate ? '\\B' : '\\b')
      }
      return refuse(node.kind)
    case 'Character': {
      if (!f.i) {
        b.note([[node.value, node.value]])
        return plain(cp(node.value))
      }
      return matcher([[node.value, node.value]], false, f, b)
    }
    case 'CharacterSet':
      // `.` leaves out the four ECMA line terminators, unless `s`
      if (node.kind === 'any') return plain(f.s ? classOf([[0, MAX_CP]]) : '[^\\n\\r\\x{2028}\\x{2029}]')
      return matcher(setRanges(node, f), false, f, b)
    case 'CharacterClass':
      return matcher(
        node.elements.flatMap((el) => classElement(el, f)),
        node.negate,
        f,
        b
      )
    case 'Backreference':
      return refuse('backreference')
    default:
      return refuse(node.type)
  }
}

function alternatives(alts: AST.Alternative[], f: Flags, b: Build): Emitted {
  const parts = alts.map((a) => emit(a, f, b))
  return {
    s: parts.map((p) => p.s).join('|'),
    rep: Math.max(1, ...parts.map((p) => p.rep)),
    n: parts.reduce((sum, p) => sum + p.n, 0) + Math.max(0, parts.length - 1),
  }
}

const parser = new RegExpParser({ ecmaVersion: 2025 })

interface Built {
  source: string
  size: number
  // what is done to an input before the engine reads it
  mapLT: boolean
  refuseLT: boolean
  mapWord: boolean
  refuseWord: boolean
}

function build(pattern: string): Built {
  const ast = parser.parsePattern(pattern, 0, pattern.length, { unicode: true, unicodeSets: false })
  const b = new Build()
  const out = emit(ast, { i: false, m: false, s: false }, b)
  if (out.s.length > MAX_SOURCE_LENGTH) throw new RegexBudgetError('pattern source too large')
  const word = b.wordBoundaryI
  const lt = b.multilineAnchor
  return {
    source: out.s,
    size: out.n + 2,
    mapLT: lt && !b.splitsLT,
    refuseLT: lt && b.splitsLT,
    mapWord: word && !(b.wordBoundaryPlain || b.splitsWord),
    refuseWord: word && (b.wordBoundaryPlain || b.splitsWord),
  }
}

// The RE2 source of an ECMA-262 `u` pattern; throws on a syntax error, a backreference or a lookaround
export function toRe2Source(pattern: string): string {
  return build(pattern).source
}

// What Ajv builds for `pattern` and each key of `patternProperties`: `test` is a search, as JavaScript's own
export class LinearRegExp {
  private readonly program: RE2JS
  private readonly built: Built
  constructor(
    private readonly pattern: string,
    _flags?: string
  ) {
    this.built = build(pattern)
    if (this.built.size > MAX_PROGRAM_SIZE)
      throw new RegexBudgetError(`pattern of about ${this.built.size} instructions, limit ${MAX_PROGRAM_SIZE}`)
    this.program = RE2JS.compile(this.built.source)
  }
  // the estimated instructions of the program, as the budget counts them
  get size(): number {
    return this.built.size
  }
  // Ajv keys its compiled patterns by this text
  toString(): string {
    return `/${this.pattern}/u`
  }
  test(input: string): boolean {
    if (this.built.size * (input.length + 1) > MAX_MATCH_STEPS)
      throw new RegexBudgetError(
        `${this.built.size} instructions on ${input.length} characters, limit ${MAX_MATCH_STEPS}`
      )
    return this.program.test(this.read(input))
  }
  private read(input: string): string {
    let text = input
    const { mapLT, refuseLT, mapWord, refuseWord } = this.built
    if ((mapLT || refuseLT) && EXTRA_LT_TEXT.test(text)) {
      if (refuseLT) throw new RegexBudgetError('multiline anchor on a line terminator the pattern tells apart')
      text = text.replace(/[\r\u2028\u2029]/g, '\n')
    }
    if ((mapWord || refuseWord) && EXTRA_WORD_TEXT.test(text)) {
      if (refuseWord) throw new RegexBudgetError('word boundary on a character the pattern tells apart')
      text = text.replace(/\u017f/g, 's').replace(/\u212a/g, 'k')
    }
    return text
  }
}
