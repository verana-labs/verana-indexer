// The credential against the `json_schema` of its CredentialSchema entry (check 3, TR-3). The rule ids TR-2 and TR-3
// follow the indexer spec as it states them (verifiable-trust-spec#94 words them).
//
// The draft comes from the `$schema` of the schema, never from a validator default. `format` is an annotation. Nothing
// is fetched: a `$ref` outside the schema fails, and so does a schema that does not compile. `pattern` and the keys of
// `patternProperties` run on RE2 (linear time) behind a parser of the ECMA-262 `u` subset the spec names.
import { createHash } from 'node:crypto'
import { type AST, RegExpParser } from '@eslint-community/regexpp'
import Ajv, { type Options, type ValidateFunction } from 'ajv'
import Ajv2019 from 'ajv/dist/2019'
import Ajv2020 from 'ajv/dist/2020'
import Ajv04 from 'ajv-draft-04'
import RE2 from 're2'
import { DRAFT_06_META_SCHEMA } from './json_schema_draft06'

export type Conformance = { ok: true } | { ok: false }

type Draft = 'draft-04' | 'draft-06' | 'draft-07' | '2019-09' | '2020-12'

// `json-schema.org/draft-0N/schema` and `json-schema.org/draft/YYYY-MM/schema`, http or https, trailing `#` optional
const DRAFT_URI = /^https?:\/\/json-schema\.org\/(?:draft-0([467])|draft\/(2019-09|2020-12))\/schema#?$/

const META_ID: Record<Draft, string> = {
  'draft-04': 'http://json-schema.org/draft-04/schema#',
  'draft-06': 'http://json-schema.org/draft-06/schema#',
  'draft-07': 'http://json-schema.org/draft-07/schema#',
  '2019-09': 'https://json-schema.org/draft/2019-09/schema',
  '2020-12': 'https://json-schema.org/draft/2020-12/schema',
}

// A `$schema` that is absent or names none of the five drafts names no draft: the spec allows no default
export function draftOf(schema: unknown): Draft | null {
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) return null
  const uri = (schema as Record<string, unknown>).$schema
  if (typeof uri !== 'string') return null
  const m = DRAFT_URI.exec(uri)
  if (m === null) return null
  return m[1] !== undefined ? (`draft-0${m[1]}` as Draft) : (m[2] as Draft)
}

// A `$ref` outside the schema, wherever it appears (the spec: nothing is fetched)
function holdsOutsideRef(node: unknown): boolean {
  if (Array.isArray(node)) return node.some(holdsOutsideRef)
  if (typeof node !== 'object' || node === null) return false
  for (const [key, value] of Object.entries(node)) {
    if (key === '$ref' && typeof value === 'string' && !value.startsWith('#')) return true
    if (holdsOutsideRef(value)) return true
  }
  return false
}

// ---- ECMA-262 `u` regular expression -> RE2 -------------------------------------------------------------------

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
const NOT_SPACE: Range[] = (() => {
  const out: Range[] = []
  let from = 0
  for (const [lo, hi] of SPACE) {
    if (lo > from) out.push([from, lo - 1])
    from = hi + 1
  }
  out.push([from, MAX_CP])
  return out
})()

const cp = (n: number): string => `\\x{${n.toString(16)}}`
const rangesToClass = (rs: Range[]): string => rs.map(([a, b]) => (a === b ? cp(a) : `${cp(a)}-${cp(b)}`)).join('')

// long names of the general categories; RE2 knows the short ones and the script names
const GENERAL_CATEGORY: Record<string, string> = {
  Letter: 'L',
  Cased_Letter: 'LC',
  Uppercase_Letter: 'Lu',
  Lowercase_Letter: 'Ll',
  Titlecase_Letter: 'Lt',
  Modifier_Letter: 'Lm',
  Other_Letter: 'Lo',
  Mark: 'M',
  Combining_Mark: 'M',
  Nonspacing_Mark: 'Mn',
  Spacing_Mark: 'Mc',
  Enclosing_Mark: 'Me',
  Number: 'N',
  Decimal_Number: 'Nd',
  digit: 'Nd',
  Letter_Number: 'Nl',
  Other_Number: 'No',
  Punctuation: 'P',
  punct: 'P',
  Connector_Punctuation: 'Pc',
  Dash_Punctuation: 'Pd',
  Open_Punctuation: 'Ps',
  Close_Punctuation: 'Pe',
  Initial_Punctuation: 'Pi',
  Final_Punctuation: 'Pf',
  Other_Punctuation: 'Po',
  Symbol: 'S',
  Math_Symbol: 'Sm',
  Currency_Symbol: 'Sc',
  Modifier_Symbol: 'Sk',
  Other_Symbol: 'So',
  Separator: 'Z',
  Space_Separator: 'Zs',
  Line_Separator: 'Zl',
  Paragraph_Separator: 'Zp',
  Other: 'C',
  Control: 'Cc',
  cntrl: 'Cc',
  Format: 'Cf',
  Surrogate: 'Cs',
  Private_Use: 'Co',
  Unassigned: 'Cn',
}

class OutsideSubset extends Error {}
const refuse = (what: string): never => {
  throw new OutsideSubset(what)
}

function property(node: AST.CharacterSet & { kind: 'property' }): string {
  const key = node.key
  const value = node.value
  const bare = value === null || value === undefined
  let name: string
  if (bare) name = GENERAL_CATEGORY[key] ?? key
  else if (key === 'General_Category' || key === 'gc') name = GENERAL_CATEGORY[value] ?? value
  else if (key === 'Script' || key === 'sc') name = value
  else return refuse(`property ${key}`)
  return `${node.negate ? '\\P' : '\\p'}{${name}}`
}

// the items of a character set, usable inside a class
function setItems(node: AST.EscapeCharacterSet | AST.UnicodePropertyCharacterSet): string {
  if (node.kind === 'property') return property(node)
  if (node.kind === 'digit') return node.negate ? '\\D' : '0-9'
  if (node.kind === 'word') return node.negate ? '\\W' : '0-9A-Za-z_'
  return rangesToClass(node.negate ? NOT_SPACE : SPACE)
}

function classItems(el: AST.CharacterClassElement): string {
  switch (el.type) {
    case 'Character':
      return cp(el.value)
    case 'CharacterClassRange':
      return `${cp(el.min.value)}-${cp(el.max.value)}`
    case 'CharacterSet':
      return setItems(el)
    default:
      return refuse(el.type)
  }
}

function emit(node: AST.Node): string {
  switch (node.type) {
    case 'Pattern':
      return alternatives(node.alternatives)
    case 'Alternative':
      return node.elements.map(emit).join('')
    case 'Group':
      if ((node as { modifiers?: unknown }).modifiers) return refuse('modifiers')
      return `(?:${alternatives(node.alternatives)})`
    case 'CapturingGroup':
      return `(${alternatives(node.alternatives)})`
    case 'Quantifier': {
      const inner = `(?:${emit(node.element)})`
      const count = node.max === Number.POSITIVE_INFINITY ? `{${node.min},}` : `{${node.min},${node.max}}`
      return `${inner}${count}${node.greedy ? '' : '?'}`
    }
    case 'Assertion':
      if (node.kind === 'start') return '^'
      if (node.kind === 'end') return '$'
      if (node.kind === 'word') return node.negate ? '\\B' : '\\b'
      return refuse(node.kind)
    case 'Character':
      return cp(node.value)
    case 'CharacterSet':
      // `.` leaves out the four ECMA line terminators
      if (node.kind === 'any') return '[^\\n\\r\\x{2028}\\x{2029}]'
      if (node.kind === 'property') return property(node)
      if (node.kind === 'digit') return node.negate ? '[^0-9]' : '[0-9]'
      if (node.kind === 'word') return node.negate ? '[^0-9A-Za-z_]' : '[0-9A-Za-z_]'
      return `[${node.negate ? '^' : ''}${rangesToClass(SPACE)}]`
    case 'CharacterClass': {
      if (node.elements.length === 0) return node.negate ? `[${cp(0)}-${cp(MAX_CP)}]` : `[^${cp(0)}-${cp(MAX_CP)}]`
      return `[${node.negate ? '^' : ''}${node.elements.map(classItems).join('')}]`
    }
    case 'Backreference':
      return refuse('backreference')
    default:
      return refuse(node.type)
  }
}

const alternatives = (alts: AST.Alternative[]): string => alts.map(emit).join('|')

const parser = new RegExpParser({ ecmaVersion: 2025 })

// The RE2 source of an ECMA-262 `u` pattern of the subset; throws on anything else
export function toRe2Source(pattern: string): string {
  const ast = parser.parsePattern(pattern, 0, pattern.length, { unicode: true, unicodeSets: false })
  return emit(ast)
}

// What Ajv calls for `pattern` and each key of `patternProperties`; a throw fails the schema at its compile
const linearRegExp = Object.assign((pattern: string, _flags: string) => new RE2(toRe2Source(pattern), 'u'), {
  code: 'new RE2',
})

// ---- validators -------------------------------------------------------------------------------------------------

const MAX_VALIDATORS = 512

const cache = new Map<string, ValidateFunction | null>()
export const conformanceStats = { compiled: 0, hits: 0 }

function build(draft: Draft): Ajv {
  const options: Options = {
    strict: false,
    validateFormats: false,
    logger: false,
    allErrors: false,
    code: { regExp: linearRegExp },
  }
  switch (draft) {
    case 'draft-04':
      return new Ajv04(options)
    case 'draft-06': {
      const ajv = new Ajv(options)
      ajv.addMetaSchema(DRAFT_06_META_SCHEMA)
      // draft-06 has no conditional keywords
      for (const keyword of ['if', 'then', 'else']) ajv.removeKeyword(keyword)
      return ajv
    }
    case 'draft-07':
      return new Ajv(options)
    case '2019-09':
      return new Ajv2019(options)
    case '2020-12':
      return new Ajv2020(options)
  }
}

function compile(draft: Draft, schema: Record<string, unknown>): ValidateFunction | null {
  try {
    if (holdsOutsideRef(schema)) return null
    // the meta-schema is looked up by its own id: spell it the canonical way whatever the http/https/`#` spelling
    return build(draft).compile({ ...schema, $schema: META_ID[draft] })
  } catch {
    return null
  }
}

function validatorOf(text: string, schema: unknown): ValidateFunction | null {
  const draft = draftOf(schema)
  if (draft === null) return null
  const key = `${draft}:${createHash('sha256').update(text).digest('hex')}`
  if (cache.has(key)) {
    conformanceStats.hits++
    const held = cache.get(key) as ValidateFunction | null
    cache.delete(key)
    cache.set(key, held)
    return held
  }
  const validate = compile(draft, schema as Record<string, unknown>)
  conformanceStats.compiled++
  cache.set(key, validate)
  if (cache.size > MAX_VALIDATORS) cache.delete(cache.keys().next().value as string)
  return validate
}

export function clearConformanceCache(): void {
  cache.clear()
  conformanceStats.compiled = 0
  conformanceStats.hits = 0
}

// `schema` is the stored `json_schema` (its text, or the parsed value); `credential` the stored credential document
export function conforms(schema: string | object, credential: unknown): Conformance {
  let text: string
  let parsed: unknown
  if (typeof schema === 'string') {
    text = schema
    try {
      parsed = JSON.parse(schema)
    } catch {
      return { ok: false }
    }
  } else {
    parsed = schema
    text = JSON.stringify(schema)
  }
  const validate = validatorOf(text, parsed)
  return validate !== null && validate(credential) === true ? { ok: true } : { ok: false }
}
