// JSON Canonicalization (RFC 8785) with the number rules of the node's credential schema code: a document is decoded
// as the node decodes a json_schema (strict JSON, no duplicate key, every number exactly a float64, bounded depth,
// I-JSON strings) and written with sorted keys, no whitespace and ES6 numbers.

export type JsonValue = null | boolean | number | string | JsonValue[] | JsonMap

// An object keeps its keys in a Map, so that "__proto__" and the like are plain keys
export type JsonMap = Map<string, JsonValue>

export const MAX_JSON_DEPTH = 64

export class JsonError extends Error {}

const fail = (message: string): never => {
  throw new JsonError(message)
}

const isNoncharacter = (cp: number): boolean => (cp >= 0xfdd0 && cp <= 0xfdef) || (cp & 0xfffe) === 0xfffe

// An unpaired surrogate or a noncharacter, raw or escaped, is not I-JSON
function checkString(text: string): void {
  for (let i = 0; i < text.length; i++) {
    const unit = text.charCodeAt(i)
    let cp = unit
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const low = text.charCodeAt(i + 1)
      if (!(low >= 0xdc00 && low <= 0xdfff)) fail('json schema has an unpaired surrogate escape')
      cp = (unit - 0xd800) * 0x400 + (low - 0xdc00) + 0x10000
      i++
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      fail('json schema has an unpaired surrogate escape')
    }
    if (isNoncharacter(cp)) fail(`json schema has the noncharacter U+${cp.toString(16).toUpperCase().padStart(4, '0')}`)
  }
}

// Sign, significant digits and exponent of a JSON number: the same for two numbers of the same value
function decimal(n: string): string {
  let sign = ''
  let rest = n
  if (rest.startsWith('-')) {
    sign = '-'
    rest = rest.slice(1)
  }
  const [mantissa, exponent] = rest.toLowerCase().split('e') as [string, string | undefined]
  const dot = mantissa.indexOf('.')
  const whole = dot < 0 ? mantissa : mantissa.slice(0, dot)
  const frac = dot < 0 ? '' : mantissa.slice(dot + 1)
  const digits = (whole + frac).replace(/^0+/, '')
  if (digits === '') return '0'
  const exp = exponent === undefined ? 0 : Number.parseInt(exponent, 10)
  const significant = digits.replace(/0+$/, '')
  return `${sign}${significant}e${exp - frac.length + digits.length - significant.length}`
}

// The float64 of a JSON number literal, provided it has the decimal value of the literal
function exactFloat(literal: string): number {
  const f = Number(literal)
  if (!Number.isFinite(f)) return fail(`json schema number ${literal} is out of the float64 range`)
  if (decimal(literal) !== decimal(f.toExponential())) {
    return fail(`json schema number ${literal} would be stored as ${numberToJson(f)}`)
  }
  return f
}

// ES6 Number to string, which is the JCS number form; -0 is 0
export function numberToJson(f: number): string {
  if (!Number.isFinite(f)) return fail('invalid JSON number')
  return f === 0 ? '0' : String(f)
}

const NUMBER = /-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/y
const ESCAPES: Record<string, string> = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' }

class Parser {
  private at = 0

  constructor(
    private readonly text: string,
    private readonly maxDepth: number
  ) {}

  parse(): JsonValue {
    const value = this.value(0)
    this.skip()
    if (this.at < this.text.length) return fail('invalid JSON format: data after the top-level value')
    return value
  }

  private skip(): void {
    while (this.at < this.text.length) {
      const c = this.text.charCodeAt(this.at)
      if (c !== 0x20 && c !== 0x0a && c !== 0x0d && c !== 0x09) return
      this.at++
    }
  }

  private value(depth: number): JsonValue {
    this.skip()
    const c = this.text[this.at]
    if (c === undefined) return fail('invalid JSON format: unexpected end of JSON input')
    if (c === '{' || c === '[') {
      if (depth === this.maxDepth) return fail(`json schema nests deeper than ${this.maxDepth} levels`)
      return c === '{' ? this.object(depth) : this.array(depth)
    }
    if (c === '"') return this.string()
    for (const literal of ['true', 'false', 'null'] as const) {
      if (this.text.startsWith(literal, this.at)) {
        this.at += literal.length
        return literal === 'null' ? null : literal === 'true'
      }
    }
    NUMBER.lastIndex = this.at
    const match = NUMBER.exec(this.text)
    if (match === null) return fail(`invalid JSON format: invalid character ${JSON.stringify(c)}`)
    this.at += match[0].length
    return exactFloat(match[0])
  }

  private array(depth: number): JsonValue[] {
    this.at++
    const out: JsonValue[] = []
    this.skip()
    if (this.text[this.at] === ']') {
      this.at++
      return out
    }
    for (;;) {
      out.push(this.value(depth + 1))
      this.skip()
      const c = this.text[this.at++]
      if (c === ']') return out
      if (c !== ',') return fail('invalid JSON format: expected , or ] in an array')
    }
  }

  private object(depth: number): JsonMap {
    this.at++
    const out: JsonMap = new Map()
    this.skip()
    if (this.text[this.at] === '}') {
      this.at++
      return out
    }
    for (;;) {
      this.skip()
      if (this.text[this.at] !== '"') return fail('invalid JSON format: expected a string key')
      const key = this.string()
      if (out.has(key)) return fail(`json schema has a duplicate key ${JSON.stringify(key)}`)
      this.skip()
      if (this.text[this.at++] !== ':') return fail('invalid JSON format: expected : after a key')
      out.set(key, this.value(depth + 1))
      this.skip()
      const c = this.text[this.at++]
      if (c === '}') return out
      if (c !== ',') return fail('invalid JSON format: expected , or } in an object')
    }
  }

  private string(): string {
    this.at++
    let out = ''
    for (;;) {
      const c = this.text[this.at++]
      if (c === undefined) return fail('invalid JSON format: unterminated string')
      if (c === '"') break
      if (c.charCodeAt(0) < 0x20) return fail('invalid JSON format: control character in a string')
      if (c !== '\\') {
        out += c
        continue
      }
      const e = this.text[this.at++]
      if (e === 'u') {
        const hex = this.text.slice(this.at, this.at + 4)
        if (!/^[0-9a-fA-F]{4}$/.test(hex)) return fail('invalid JSON format: invalid \\u escape')
        this.at += 4
        out += String.fromCharCode(Number.parseInt(hex, 16))
      } else if (e !== undefined && e in ESCAPES) {
        out += ESCAPES[e]
      } else {
        return fail('invalid JSON format: invalid escape in a string')
      }
    }
    checkString(out)
    return out
  }
}

export interface ParseOptions {
  maxDepth?: number
}

// Strict decode, as the node decodes a json_schema; throws JsonError
export function parseJson(text: string, options: ParseOptions = {}): JsonValue {
  return new Parser(text, options.maxDepth ?? MAX_JSON_DEPTH).parse()
}

// JCS text of a decoded value: keys by UTF-16 code units, no whitespace, ES6 numbers
export function jcs(value: JsonValue): string {
  if (value === null) return 'null'
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (typeof value === 'number') return numberToJson(value)
  if (typeof value === 'string') return JSON.stringify(value)
  if (Array.isArray(value)) return `[${value.map(jcs).join(',')}]`
  const keys = [...value.keys()].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
  return `{${keys.map((k) => `${JSON.stringify(k)}:${jcs(value.get(k) as JsonValue)}`).join(',')}}`
}

export const isJsonMap = (value: JsonValue | undefined): value is JsonMap => value instanceof Map

// The top-level object of a json_schema; anything else is refused
export function parseJsonObject(text: string): JsonMap {
  const doc = parseJson(text)
  if (!isJsonMap(doc)) return fail('json schema must be a JSON object')
  return doc
}
