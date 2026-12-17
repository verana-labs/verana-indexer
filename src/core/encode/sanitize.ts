// Postgres text and jsonb cannot hold U+0000, and jsonb refuses a lone surrogate; every string written to the
// database goes through here
const NUL = '\u0000'
const REPLACEMENT = String.fromCodePoint(0xfffd)
const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/g
// a lone surrogate in a JSON text is an escape
const ESCAPED_LONE = /\\u[dD][89a-fA-F][0-9a-fA-F]{2}/

export function cleanText(text: string): string {
  const clean = text.includes(NUL) ? text.split(NUL).join(REPLACEMENT) : text
  LONE_SURROGATE.lastIndex = 0
  return LONE_SURROGATE.test(clean) ? clean.replace(LONE_SURROGATE, REPLACEMENT) : clean
}

// Strings, keys and nested values; other values are returned as they are
export function cleanDeep<T>(value: T): T {
  if (typeof value === 'string') return cleanText(value) as T
  if (Array.isArray(value)) return value.map(cleanDeep) as T
  if (value !== null && typeof value === 'object' && !(value instanceof Uint8Array) && !(value instanceof Date)) {
    const out: Record<string, unknown> = {}
    for (const [k, v] of Object.entries(value)) out[cleanText(k)] = cleanDeep(v)
    return out as T
  }
  return value
}

const bigintAsText = (_key: string, value: unknown): unknown => (typeof value === 'bigint' ? value.toString() : value)

// JSON text of a jsonb value; bigint becomes a decimal string
export function jsonText(value: unknown): string {
  const text = JSON.stringify(value, bigintAsText)
  return text.includes('\\u0000') || ESCAPED_LONE.test(text) ? JSON.stringify(cleanDeep(value), bigintAsText) : text
}

// A row of text and array values for an insert: strings and string arrays cleaned
export function cleanRow<T extends Record<string, unknown>>(row: T): T {
  const out: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(row)) {
    out[k] =
      typeof v === 'string'
        ? cleanText(v)
        : Array.isArray(v)
          ? v.map((x) => (typeof x === 'string' ? cleanText(x) : x))
          : v
  }
  return out as T
}
