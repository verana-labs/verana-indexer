// Levels of nesting a fetched body may have
export const MAX_BODY_DEPTH = 128

const utf8 = new TextDecoder('utf-8', { fatal: true })

const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/

// a string the store cannot hold: a NUL, or a surrogate with no partner
const unstorable = (text: string): boolean => text.includes('\0') || LONE_SURROGATE.test(text)

// The depth limit bounds the recursion
function storable(value: unknown, depth = 0): boolean {
  if (typeof value === 'string') return !unstorable(value)
  if (typeof value === 'number') return Number.isFinite(value)
  if (typeof value !== 'object' || value === null) return true
  if (depth === MAX_BODY_DEPTH) return false
  if (Array.isArray(value)) return value.every((item) => storable(item, depth + 1))
  return Object.entries(value).every(([key, item]) => !unstorable(key) && storable(item, depth + 1))
}

// The JSON value of a fetched body; undefined when the body is no JSON or holds a value that cannot be kept
export function parseBody(bytes: Uint8Array | string): unknown {
  let json: unknown
  try {
    json = JSON.parse(typeof bytes === 'string' ? bytes : utf8.decode(bytes))
  } catch {
    return undefined
  }
  return storable(json) ? json : undefined
}
