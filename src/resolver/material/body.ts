// Levels of nesting a fetched body may have
export const MAX_BODY_DEPTH = 128

const utf8 = new TextDecoder('utf-8', { fatal: true })

const LONE_SURROGATE = /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/

// a string the store cannot hold: a NUL, or a surrogate with no partner
const unstorable = (text: string): boolean => text.includes('\0') || LONE_SURROGATE.test(text)

function storable(value: unknown): boolean {
  const pending: [unknown, number][] = [[value, 0]]
  for (let next = pending.pop(); next; next = pending.pop()) {
    const [v, depth] = next
    if (typeof v === 'string') {
      if (unstorable(v)) return false
    } else if (typeof v === 'number') {
      if (!Number.isFinite(v)) return false
    } else if (typeof v === 'object' && v !== null) {
      if (depth === MAX_BODY_DEPTH) return false
      if (Array.isArray(v)) for (const item of v) pending.push([item, depth + 1])
      else
        for (const [key, item] of Object.entries(v)) {
          if (unstorable(key)) return false
          pending.push([item, depth + 1])
        }
    }
  }
  return true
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
