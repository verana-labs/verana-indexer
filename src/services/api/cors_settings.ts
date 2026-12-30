export interface CorsSettings {
  origin: string | string[]
  methods: string[]
}

const DEFAULT_ORIGINS = '*'
const DEFAULT_METHODS = 'GET,POST,OPTIONS'
const DISABLED_VALUES = ['0', 'false', 'no']

function splitList(value: string): string[] {
  return value
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0)
}

export function buildCorsSettings(env: NodeJS.ProcessEnv = process.env): CorsSettings | undefined {
  if (DISABLED_VALUES.includes((env.CORS_ENABLED ?? '').trim().toLowerCase())) return undefined

  // an origin has no path, and its case does not count
  const origins = splitList(env.CORS_ORIGINS || DEFAULT_ORIGINS).map((o) => o.toLowerCase().replace(/\/+$/, ''))
  const methods = splitList(env.CORS_METHODS || DEFAULT_METHODS).map((method) => method.toUpperCase())

  return {
    origin: origins.length === 0 || origins.includes('*') ? '*' : origins,
    methods: methods.length === 0 ? splitList(DEFAULT_METHODS) : methods,
  }
}

export const originAllowed = (settings: CorsSettings, origin: string): boolean =>
  [settings.origin].flat().some((entry) => matches(entry, origin.toLowerCase()))

// `*` stands for any characters: `https://*.verana.network` allows every subdomain
function matches(entry: string, origin: string): boolean {
  const [head, ...middle] = entry.split('*')
  const tail = middle.pop()
  if (tail === undefined) return entry === origin
  if (!origin.startsWith(head)) return false
  let at = head.length
  for (const part of middle) {
    const found = origin.indexOf(part, at)
    if (found < 0) return false
    at = found + part.length
  }
  return origin.length - tail.length >= at && origin.endsWith(tail)
}
