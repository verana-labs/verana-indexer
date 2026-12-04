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

  const origins = splitList(env.CORS_ORIGINS || DEFAULT_ORIGINS)
  const methods = splitList(env.CORS_METHODS || DEFAULT_METHODS).map((method) => method.toUpperCase())

  return {
    origin: origins.length === 0 || origins.includes('*') ? '*' : origins,
    methods: methods.length === 0 ? splitList(DEFAULT_METHODS) : methods,
  }
}
