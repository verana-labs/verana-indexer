import { type EcsEntry, parseEcsWhitelist } from './whitelist'

export interface ResolverSettings {
  // entries of the WL-ECS list: an Ecosystem id and the time the operator listed it
  ecsWhitelist: EcsEntry[]
  // local test network only: private addresses may be fetched
  allowPrivate: boolean
  // local test network only: host name suffixes whose addresses may be private (a redirect elsewhere is still refused)
  allowPrivateHosts: string[]
  // fetches in flight at once, and per host
  fetchConcurrency: number
  fetchPerHost: number
}

const int = (value: string | undefined, fallback: number): number => {
  const n = value === undefined || value === '' ? fallback : Number(value)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error(`not a positive integer: ${value}`)
  return n
}

const flag = (value: string | undefined): boolean => {
  if (value === undefined || value === '') return false
  if (value === 'true' || value === '1') return true
  if (value === 'false' || value === '0') return false
  throw new Error(`not a boolean: ${value}`)
}

export function resolverSettings(env: NodeJS.ProcessEnv = process.env): ResolverSettings {
  return {
    ecsWhitelist: parseEcsWhitelist(env.ECS_WHITELIST),
    allowPrivate: flag(env.RESOLVER_ALLOW_PRIVATE),
    allowPrivateHosts: (env.RESOLVER_ALLOW_PRIVATE_HOSTS ?? '')
      .split(/[\s,]+/)
      .filter((h) => h !== '')
      .map((h) => h.toLowerCase()),
    fetchConcurrency: int(env.RESOLVER_FETCH_CONCURRENCY, 64),
    fetchPerHost: int(env.RESOLVER_FETCH_PER_HOST, 16),
  }
}
