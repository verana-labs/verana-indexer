export interface ProxyConfig {
  currentUrl: string | undefined
  urls: Record<string, string>
  concurrency: number
}

// Node calls in flight at once when PROXY_CONCURRENCY is not set
export const DEFAULT_PROXY_CONCURRENCY = 32

// PROXY_CONCURRENCY: a whole number, at least 1; anything else is the default
export function proxyConcurrency(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.PROXY_CONCURRENCY?.trim()
  const n = raw ? Number(raw) : Number.NaN
  return Number.isInteger(n) ? Math.max(1, n) : DEFAULT_PROXY_CONCURRENCY
}

const trimUrl = (u: string) => u.trim().replace(/\/+$/, '')

// NODE_REST_URL serves the current chain, NODE_REST_URLS maps earlier chain ids to their nodes
export function parseProxyConfig(env: NodeJS.ProcessEnv = process.env): ProxyConfig {
  const currentUrl = env.NODE_REST_URL?.trim() ? trimUrl(env.NODE_REST_URL) : undefined
  const urls: Record<string, string> = {}
  const raw = env.NODE_REST_URLS?.trim()
  if (raw) {
    let parsed: unknown
    try {
      parsed = JSON.parse(raw)
    } catch (e) {
      throw new Error(`NODE_REST_URLS is not valid JSON: ${(e as Error).message}`)
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed))
      throw new Error('NODE_REST_URLS must be a JSON object of chain id to URL')
    for (const [chainId, url] of Object.entries(parsed)) {
      if (typeof url !== 'string' || !url.trim()) throw new Error(`NODE_REST_URLS: URL of ${chainId} must be a string`)
      urls[chainId] = trimUrl(url)
    }
  }
  return { currentUrl, urls, concurrency: proxyConcurrency(env) }
}

// node URL per chain id; NODE_REST_URL wins for the current chain
export function nodeUrlMap(config: ProxyConfig, currentChainId: string | undefined): Record<string, string> {
  const map = { ...config.urls }
  if (config.currentUrl && currentChainId) map[currentChainId] = config.currentUrl
  return map
}
