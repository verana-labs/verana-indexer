import { type ChainProxy, NodeStatusClient, nodeUrlMap, ProxyClient, parseProxyConfig } from '../core/proxy'
import { fetchTransport, type Transport } from '../core/proxy/transport'
import type { ApiState, StateCache } from './framework/state'

// The proxy handed to handlers: node URLs from NODE_REST_URL and NODE_REST_URLS, segments from the cached indexer state
export function createChainProxy(state: StateCache, env: NodeJS.ProcessEnv = process.env): ChainProxy {
  const config = parseProxyConfig(env)
  // every node call also ends when the API stops
  const stopping = new AbortController()
  const transport: Transport = (url, init) =>
    fetchTransport(url, {
      ...init,
      signal: init.signal ? AbortSignal.any([init.signal, stopping.signal]) : stopping.signal,
    })
  let urls: Record<string, string> = {}
  const snapshot = (): ApiState | null => state.peek()
  const segmentFor = (height: number) => {
    const current = snapshot()
    if (!current) return undefined
    const last = current.segments[current.segments.length - 1]
    // after a restart NODE_REST_URL serves the new chain only
    urls = nodeUrlMap(config, last?.chainId)
    return current.segments.find((s) => height >= s.initialHeight && (s.lastHeight === null || height <= s.lastHeight))
  }
  return {
    client: new ProxyClient({
      segmentFor,
      get urls() {
        return urls
      },
      processedHeight: () => snapshot()?.processedHeight ?? 0,
      transport,
      concurrency: config.concurrency,
    }),
    node: new NodeStatusClient(config.currentUrl, { transport }),
    abort: () => stopping.abort(),
  }
}

// Starts the earliest-height search of the current segment, so the first status call finds it cached;
// it waits for the first processed block when the index has no segment yet
export async function warmEarliest(
  proxy: ChainProxy,
  state: StateCache,
  onProcessed: (listener: (height: number | null) => void) => () => void
): Promise<void> {
  const start = async (): Promise<boolean> => {
    const current = (await state.get()).segments.at(-1)
    if (!current) return false
    await proxy.client.earliestProxyHeight(current.initialHeight, () => proxy.node.nodeLatestHeight())
    return true
  }
  if (await start().catch(() => false)) return
  const off = onProcessed(() => {
    off()
    void start().catch(() => undefined)
  })
}
