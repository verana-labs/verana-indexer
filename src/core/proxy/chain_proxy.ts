import type { ProxyClient } from './client'
import type { NodeStatusClient } from './node_status'

// What the API hands to handlers as ctx.proxy
export interface ChainProxy {
  client: ProxyClient
  node: NodeStatusClient
  // cancels every node call in flight and refuses new ones; called when the API stops
  abort?(): void
}

export function asChainProxy(value: unknown): ChainProxy | null {
  const v = value as Partial<ChainProxy> | null | undefined
  if (typeof v?.client?.earliestProxyHeight !== 'function') return null
  if (typeof v.node?.nodeInfo !== 'function' || typeof v.node?.nodeLatestHeight !== 'function') return null
  return v as ChainProxy
}
