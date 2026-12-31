import { callWithTimeout, fetchTransport, type Transport } from './transport'

export interface NodeInfo {
  chain_id: string
  app_name: string
  node_version: string
  cosmos_sdk_version: string
}

export interface NodeStatusOptions {
  transport?: Transport
  timeoutMs?: number
  cacheMs?: number
  now?: () => number
}

const NODE_INFO = '/cosmos/base/tendermint/v1beta1/node_info'
const LATEST_BLOCK = '/cosmos/base/tendermint/v1beta1/blocks/latest'

// node_info and latest height of the current chain's node; null on any failure, both cached briefly (failures too)
export class NodeStatusClient {
  private transport: Transport
  private timeoutMs: number
  private cacheMs: number
  private now: () => number
  private cache = new Map<string, { at: number; value: Promise<unknown> }>()

  constructor(
    private baseUrl: string | undefined,
    opts: NodeStatusOptions = {}
  ) {
    this.transport = opts.transport ?? fetchTransport
    this.timeoutMs = opts.timeoutMs ?? 1000
    this.cacheMs = opts.cacheMs ?? 5000
    this.now = opts.now ?? Date.now
  }

  nodeInfo(): Promise<NodeInfo | null> {
    return this.cached(NODE_INFO, (j) => {
      const d = j as { default_node_info?: { network?: unknown }; application_version?: Record<string, unknown> }
      const chainId = d?.default_node_info?.network
      if (typeof chainId !== 'string' || !chainId) return null
      const v = d.application_version ?? {}
      const str = (x: unknown) => (typeof x === 'string' ? x : '')
      return {
        chain_id: chainId,
        app_name: str(v.app_name),
        node_version: str(v.version),
        cosmos_sdk_version: str(v.cosmos_sdk_version),
      }
    })
  }

  // `atLeast`: a cached height below it is refetched once
  async nodeLatestHeight(atLeast = 0): Promise<number | null> {
    const seen = this.cache.get(LATEST_BLOCK)
    const height = await this.latest()
    if (height === null || height >= atLeast) return height
    if (this.cache.get(LATEST_BLOCK) === seen) this.cache.delete(LATEST_BLOCK)
    return this.latest()
  }

  private latest(): Promise<number | null> {
    return this.cached(LATEST_BLOCK, (j) => {
      const h = Number((j as { block?: { header?: { height?: unknown } } })?.block?.header?.height)
      return Number.isSafeInteger(h) && h > 0 ? h : null
    })
  }

  private cached<T>(route: string, map: (json: unknown) => T | null): Promise<T | null> {
    const hit = this.cache.get(route)
    if (hit && this.now() - hit.at < this.cacheMs) return hit.value as Promise<T | null>
    const value = this.fetchJson(route).then((j) => (j === undefined ? null : map(j)))
    this.cache.set(route, { at: this.now(), value })
    return value
  }

  private async fetchJson(route: string): Promise<unknown | undefined> {
    if (!this.baseUrl) return undefined
    try {
      const res = await callWithTimeout(this.transport, this.baseUrl + route, {}, this.timeoutMs)
      if (res.status < 200 || res.status >= 300) return undefined
      return JSON.parse(res.body)
    } catch {
      return undefined
    }
  }
}
