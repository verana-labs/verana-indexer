import { Buffer } from 'node:buffer'
import type { JsonRpcSuccessResponse } from '@cosmjs/json-rpc'
import { takeContiguousBlocks } from './contiguous_blocks'
import { HeightNotFound, RpcError, resultsPending } from './errors'
import type { BlockSource, GenesisDoc, RawBlock } from './source'

export interface RpcOptions {
  // heights per HTTP batch (two requests each); a node refuses more than its max_request_batch_size, default 10
  batchSize?: number
  retries?: number
  backoffMs?: number
  maxBackoffMs?: number
  timeoutMs?: number
  fetch?: typeof fetch
  sleep?: (ms: number) => Promise<void>
}

interface RpcReply {
  id: number
  result?: unknown
  error?: { code: number; message: string; data?: string }
}

interface Req {
  method: string
  params?: Record<string, string>
}

export interface RpcStatus {
  chainId: string
  latestHeight: number
  earliestHeight: number
  catchingUp: boolean
  latestBlockTime: string
}

const INTERNAL_ERROR = -32603
// invalid request, method not found, invalid params: a retry cannot help
const PERMANENT_CODES = new Set([-32600, -32601, -32602])

export function classifyRpcError(error: { code: number; message: string; data?: string }, height: number): Error {
  const text = `${error.message} ${error.data ?? ''}`
  if (/must be less than or equal to the current blockchain height/.test(text))
    return new HeightNotFound(height, 'ahead', text)
  if (/is not available, lowest height is/.test(text)) return new HeightNotFound(height, 'pruned', text)
  if (/could not find results for height/.test(text)) return new HeightNotFound(height, 'results', text)
  return new RpcError(text.trim(), error.code, !PERMANENT_CODES.has(error.code))
}

const defaultSleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

export class RpcSource implements BlockSource {
  private opts: Required<Omit<RpcOptions, 'fetch' | 'sleep'>>
  private doFetch: typeof fetch
  private sleep: (ms: number) => Promise<void>
  private seq = 0

  constructor(
    private url: string,
    opts: RpcOptions = {}
  ) {
    this.opts = {
      batchSize: opts.batchSize ?? 5,
      retries: opts.retries ?? 5,
      backoffMs: opts.backoffMs ?? 200,
      maxBackoffMs: opts.maxBackoffMs ?? 5000,
      timeoutMs: opts.timeoutMs ?? 30000,
    }
    this.doFetch = opts.fetch ?? ((input, init) => fetch(input, init))
    this.sleep = opts.sleep ?? defaultSleep
  }

  async status(): Promise<RpcStatus> {
    const r = (await this.call('status')) as {
      node_info: { network: string }
      sync_info: {
        latest_block_height: string
        earliest_block_height: string
        catching_up: boolean
        latest_block_time: string
      }
    }
    return {
      chainId: r.node_info.network,
      latestHeight: Number(r.sync_info.latest_block_height),
      earliestHeight: Number(r.sync_info.earliest_block_height),
      catchingUp: r.sync_info.catching_up,
      latestBlockTime: r.sync_info.latest_block_time,
    }
  }

  async latestHeight(): Promise<number> {
    return (await this.status()).latestHeight
  }

  async genesis(): Promise<GenesisDoc> {
    try {
      const r = (await this.call('genesis')) as { genesis: GenesisDoc }
      return r.genesis
    } catch (e) {
      if (!(e instanceof RpcError) || e.code !== INTERNAL_ERROR) throw e
    }
    const chunks: string[] = []
    let total = Number.POSITIVE_INFINITY
    while (chunks.length < total) {
      let r: { chunk?: number | string; total?: number | string; data: string }
      try {
        r = (await this.call('genesis_chunked', { chunk: String(chunks.length) })) as typeof r
      } catch (e) {
        if (chunks.length > 0 && e instanceof RpcError && e.code === INTERNAL_ERROR) break
        throw e
      }
      if (r.total !== undefined) total = Number(r.total)
      chunks.push(Buffer.from(r.data, 'base64').toString('utf8'))
    }
    return JSON.parse(chunks.join('')) as GenesisDoc
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    let height = from
    let attempt = 0
    while (height <= to) {
      const end = Math.min(to, height + this.opts.batchSize - 1)
      const settled = await this.fetchRange(height, end)
      const { blocks, firstMissingHeight } = takeContiguousBlocks(settled, height)
      for (let i = 0; i < blocks.length; i++) {
        const b = blocks[i]
        yield { height: height + i, block: b.block.result, block_results: b.blockResults.result }
      }
      if (firstMissingHeight === null) {
        height = end + 1
        attempt = 0
        continue
      }
      if (blocks.length > 0) {
        height = firstMissingHeight
        attempt = 0
        continue
      }
      const at = (firstMissingHeight - height) * 2
      const reason = [settled[at], settled[at + 1]].find(
        (s): s is PromiseRejectedResult => s?.status === 'rejected'
      )?.reason
      if (reason instanceof HeightNotFound) {
        if (reason.reason !== 'results') throw reason
        const latest = await this.latestHeight().catch(() => null)
        const known = reason.withLatest(latest)
        if (!resultsPending(known) || ++attempt > this.opts.retries) throw known
        await this.sleep(this.delay(attempt))
        continue
      }
      if (reason instanceof RpcError && !reason.transient) throw reason
      attempt++
      if (attempt > this.opts.retries) throw reason ?? new RpcError(`bad reply for height ${height}`)
      await this.sleep(this.delay(attempt))
    }
  }

  private async fetchRange(from: number, to: number): Promise<PromiseSettledResult<JsonRpcSuccessResponse>[]> {
    const reqs: Req[] = []
    const heights: number[] = []
    for (let h = from; h <= to; h++) {
      reqs.push(
        { method: 'block', params: { height: String(h) } },
        { method: 'block_results', params: { height: String(h) } }
      )
      heights.push(h, h)
    }
    const replies = await this.batch(reqs)
    return replies.map((r, i): PromiseSettledResult<JsonRpcSuccessResponse> => {
      if (r.error) return { status: 'rejected', reason: classifyRpcError(r.error, heights[i]) }
      if (r.result === undefined || r.result === null)
        return { status: 'rejected', reason: new RpcError(`empty result for height ${heights[i]}`, null, true) }
      return { status: 'fulfilled', value: { jsonrpc: '2.0', id: r.id, result: r.result } as JsonRpcSuccessResponse }
    })
  }

  private async call(method: string, params?: Record<string, string>): Promise<unknown> {
    const [reply] = await this.batch([{ method, params }])
    if (reply.error) {
      throw new RpcError(
        `${reply.error.message} ${reply.error.data ?? ''}`.trim(),
        reply.error.code,
        reply.error.code !== INTERNAL_ERROR && !PERMANENT_CODES.has(reply.error.code)
      )
    }
    return reply.result
  }

  // one HTTP batch; transport failures retried with backoff, replies returned in request order
  private async batch(reqs: Req[]): Promise<RpcReply[]> {
    const ids = reqs.map(() => ++this.seq)
    const body = JSON.stringify(
      reqs.map((r, i) => ({ jsonrpc: '2.0', id: ids[i], method: r.method, params: r.params ?? {} }))
    )
    for (let attempt = 0; ; attempt++) {
      try {
        return this.order(ids, await this.post(body))
      } catch (e) {
        const transient = !(e instanceof RpcError) || e.transient
        if (!transient || attempt >= this.opts.retries) throw e
        await this.sleep(this.delay(attempt + 1))
      }
    }
  }

  private async post(body: string): Promise<unknown> {
    let res: Response
    try {
      res = await this.doFetch(this.url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body,
        signal: AbortSignal.timeout(this.opts.timeoutMs),
      })
    } catch (e) {
      throw new RpcError(`rpc transport failure: ${(e as Error).message}`, null, true)
    }
    if (!res.ok) {
      await res.text().catch(() => '')
      throw new RpcError(`rpc http ${res.status}`, null, res.status === 429 || res.status >= 500)
    }
    try {
      return await res.json()
    } catch (e) {
      throw new RpcError(`rpc reply is not json: ${(e as Error).message}`, null, true)
    }
  }

  private order(ids: number[], payload: unknown): RpcReply[] {
    const list = Array.isArray(payload) ? (payload as RpcReply[]) : [payload as RpcReply]
    const byId = new Map(list.map((r) => [Number(r.id), r]))
    return ids.map((id) => {
      const r = byId.get(id)
      if (!r) throw new RpcError(`rpc reply misses request ${id}`, null, true)
      return r
    })
  }

  private delay(attempt: number): number {
    return Math.min(this.opts.maxBackoffMs, this.opts.backoffMs * 2 ** (attempt - 1))
  }
}
