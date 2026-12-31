import { Buffer } from 'node:buffer'
import { isTransient } from '../../../../src/core/apply/status'
import { RpcError } from '../../../../src/core/fetch/errors'
import { classifyRpcError, RpcSource } from '../../../../src/core/fetch/rpc_source'
import { collect } from './helpers'

interface Req {
  id: number
  method: string
  params: Record<string, string>
}

type Handler = (req: Req) => { result?: unknown; error?: { code: number; message: string; data?: string } }

const blockResult = (h: number) => ({ block: { header: { height: String(h) } } })
const resultsResult = (h: number) => ({ height: String(h), txs_results: null })

function chain(last: number, extra?: (req: Req) => ReturnType<Handler> | undefined): Handler {
  return (req) => {
    const pre = extra?.(req)
    if (pre) return pre
    if (req.method === 'status') {
      return {
        result: {
          node_info: { network: 'test-1' },
          sync_info: {
            latest_block_height: String(last),
            earliest_block_height: '1',
            catching_up: false,
            latest_block_time: 't',
          },
        },
      }
    }
    const h = Number(req.params.height)
    if (h > last) {
      return {
        error: {
          code: -32603,
          message: 'Internal error',
          data: `height ${h} must be less than or equal to the current blockchain height ${last}`,
        },
      }
    }
    return { result: req.method === 'block' ? blockResult(h) : resultsResult(h) }
  }
}

function makeFetch(handler: Handler, fail: { http?: number[]; throwOn?: number[] } = {}) {
  let calls = 0
  const batches: Req[][] = []
  const fn = (async (_url: string, init: { body: string }) => {
    calls++
    if (fail.throwOn?.includes(calls)) throw new Error('ECONNRESET')
    const status = fail.http?.[calls - 1]
    if (status) return { ok: false, status, text: async () => '', json: async () => ({}) }
    const reqs = JSON.parse(init.body) as Req[]
    batches.push(reqs)
    const replies = reqs.map((r) => ({ jsonrpc: '2.0', id: r.id, ...handler(r) })).reverse()
    return { ok: true, status: 200, json: async () => replies }
  }) as unknown as typeof fetch
  return { fn, batches, calls: () => calls }
}

const source = (f: ReturnType<typeof makeFetch>, over: Record<string, unknown> = {}) =>
  new RpcSource('http://x', { fetch: f.fn, sleep: async () => {}, batchSize: 4, ...over })

describe('RpcSource', () => {
  it('reads status and latest height', async () => {
    const s = source(makeFetch(chain(77)))
    expect(await s.latestHeight()).toBe(77)
    expect(await s.status()).toMatchObject({ chainId: 'test-1', earliestHeight: 1, catchingUp: false })
  })

  it('fetches blocks in batches and matches replies by id although the node reorders them', async () => {
    const f = makeFetch(chain(100))
    const out = await collect(source(f).blocks(1, 10))
    expect(out.map((b) => b.height)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    expect(f.batches.map((b) => b.length)).toEqual([8, 8, 4])
    expect((out[2].block as { block: { header: { height: string } } }).block.header.height).toBe('3')
    expect((out[2].block_results as { height: string }).height).toBe('3')
  })

  it('the default batch stays within the 10 requests a node accepts', async () => {
    const f = makeFetch(chain(100))
    const strict = (async (url: string, init: { body: string }) => {
      if ((JSON.parse(init.body) as Req[]).length > 10)
        return {
          ok: true,
          status: 200,
          json: async () => [{ jsonrpc: '2.0', id: null, error: { code: -32600, message: 'Invalid Request' } }],
        }
      return f.fn(url, init as never)
    }) as unknown as typeof fetch
    const out = await collect(new RpcSource('http://x', { fetch: strict, sleep: async () => {} }).blocks(1, 23))
    expect(out).toHaveLength(23)
  })

  it('throws a typed HeightNotFound ahead at the first height beyond the tip', async () => {
    const f = makeFetch(chain(6))
    const got: number[] = []
    await expect(
      (async () => {
        for await (const b of source(f).blocks(5, 12)) got.push(b.height)
      })()
    ).rejects.toMatchObject({ name: 'HeightNotFound', height: 7, reason: 'ahead' })
    expect(got).toEqual([5, 6])
  })

  const noResults = (height: number, until: number): ((req: Req) => ReturnType<Handler> | undefined) => {
    let seen = 0
    return (req) =>
      req.method === 'block_results' && Number(req.params.height) === height && ++seen <= until
        ? { error: { code: -32603, message: 'Internal error', data: `could not find results for height #${height}` } }
        : undefined
  }

  it('waits and retries when the results of a block at the tip are not saved yet', async () => {
    const sleeps: number[] = []
    const handler = chain(10, noResults(10, 2))
    const s = new RpcSource('http://x', {
      fetch: makeFetch(handler).fn,
      sleep: async (ms) => void sleeps.push(ms),
      batchSize: 1,
      backoffMs: 100,
    })
    const out = await collect(s.blocks(10, 10))
    expect(out.map((b) => b.height)).toEqual([10])
    expect(sleeps).toEqual([100, 200])
  })

  it('a block far below the tip with no results is a permanent HeightNotFound results', async () => {
    const sleeps: number[] = []
    const s = new RpcSource('http://x', {
      fetch: makeFetch(chain(100, noResults(3, 99))).fn,
      sleep: async (ms) => void sleeps.push(ms),
      batchSize: 1,
    })
    const error = await collect(s.blocks(3, 3)).catch((e: unknown) => e)
    expect(error).toMatchObject({ name: 'HeightNotFound', reason: 'results', latest: 100 })
    expect(isTransient(error)).toBe(false)
    expect(sleeps).toEqual([])
  })

  it('classifies pruned and missing results', () => {
    expect(
      classifyRpcError(
        { code: -32603, message: 'Internal error', data: 'height 3 is not available, lowest height is 10' },
        3
      )
    ).toMatchObject({ reason: 'pruned' })
    expect(
      classifyRpcError({ code: -32603, message: 'Internal error', data: 'could not find results for height #3' }, 3)
    ).toMatchObject({ reason: 'results' })
    expect(classifyRpcError({ code: -32603, message: 'Internal error', data: 'database locked' }, 3)).toBeInstanceOf(
      RpcError
    )
  })

  it('invalid request, method not found and invalid params are permanent, other codes transient', async () => {
    for (const code of [-32600, -32601, -32602]) {
      expect(classifyRpcError({ code, message: 'bad' }, 3)).toMatchObject({ code, transient: false })
    }
    expect(classifyRpcError({ code: -32000, message: 'busy' }, 3)).toMatchObject({ transient: true })
    const bad = chain(10, (req) =>
      req.method === 'status' ? { error: { code: -32601, message: 'Method not found' } } : undefined
    )
    const error = await new RpcSource('http://x', { fetch: makeFetch(bad).fn, sleep: async () => {} })
      .status()
      .catch((e: unknown) => e)
    expect(isTransient(error)).toBe(false)
    const busy = chain(10, (req) =>
      req.method === 'status' ? { error: { code: -32000, message: 'busy' } } : undefined
    )
    const other = await new RpcSource('http://x', { fetch: makeFetch(busy).fn, sleep: async () => {} })
      .status()
      .catch((e: unknown) => e)
    expect(isTransient(other)).toBe(true)
  })

  it('retries a transport failure and an HTTP 503 with backoff', async () => {
    const sleeps: number[] = []
    const f = makeFetch(chain(100), { throwOn: [1], http: [0, 503] })
    const s = new RpcSource('http://x', {
      fetch: f.fn,
      sleep: async (ms) => void sleeps.push(ms),
      batchSize: 2,
      backoffMs: 100,
    })
    const out = await collect(s.blocks(1, 2))
    expect(out).toHaveLength(2)
    expect(sleeps).toEqual([100, 200])
  })

  it('gives up after the retry limit with the transport error', async () => {
    const f = makeFetch(chain(100), { throwOn: [1, 2, 3, 4] })
    await expect(collect(source(f, { retries: 2 }).blocks(1, 2))).rejects.toThrow('rpc transport failure')
  })

  it('does not retry an HTTP 400', async () => {
    const f = makeFetch(chain(100), { http: [400] })
    await expect(collect(source(f).blocks(1, 2))).rejects.toThrow('rpc http 400')
    expect(f.calls()).toBe(1)
  })

  it('retries a block whose item fails with an internal error and then continues', async () => {
    let failures = 1
    const f = makeFetch(
      chain(100, (req) => {
        if (req.method === 'block' && req.params.height === '3' && failures-- > 0)
          return { error: { code: -32603, message: 'Internal error', data: 'busy' } }
        return undefined
      })
    )
    const out = await collect(source(f).blocks(1, 6))
    expect(out.map((b) => b.height)).toEqual([1, 2, 3, 4, 5, 6])
  })

  it('reads the genesis directly when it is small', async () => {
    const f = makeFetch((req) =>
      req.method === 'genesis' ? { result: { genesis: { chain_id: 'test-1' } } } : { error: { code: -1, message: 'x' } }
    )
    expect(await source(f).genesis()).toEqual({ chain_id: 'test-1' })
  })

  it('falls back to genesis_chunked and joins the decoded chunks', async () => {
    const doc = JSON.stringify({ chain_id: 'test-1', app_state: { a: 'x'.repeat(50) } })
    const parts = [doc.slice(0, 30), doc.slice(30, 60), doc.slice(60)]
    const f = makeFetch((req) => {
      if (req.method === 'genesis')
        return {
          error: {
            code: -32603,
            message: 'Internal error',
            data: 'genesis response is large, please use the genesis_chunked API instead',
          },
        }
      const i = Number(req.params.chunk)
      if (i >= parts.length)
        return { error: { code: -32603, message: 'Internal error', data: 'there are 3 chunks, {i} is invalid' } }
      return {
        result: { chunk: String(i), total: String(parts.length), data: Buffer.from(parts[i]).toString('base64') },
      }
    })
    expect(await source(f).genesis()).toEqual(JSON.parse(doc))
    expect(f.batches.filter((b) => b[0].method === 'genesis_chunked')).toHaveLength(3)
  })

  it('reads chunks until the node refuses one when it reports no total', async () => {
    const doc = JSON.stringify({ chain_id: 'test-1' })
    const f = makeFetch((req) => {
      if (req.method === 'genesis') return { error: { code: -32603, message: 'Internal error' } }
      return Number(req.params.chunk) === 0
        ? { result: { data: Buffer.from(doc).toString('base64') } }
        : { error: { code: -32603, message: 'Internal error', data: 'chunk out of range' } }
    })
    expect(await source(f).genesis()).toEqual({ chain_id: 'test-1' })
  })

  it('does not hide a genesis failure that is not the size error', async () => {
    const f = makeFetch(() => ({ error: { code: -32601, message: 'Method not found' } }))
    await expect(source(f).genesis()).rejects.toThrow('Method not found')
  })
})
