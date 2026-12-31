import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { afterEach, describe, expect, test } from '@jest/globals'
import type { ApiState, StateCache } from '../../../../src/api/framework/state'
import { createChainProxy, warmEarliest } from '../../../../src/api/proxy'
import { startApi } from '../../../../src/api/start'
import type { ChainProxy } from '../../../../src/core/proxy'
import { type IndexerFixture, LAST, openIndexerFixture, SECOND_START } from './fixture'

interface Hit {
  path: string
  height: string | undefined
}

// A node answering node_info, the latest block and the state probe
async function startNode(chainId: string): Promise<{ url: string; hits: Hit[]; server: Server }> {
  const hits: Hit[] = []
  const server = createServer((req, res) => {
    const path = (req.url ?? '').split('?')[0]
    hits.push({ path, height: req.headers['x-cosmos-block-height'] as string | undefined })
    const body = path.endsWith('/node_info')
      ? {
          default_node_info: { network: chainId },
          application_version: { app_name: 'veranad', version: 'v0.11.0', cosmos_sdk_version: 'v0.54.4' },
        }
      : path.endsWith('/blocks/latest')
        ? { block: { header: { height: '2000' } } }
        : { params: {} }
    res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(body))
  })
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, hits, server }
}

const stop = (server: Server) => new Promise<void>((resolve) => server.close(() => resolve()))

let f: IndexerFixture | null = null
const servers: Server[] = []

afterEach(async () => {
  await f?.close()
  f = null
  for (const s of servers.splice(0)) await stop(s)
})

describe('the API builds its chain proxy from the node configuration', () => {
  test('node fields of version and status come from NODE_REST_URL, the earliest height from the current segment', async () => {
    const node = await startNode('vna-idx5-2')
    servers.push(node.server)
    f = await openIndexerFixture({ proxyFor: (state) => createChainProxy(state, { NODE_REST_URL: node.url }) })
    const version = (await f.get('/v5/indexer/version')).json
    expect(version.environment.network).toEqual({
      chain_id: 'vna-idx5-2',
      app_name: 'veranad',
      node_version: 'v0.11.0',
      cosmos_sdk_version: 'v0.54.4',
    })
    const status = (await f.get('/v5/indexer/status')).json
    expect(status).toMatchObject({ node_latest_height: '2000', earliest_proxy_height: String(SECOND_START) })
    expect(node.hits.find((h) => h.path === '/td/v1/params')?.height).toBe(String(SECOND_START))
  })

  test('without a node URL the status serves the height the applier stored, and the chain id is that of the current segment', async () => {
    f = await openIndexerFixture({ proxyFor: (state) => createChainProxy(state, {}) })
    const status = (await f.get('/v5/indexer/status')).json
    expect(status.chain_id).toEqual(expect.any(String))
    expect((await f.get('/v5/indexer/version')).json.environment.network).toEqual({
      chain_id: status.chain_id,
      app_name: null,
      node_version: null,
      cosmos_sdk_version: null,
    })
    expect(status).toMatchObject({
      node_latest_height: String(LAST),
      catching_up: false,
      earliest_proxy_height: null,
    })
  })

  test('without a node URL and no stored height every node field is null', async () => {
    f = await openIndexerFixture({ proxyFor: (state) => createChainProxy(state, {}) })
    await f.setState({ node_latest_height: null })
    expect((await f.get('/v5/indexer/status')).json).toMatchObject({
      node_latest_height: null,
      earliest_proxy_height: null,
    })
  })

  test('NODE_REST_URLS serves the heights of an earlier segment', async () => {
    const current = await startNode('vna-idx5-2')
    const earlier = await startNode('vna-idx5-1')
    servers.push(current.server, earlier.server)
    const env = {
      NODE_REST_URL: current.url,
      NODE_REST_URLS: JSON.stringify({ 'vna-idx5-1': earlier.url }),
    }
    f = await openIndexerFixture({ proxyFor: (state) => createChainProxy(state, env) })
    await f.get('/v5/indexer/status')
    const proxy = f.api.proxy as ChainProxy
    expect(await proxy.client.get('/probe', 10)).toEqual({ params: {} })
    expect(await proxy.client.get('/probe', SECOND_START + 1)).toEqual({ params: {} })
    expect(earlier.hits.filter((h) => h.path === '/probe').map((h) => h.height)).toEqual(['10'])
    expect(current.hits.filter((h) => h.path === '/probe').map((h) => h.height)).toEqual([String(SECOND_START + 1)])
  })

  test('after a restart NODE_REST_URL no longer serves the heights of the earlier chain', async () => {
    const node = await startNode('vna-idx5-2')
    servers.push(node.server)
    const first = { chainId: 'vna-idx5-1', initialHeight: 1, lastHeight: null as number | null }
    let segments = [first]
    const state = { peek: () => ({ segments, processedHeight: 30 }) as unknown as ApiState } as StateCache
    const proxy = createChainProxy(state, { NODE_REST_URL: node.url })
    expect(await proxy.client.get('/probe', 10)).toEqual({ params: {} })
    segments = [
      { ...first, lastHeight: 20 },
      { chainId: 'vna-idx5-2', initialHeight: 21, lastHeight: null },
    ]
    expect(await proxy.client.get('/probe', 11)).toBeNull()
    expect(await proxy.client.get('/probe', 22)).toEqual({ params: {} })
    expect(node.hits.map((h) => h.height)).toEqual(['10', '22'])
  })

  test('the earliest height search starts with the API, before the first status call', async () => {
    const node = await startNode('vna-idx5-2')
    servers.push(node.server)
    f = await openIndexerFixture({ proxyFor: (state) => createChainProxy(state, { NODE_REST_URL: node.url }) })
    await warmEarliest(f.api.proxy as ChainProxy, f.api.state, f.api.onProcessed)
    expect(node.hits.some((h) => h.path === '/td/v1/params' && h.height === String(SECOND_START))).toBe(true)
    const before = node.hits.filter((h) => h.path === '/td/v1/params').length
    await f.get('/v5/indexer/status')
    expect(node.hits.filter((h) => h.path === '/td/v1/params')).toHaveLength(before)
  })

  test('the service start-up reads the node URL from the environment and starts the search', async () => {
    const node = await startNode('vna-idx5-2')
    servers.push(node.server)
    f = await openIndexerFixture()
    const started = await startApi({
      db: f.fx.t.db,
      port: 0,
      host: '127.0.0.1',
      env: { NODE_REST_URL: node.url },
      config: { appVersion: '5.0.0-dev.0' },
    })
    try {
      const res = await fetch(`http://127.0.0.1:${started.port}/v5/indexer/version`)
      expect(
        ((await res.json()) as { environment: { network: { chain_id: string } } }).environment.network.chain_id
      ).toBe('vna-idx5-2')
      await new Promise((resolve) => setTimeout(resolve, 200))
      expect(node.hits.some((h) => h.path === '/td/v1/params' && h.height === String(SECOND_START))).toBe(true)
    } finally {
      await started.api.close()
    }
  })
})
