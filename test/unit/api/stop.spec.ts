import http from 'node:http'
import type { AddressInfo } from 'node:net'
import { afterEach, describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../src/api/config'
import { createChainProxy } from '../../../src/api/proxy'
import { createApiServer } from '../../../src/api/server'
import type { ChainProxy } from '../../../src/core/proxy'
import type { Db } from '../../../src/core/types'

let hang: http.Server | null = null
afterEach(async () => {
  hang?.closeAllConnections()
  await new Promise<void>((resolve) => (hang ? hang.close(() => resolve()) : resolve()))
  hang = null
})

// a node that accepts the connection and never answers
async function hangingNode(): Promise<string> {
  hang = http.createServer(() => undefined)
  await new Promise<void>((resolve) => hang?.listen(0, '127.0.0.1', resolve))
  return `http://127.0.0.1:${(hang?.address() as AddressInfo).port}`
}

describe('stopping the API', () => {
  test('closing ends the node calls in flight and returns in under a second', async () => {
    const url = await hangingNode()
    const api = createApiServer({
      db: {} as Db,
      routes: [],
      proxyFor: (state) => createChainProxy(state, { NODE_REST_URL: url }),
      config: { ...apiConfig({}), blockIntervalMs: 60_000 },
    })
    await api.listen(0, '127.0.0.1')
    const proxy = api.proxy as ChainProxy
    const started = Date.now()
    // each call alone would wait for its own 1 s and 2 s timeouts
    const latest = proxy.node.nodeLatestHeight()
    const node = proxy.node.nodeInfo()
    await new Promise((resolve) => setTimeout(resolve, 100))
    await api.close()
    expect(await latest).toBeNull()
    expect(await node).toBeNull()
    expect(Date.now() - started).toBeLessThan(900)
  })

  test('a call made after the stop fails at once', async () => {
    const url = await hangingNode()
    const proxy = createChainProxy({ peek: () => null } as never, { NODE_REST_URL: url })
    proxy.abort?.()
    const started = Date.now()
    expect(await proxy.node.nodeLatestHeight()).toBeNull()
    expect(Date.now() - started).toBeLessThan(300)
  })

  test('closing does not wait for a delivery step stuck on the database', async () => {
    // a database that never answers, as an unreachable one does until its connect timeout
    const never = new Promise<never>(() => undefined)
    const db = (() => ({ where: () => ({ first: () => never }) })) as unknown as Db
    const api = createApiServer({
      db,
      routes: [],
      config: { ...apiConfig({}), blockIntervalMs: 60_000 },
    })
    await api.listen(0, '127.0.0.1')
    api.notifyProcessed(5)
    await new Promise((resolve) => setTimeout(resolve, 50))
    const started = Date.now()
    await api.close()
    expect(Date.now() - started).toBeLessThan(2000)
  })
})
