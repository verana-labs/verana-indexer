import { afterEach, describe, expect, test } from '@jest/globals'
import { NodeStatusClient, ProxyClient } from '../../../../src/core/proxy'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { fakeTransport, json } from '../../../unit/core/proxy/helpers'
import { expectProblem, type IndexerFixture, openIndexerFixture } from './fixture'

const URL = '/v5/indexer/version'
const BASE = 'http://node'
const SEMVER_5 = /^5\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/

const TYPES = {
  'environment.network.chain_id': { type: ['string', 'null'] },
  'environment.network.app_name': { type: ['string', 'null'] },
  'environment.network.node_version': { type: ['string', 'null'] },
  'environment.network.cosmos_sdk_version': { type: ['string', 'null'] },
}

const proxyOf = (handler: Parameters<typeof fakeTransport>[0]) => {
  const f = fakeTransport(handler)
  return {
    calls: f.calls,
    proxy: {
      client: new ProxyClient({
        segmentFor: () => ({ chainId: 'c', initialHeight: 1 }),
        urls: { c: BASE },
        processedHeight: () => 1,
        transport: f.transport,
      }),
      node: new NodeStatusClient(BASE, { transport: f.transport }),
    },
  }
}

const NODE_INFO = {
  default_node_info: { network: 'vna-idx5-2', version: '0.39.4' },
  application_version: { app_name: 'veranad', version: '0.11.0', cosmos_sdk_version: 'v0.54.4', git_commit: 'abc' },
}

let f: IndexerFixture
afterEach(() => f.close())

describe('Get Version (L5095-5120)', () => {
  test('B36 the versions of the indexer and the specification, and the network from the node', async () => {
    const n = proxyOf(() => json(NODE_INFO))
    f = await openIndexerFixture({ proxy: n.proxy })
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expectRegistryShape('IndexerVersion', r.json, { milestone: 'M1b', closed: true, types: TYPES })
    expect(r.json).toEqual({
      app_version: '5.0.0-dev.0',
      spec_version: '5.0.0-draft.1',
      environment: {
        network: { chain_id: 'vna-idx5-2', app_name: 'veranad', node_version: '0.11.0', cosmos_sdk_version: 'v0.54.4' },
      },
    })
    expect(r.json.app_version).toMatch(SEMVER_5)
    expect(r.json.spec_version).toMatch(SEMVER_5)
    expect(n.calls).toEqual([{ url: `${BASE}/cosmos/base/tendermint/v1beta1/node_info`, height: undefined }])
  })

  test('a version that is not 5.y.z is not served: 500', async () => {
    f = await openIndexerFixture({ config: { appVersion: '3.2.0' } })
    expectProblem(await f.get(URL), 500)
  })

  test('A13 the environment is a nested object, not dotted names', async () => {
    f = await openIndexerFixture({ proxy: proxyOf(() => json(NODE_INFO)).proxy })
    const body = (await f.get(URL)).json
    expect(Object.keys(body).sort()).toEqual(['app_version', 'environment', 'spec_version'])
    expect(Object.keys(body.environment)).toEqual(['network'])
  })

  test('A13 the node being unreachable gives null network fields and a 200', async () => {
    f = await openIndexerFixture({
      proxy: proxyOf(() => {
        throw new Error('refused')
      }).proxy,
    })
    const r = await f.get(URL)
    expect(r.status).toBe(200)
    expect(r.json.environment.network).toEqual({
      chain_id: (await f.get('/v5/indexer/status')).json.chain_id,
      app_name: null,
      node_version: null,
      cosmos_sdk_version: null,
    })
    expect(r.json.app_version).toMatch(SEMVER_5)
    expectRegistryShape('IndexerVersion', r.json, { milestone: 'M1b', closed: true, types: TYPES })
  })

  test('A13 no proxy configured gives null node fields and the chain id of the current segment', async () => {
    f = await openIndexerFixture()
    const network = (await f.get(URL)).json.environment.network
    expect(network.chain_id).toBe((await f.get('/v5/indexer/status')).json.chain_id)
    expect(network.app_name).toBeNull()
  })

  test('A13 an empty app name or version of the node is passed through as an empty string', async () => {
    f = await openIndexerFixture({
      proxy: proxyOf(() =>
        json({
          default_node_info: { network: 'c' },
          application_version: { app_name: '', version: '', cosmos_sdk_version: 'v0.54.4' },
        })
      ).proxy,
    })
    expect((await f.get(URL)).json.environment.network).toEqual({
      chain_id: 'c',
      app_name: '',
      node_version: '',
      cosmos_sdk_version: 'v0.54.4',
    })
  })

  test('A19 node_info is cached: three calls reach the node once', async () => {
    const n = proxyOf(() => json(NODE_INFO))
    f = await openIndexerFixture({ proxy: n.proxy })
    for (let i = 0; i < 3; i++) await f.get(URL)
    expect(n.calls).toHaveLength(1)
  })

  test('B36 the header is ignored and the body has no block_height', async () => {
    f = await openIndexerFixture()
    for (const h of ['5', 'abc', '99999']) {
      const r = await f.get(URL, { 'At-Block-Height': h })
      expect(r.status).toBe(200)
      expect(r.json).not.toHaveProperty('block_height')
    }
  })

  test('B8 a parameter is refused', async () => {
    f = await openIndexerFixture()
    expectProblem(await f.get(`${URL}?x=1`), 400)
  })

  test('A1 not running is 503', async () => {
    f = await openIndexerFixture()
    await f.setState({ is_running: false })
    expectProblem(await f.get(URL), 503)
  })
})
