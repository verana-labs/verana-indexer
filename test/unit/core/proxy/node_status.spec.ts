import { NodeStatusClient } from '../../../../src/core/proxy/node_status'
import { BASE, fakeTransport, json, never } from './helpers'

const INFO = {
  default_node_info: { network: 'vna-1', version: '0.39.4' },
  application_version: {
    name: '',
    app_name: 'veranad',
    version: 'v0.10.7',
    cosmos_sdk_version: 'v0.54.4',
    build_deps: [],
  },
}

describe('NodeStatusClient', () => {
  it('A13 maps node_info to chain id, app name, node version and sdk version', async () => {
    const f = fakeTransport(() => json(INFO))
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    expect(await c.nodeInfo()).toEqual({
      chain_id: 'vna-1',
      app_name: 'veranad',
      node_version: 'v0.10.7',
      cosmos_sdk_version: 'v0.54.4',
    })
    expect(f.calls[0].url).toBe(`${BASE}/cosmos/base/tendermint/v1beta1/node_info`)
  })

  it('A13 returns null when the answer has no network', async () => {
    const c = new NodeStatusClient(BASE, { transport: fakeTransport(() => json({})).transport })
    expect(await c.nodeInfo()).toBeNull()
  })

  it('A19 reads the latest height from blocks/latest', async () => {
    const f = fakeTransport(() => json({ block: { header: { height: '1234' } } }))
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    expect(await c.nodeLatestHeight()).toBe(1234)
    expect(f.calls[0].url).toBe(`${BASE}/cosmos/base/tendermint/v1beta1/blocks/latest`)
  })

  it('A19 returns null on failure, bad JSON, a bad height and no URL', async () => {
    const t = (h: () => { status: number; body: string }) =>
      new NodeStatusClient(BASE, { transport: fakeTransport(h).transport })
    expect(await t(() => json({}, 500)).nodeLatestHeight()).toBeNull()
    expect(await t(() => ({ status: 200, body: 'x' })).nodeLatestHeight()).toBeNull()
    expect(await t(() => json({ block: { header: { height: 'abc' } } })).nodeLatestHeight()).toBeNull()
    expect(
      await t(() => {
        throw new Error('down')
      }).nodeInfo()
    ).toBeNull()
    expect(await new NodeStatusClient(undefined).nodeInfo()).toBeNull()
  })

  it('A19 times out after 1 s by default and honours a configured timeout', async () => {
    const c = new NodeStatusClient(BASE, { transport: fakeTransport(() => never()).transport, timeoutMs: 15 })
    const t0 = Date.now()
    expect(await c.nodeInfo()).toBeNull()
    expect(Date.now() - t0).toBeLessThan(500)
  })

  it('A19 caches for 5 seconds, failures included', async () => {
    let t = 0
    let fail = true
    const f = fakeTransport(() => (fail ? json({}, 500) : json(INFO)))
    const c = new NodeStatusClient(BASE, { transport: f.transport, now: () => t })
    expect(await c.nodeInfo()).toBeNull()
    fail = false
    t = 4999
    expect(await c.nodeInfo()).toBeNull()
    expect(f.calls).toHaveLength(1)
    t = 5000
    expect((await c.nodeInfo())?.chain_id).toBe('vna-1')
    expect(f.calls).toHaveLength(2)
    await c.nodeInfo()
    expect(f.calls).toHaveLength(2)
  })

  it('A19 a cached latest height below the given height is refetched once', async () => {
    let t = 0
    let node = 100
    const f = fakeTransport(() => json({ block: { header: { height: String(node) } } }))
    const c = new NodeStatusClient(BASE, { transport: f.transport, now: () => t })
    expect(await c.nodeLatestHeight(90)).toBe(100)
    node = 105
    t = 1000
    expect(await c.nodeLatestHeight(100)).toBe(100)
    expect(f.calls).toHaveLength(1)
    expect(await c.nodeLatestHeight(103)).toBe(105)
    expect(f.calls).toHaveLength(2)
    expect(await c.nodeLatestHeight(104)).toBe(105)
    expect(f.calls).toHaveLength(2)
  })

  it('A19 a fresh answer is not refetched, a refetch that is still below is answered, not looped', async () => {
    const f = fakeTransport(() => json({ block: { header: { height: '100' } } }))
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    expect(await c.nodeLatestHeight(150)).toBe(100)
    expect(f.calls).toHaveLength(1)
    expect(await c.nodeLatestHeight(150)).toBe(100)
    expect(f.calls).toHaveLength(2)
  })

  it('A19 a node that went down on the refetch gives null', async () => {
    let down = false
    const f = fakeTransport(() => (down ? json({}, 500) : json({ block: { header: { height: '100' } } })))
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    expect(await c.nodeLatestHeight(90)).toBe(100)
    down = true
    expect(await c.nodeLatestHeight(101)).toBeNull()
  })

  it('A19 concurrent callers behind the same stale value share one refetch', async () => {
    let node = 100
    const f = fakeTransport(() => json({ block: { header: { height: String(node) } } }))
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    await c.nodeLatestHeight()
    node = 110
    const all = await Promise.all([c.nodeLatestHeight(105), c.nodeLatestHeight(106), c.nodeLatestHeight(107)])
    expect(all).toEqual([110, 110, 110])
    expect(f.calls).toHaveLength(2)
  })

  it('A19 caches node_info and the latest height separately', async () => {
    const f = fakeTransport((c) =>
      c.url.endsWith('node_info') ? json(INFO) : json({ block: { header: { height: '9' } } })
    )
    const c = new NodeStatusClient(BASE, { transport: f.transport })
    await c.nodeInfo()
    await c.nodeLatestHeight()
    await c.nodeInfo()
    await c.nodeLatestHeight()
    expect(f.calls).toHaveLength(2)
  })
})
