// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Area 6: INDEXER-QRY-1, -2, -3 (B33-B36, A8, A9, A13, A14, A19)
import { BLOCK_INTERVAL_MS } from './_env'
import { RE } from './_expect'
import { FakeNode } from './_fake_node'
import { type Api, dbName, notifyProcessed, setIndexerState, startApi, syncRecording } from './_harness'
import { at, expectOk, expectProblem, get, sleep } from './_http'
import { loadRecording, SEG1, SEG2 } from './_recording'

jest.setTimeout(120_000)

const rec1 = loadRecording(SEG1)
const rec2 = loadRecording(SEG2)

const DB2 = dbName('status2')
const DB1 = dbName('status1')
const DBX = dbName('status_exported')

beforeAll(async () => {
  await syncRecording(DB2, SEG1)
  await syncRecording(DB2, SEG2)
  await syncRecording(DB1, SEG1)
  await syncRecording(DBX, SEG2)
}, 600_000)

async function withApi<T>(db: string, proxy: FakeNode | undefined, fn: (api: Api) => Promise<T>): Promise<T> {
  await setIndexerState(db, { heartbeat_now: true })
  const api = await startApi(db, proxy ? { proxy } : undefined)
  try {
    return await fn(api)
  } finally {
    await api.close()
  }
}

describe('B33 L5037-5061 Get Block Height', () => {
  it('serves { type, height, block_time, timestamp } for the last processed block', async () => {
    await withApi(DB2, undefined, async (api) => {
      const body = expectOk(await get(api, '/v5/indexer/block-height'))
      expect(Object.keys(body).sort()).toEqual(['block_time', 'height', 'timestamp', 'type'])
      expect(body.type).toBe('block-indexed')
      expect(body.height).toBe('961')
      expect(body.block_time).toBe(rec2.block(961).time)
      expect(body.timestamp).toMatch(RE.time)
    })
  })

  it('follows the indexer: a later sync moves the height after notifyProcessed', async () => {
    const db = dbName('status_follow')
    await syncRecording(db, SEG1, { to: 100 })
    await withApi(db, undefined, async (api) => {
      expect(expectOk(await get(api, '/v5/indexer/block-height')).height).toBe('100')
      await syncRecording(db, SEG1, { to: 130 })
      await notifyProcessed(db)
      const body = expectOk(await get(api, '/v5/indexer/block-height'))
      expect(body.height).toBe('130')
      expect(body.block_time).toBe(rec1.block(130).time)
    })
  })
})

describe('B34 L5063-5096 Get Indexer Status', () => {
  it('two segments, restart recording: fields, segments oldest first', async () => {
    await withApi(DB2, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.is_running).toBe(true)
      expect(st.is_crawling).toBe(true)
      expect(st.chain_id).toBe('vna-idx5-2')
      expect(typeof st.vpr_id).toBe('string')
      expect(st.vpr_id.length).toBeGreaterThan(0)
      expect(st.vpr_id).not.toBe('vna-idx5-2')
      expect(st.last_processed_height).toBe('961')
      expect(st.last_processed_time).toBe(rec2.block(961).time)
      expect(st.history_complete).toBe(true)
      expect(st.segments).toEqual([
        {
          chain_id: 'vna-idx5-1',
          genesis: 'FIRST',
          initial_height: '1',
          genesis_time: rec1.genesisTime,
          last_height: '918',
        },
        {
          chain_id: 'vna-idx5-2',
          genesis: 'EXPORTED',
          initial_height: '919',
          genesis_time: rec2.genesisTime,
          last_height: null,
        },
      ])
      expect(st.stopped_at).toBeNull()
      expect(st.stopped_reason).toBeNull()
      expect(st.last_error).toBeNull()
    })
  })

  it('one segment: last_height is null for the current segment, chain_id is its chain', async () => {
    await withApi(DB1, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.chain_id).toBe('vna-idx5-1')
      expect(st.last_processed_height).toBe('918')
      expect(st.segments).toHaveLength(1)
      expect(st.segments[0].last_height).toBeNull()
      expect(st.segments[0].genesis).toBe('FIRST')
      expect(st.segments[0].initial_height).toBe('1')
    })
  })

  it('L5085 history_complete is false when the index starts from an exported genesis (seg2 alone)', async () => {
    await withApi(DBX, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.history_complete).toBe(false)
      expect(st.segments).toHaveLength(1)
      expect(st.segments[0].genesis).toBe('EXPORTED')
      expect(st.segments[0].initial_height).toBe('919')
      expect(st.chain_id).toBe('vna-idx5-2')
    })
  })

  it('B3 L300 At-Block-Height below the initial height of the earliest indexed segment is 400 (exported start at 919)', async () => {
    await withApi(DBX, undefined, async (api) => {
      expectProblem(await get(api, '/v5/indexer/changes', at(918)), 400)
      expectProblem(await get(api, '/v5/exchange-rate/params', at(1)), 400)
      expect(expectOk(await get(api, '/v5/exchange-rate/params', at(919))).block_height).toBe('919')
    })
  })

  it('A9 block_interval_ms comes from configuration (BLOCK_INTERVAL_MS) and is a number', async () => {
    await withApi(DB2, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.block_interval_ms).toBe(BLOCK_INTERVAL_MS)
    })
  })

  it('B35 material_from_height, vpr_whitelist, ecs_whitelist and ecs_whitelist_from_height are served', async () => {
    await withApi(DB2, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      for (const k of ['material_from_height', 'vpr_whitelist', 'ecs_whitelist', 'ecs_whitelist_from_height'])
        expect(Object.hasOwn(st, k)).toBe(true)
      expect(st.vpr_whitelist).toEqual([`vpr:verana:${st.vpr_id}`])
    })
  })

  it('with no node URL: node_latest_height is the height the applier read, catching_up follows it', async () => {
    await setIndexerState(DB2, { node_latest_height: '2000' })
    await withApi(DB2, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.node_latest_height).toBe('2000')
      expect(st.earliest_proxy_height).toBeNull()
      expect(st.catching_up).toBe(true)
    })
  })

  it('with no node reachable: node_latest_height and earliest_proxy_height are null, catching_up false', async () => {
    await setIndexerState(DB2, { node_latest_height: null })
    await withApi(DB2, undefined, async (api) => {
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.node_latest_height).toBeNull()
      expect(st.earliest_proxy_height).toBeNull()
      expect(st.catching_up).toBe(false)
    })
  })
})

describe('B34 catching_up against the fake node latest height (A19)', () => {
  const run = async (latest: number) => {
    const node = await new FakeNode().start()
    node.latestHeight = latest
    try {
      return await withApi(DB2, node, async (api) => expectOk(await get(api, '/v5/indexer/status')))
    } finally {
      await node.stop()
    }
  }

  it('node ahead of the indexer: catching_up true, node_latest_height a string', async () => {
    const st = await run(2000)
    expect(st.node_latest_height).toBe('2000')
    expect(st.catching_up).toBe(true)
  })

  it('node at the indexer height: catching_up false', async () => {
    const st = await run(961)
    expect(st.node_latest_height).toBe('961')
    expect(st.catching_up).toBe(false)
  })

  it('node behind the indexer (a different chain): catching_up false', async () => {
    const st = await run(500)
    expect(st.node_latest_height).toBe('500')
    expect(st.catching_up).toBe(false)
  })

  it('node down: node_latest_height null, status still 200', async () => {
    const node = await new FakeNode().start()
    await node.stop()
    await setIndexerState(DB2, { node_latest_height: null })
    await withApi(DB2, node, async (api) => {
      const t0 = Date.now()
      const st = expectOk(await get(api, '/v5/indexer/status'))
      expect(st.node_latest_height).toBeNull()
      expect(st.catching_up).toBe(false)
      expect(Date.now() - t0).toBeLessThan(5000)
    })
  })

  it('A19 a node that does not answer cannot stall status: 1 s timeout, null fields', async () => {
    const node = await new FakeNode().start()
    node.latestMode = 'hang'
    node.probe = { kind: 'hang' }
    try {
      await setIndexerState(DB2, { node_latest_height: null })
      await withApi(DB2, node, async (api) => {
        const t0 = Date.now()
        const st = expectOk(await get(api, '/v5/indexer/status'))
        expect(Date.now() - t0).toBeLessThan(4000)
        expect(st.node_latest_height).toBeNull()
        expect(st.earliest_proxy_height).toBeNull()
      })
    } finally {
      await node.stop()
    }
  })

  it('A19 node calls inside a status response are cached for 5 s: two quick calls make one node call', async () => {
    const node = await new FakeNode().start()
    node.latestHeight = 3000
    try {
      await withApi(DB2, node, async (api) => {
        expectOk(await get(api, '/v5/indexer/status'))
        node.latestHeight = 4000
        const second = expectOk(await get(api, '/v5/indexer/status'))
        expect(second.node_latest_height).toBe('3000')
        expect(node.paths.filter((p) => p.endsWith('/blocks/latest'))).toHaveLength(1)
        await sleep(5500)
        const third = expectOk(await get(api, '/v5/indexer/status'))
        expect(third.node_latest_height).toBe('4000')
      })
    } finally {
      await node.stop()
    }
  })
})

describe('A8 earliest_proxy_height probes GET /td/v1/params at the current segment initial_height', () => {
  const run = async (db: string, probe: FakeNode['probe']) => {
    const node = await new FakeNode().start()
    node.probe = probe
    try {
      const st = await withApi(db, node, async (api) => expectOk(await get(api, '/v5/indexer/status')))
      return { st, node }
    } finally {
      await node.stop()
    }
  }

  it('node answers: the initial height of the current segment (919 after the restart), sent in x-cosmos-block-height', async () => {
    const { st, node } = await run(DB2, { kind: 'ok' })
    expect(st.earliest_proxy_height).toBe('919')
    expect(node.probeHeights[0]).toBe('919')
  })

  it('one segment: initial height 1', async () => {
    const { st, node } = await run(DB1, { kind: 'ok' })
    expect(st.earliest_proxy_height).toBe('1')
    expect(node.probeHeights[0]).toBe('1')
  })

  it('"lowest height is N" error: N', async () => {
    const { st } = await run(DB2, { kind: 'lowest', height: 500 })
    expect(st.earliest_proxy_height).toBe('500')
  })

  it('any other error: null', async () => {
    const { st } = await run(DB2, { kind: 'error', status: 500 })
    expect(st.earliest_proxy_height).toBeNull()
    const { st: st2 } = await run(DB2, { kind: 'error', status: 404 })
    expect(st2.earliest_proxy_height).toBeNull()
  })

  it('cached for 5 minutes: three status calls probe the node once', async () => {
    const node = await new FakeNode().start()
    try {
      await withApi(DB2, node, async (api) => {
        for (let i = 0; i < 3; i++)
          expect(expectOk(await get(api, '/v5/indexer/status')).earliest_proxy_height).toBe('919')
        expect(node.probeHeights).toHaveLength(1)
      })
    } finally {
      await node.stop()
    }
  })
})

describe('B36 L5098-5115, A13 Get Version', () => {
  it('app_version and spec_version are SemVer with major 5, spec_version is 5.0.0-draft.1 for spec v5-draft1', async () => {
    await withApi(DB2, undefined, async (api) => {
      const v = expectOk(await get(api, '/v5/indexer/version'))
      expect(v.app_version).toMatch(RE.semver)
      expect(v.app_version.split('.')[0]).toBe('5')
      expect(v.spec_version).toBe('5.0.0-draft.1')
    })
  })

  it('environment.network holds chain_id, app_name, node_version, cosmos_sdk_version from the node node_info', async () => {
    const node = await new FakeNode().start()
    node.chainId = 'vna-idx5-2'
    node.version = { app_name: 'veranad', version: 'v9.8.7-test', cosmos_sdk_version: 'v0.54.4' }
    try {
      await withApi(DB2, node, async (api) => {
        const v = expectOk(await get(api, '/v5/indexer/version'))
        expect(Object.keys(v).sort()).toEqual(['app_version', 'environment', 'spec_version'])
        expect(Object.keys(v.environment)).toEqual(['network'])
        expect(v.environment.network).toEqual({
          chain_id: 'vna-idx5-2',
          app_name: 'veranad',
          node_version: 'v9.8.7-test',
          cosmos_sdk_version: 'v0.54.4',
        })
        expect(node.paths).toContain('/cosmos/base/tendermint/v1beta1/node_info')
      })
    } finally {
      await node.stop()
    }
  })

  it('A13 node_info is cached: two version calls make one node call', async () => {
    const node = await new FakeNode().start()
    try {
      await withApi(DB2, node, async (api) => {
        expectOk(await get(api, '/v5/indexer/version'))
        node.version = { app_name: 'veranad', version: 'v0.0.1', cosmos_sdk_version: 'v0.0.1' }
        const second = expectOk(await get(api, '/v5/indexer/version'))
        expect(second.environment.network.node_version).toBe('v0.11.0-spec.7')
        expect(node.paths.filter((p) => p.endsWith('/node_info'))).toHaveLength(1)
      })
    } finally {
      await node.stop()
    }
  })

  it('A19 node down or hanging: 200 within the timeout, node-derived fields string or null', async () => {
    const node = await new FakeNode().start()
    node.nodeInfoMode = 'hang'
    try {
      await withApi(DB2, node, async (api) => {
        const t0 = Date.now()
        const v = expectOk(await get(api, '/v5/indexer/version'))
        expect(Date.now() - t0).toBeLessThan(4000)
        expect(v.app_version).toMatch(RE.semver)
        for (const k of ['chain_id', 'app_name', 'node_version', 'cosmos_sdk_version']) {
          expect(v.environment.network[k] === null || typeof v.environment.network[k] === 'string').toBe(true)
        }
      })
    } finally {
      await node.stop()
    }
  })

  it('ignores At-Block-Height and carries no block_height (B6, B7)', async () => {
    await withApi(DB2, undefined, async (api) => {
      const v = expectOk(await get(api, '/v5/indexer/version', at(5)))
      expect(Object.hasOwn(v, 'block_height')).toBe(false)
    })
  })
})
