import { execFile } from 'node:child_process'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { BlockGuard } from '../../src/core/fetch/guard'
import { prefetchBlocks } from '../../src/core/fetch/prefetch'
import { RpcSource } from '../../src/core/fetch/rpc_source'
import type { RawBlock } from '../../src/core/fetch/source'

// IDX5_LIVE_CHAIN=<name> runs the RPC calls through `docker exec idx5-chain-<name> curl`, no published ports
const chain = process.env.IDX5_LIVE_CHAIN

const dockerFetch = ((_url: string, init: { body: string }) =>
  new Promise((resolve, reject) => {
    const child = execFile(
      'docker',
      [
        'exec',
        '-i',
        `idx5-chain-${chain}`,
        'curl',
        '-s',
        '-X',
        'POST',
        '-H',
        'content-type: application/json',
        '--data-binary',
        '@-',
        'http://localhost:26657',
      ],
      { maxBuffer: 256 * 1024 * 1024 },
      (err, stdout) => (err ? reject(err) : resolve({ ok: true, status: 200, json: async () => JSON.parse(stdout) }))
    )
    child.stdin?.end(init.body)
  })) as unknown as typeof fetch

const live = chain ? it : it.skip

describe('live RpcSource', () => {
  live(
    'reads genesis and blocks, decodes them identically twice',
    async () => {
      const source = new RpcSource('http://localhost:26657', { fetch: dockerFetch, batchSize: 5 })
      const genesis = await source.genesis()
      const status = await source.status()
      expect(status.chainId).toBe(genesis.chain_id)
      const from = Number(genesis.initial_height)
      const to = Math.min(status.latestHeight, from + 19)
      const codecs = createCodecs()
      const read = async () => {
        const out: RawBlock[] = []
        for await (const b of prefetchBlocks(source, from, to, {
          guard: new BlockGuard(genesis.chain_id),
          windowSize: 5,
          concurrency: 2,
        }))
          out.push(b)
        return out
      }
      const a = await read()
      const b = await read()
      expect(a).toHaveLength(to - from + 1)
      const decode = (blocks: RawBlock[]) =>
        JSON.stringify(
          blocks.map((r) => decodeBlock(r, genesis.chain_id, codecs)),
          (_k, v) => (typeof v === 'bigint' ? v.toString() : v)
        )
      expect(decode(a)).toBe(decode(b))
      process.stdout.write(
        `${JSON.stringify({ chain: genesis.chain_id, from, to, genesisKeys: Object.keys(genesis).length })}\n`
      )
    },
    60000
  )

  live(
    'reports a typed not-found error beyond the tip',
    async () => {
      const source = new RpcSource('http://localhost:26657', { fetch: dockerFetch })
      const tip = await source.latestHeight()
      await expect(
        (async () => {
          for await (const _ of source.blocks(tip + 1000, tip + 1000)) break
        })()
      ).rejects.toMatchObject({ name: 'HeightNotFound', reason: 'ahead' })
    },
    30000
  )
})
