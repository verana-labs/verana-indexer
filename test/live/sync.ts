import { Buffer } from 'node:buffer'
import { spawn } from 'node:child_process'
import knexFactory from 'knex'
import { Applier } from '../../src/core/apply/applier'
import { createCodecs, decodeBlock } from '../../src/core/decode'
import { RpcSource } from '../../src/core/fetch/rpc_source'
import type { BlockSource, GenesisDoc, RawBlock } from '../../src/core/fetch/source'
import { loadRegistry } from '../../src/core/registry'
import { getConfigForEnv } from '../../src/knexfile'

// Applier run against a live node, for the acceptance runs. Run from the repository root (inside the indexer
// container to reach the chain network):
//   CHAIN_RPC=http://idx5-chain-u6:26657 POSTGRES_DB=idx5_u6_b SYNC_TO=900 tsx test/live/sync.ts
// SYNC_TO caps the height (default: the tip when the run starts), SYNC_FOLLOW=1 keeps following the tip,
// KILL_AT_APPLY=<h> sends SIGKILL to this process while block <h> is applied (a run is open, nothing of it committed),
// CHAIN_EXEC=<container> reaches the node through `docker exec <container> curl` (RPC on localhost:26657 in it) when the
// host cannot reach the chain network, KILL_AT_FETCH=<h> sends SIGKILL while block <h> is fetched, COMMIT_BLOCKS sets the commit size.
// fetch through `docker exec -i <container> curl`, for a node that only answers inside its container
function execFetch(container: string): typeof fetch {
  return ((_url: string, init: { body: string }) =>
    new Promise((resolve, reject) => {
      const child = spawn('docker', [
        'exec',
        '-i',
        container,
        'curl',
        '-s',
        '-X',
        'POST',
        '-H',
        'content-type: application/json',
        '--data-binary',
        '@-',
        'http://localhost:26657',
      ])
      const out: Buffer[] = []
      child.stdout.on('data', (d: Buffer) => out.push(d))
      child.on('error', reject)
      child.on('close', (code) => {
        if (code !== 0) return reject(new TypeError('fetch failed'))
        const text = Buffer.concat(out).toString('utf8')
        resolve({ ok: true, status: 200, json: async () => JSON.parse(text), text: async () => text } as Response)
      })
      child.stdin.end(init.body)
    })) as unknown as typeof fetch
}

class LiveSource implements BlockSource {
  constructor(
    private inner: RpcSource,
    private cap: number | null,
    private killAtFetch: number | null
  ) {}

  genesis(): Promise<GenesisDoc> {
    return this.inner.genesis()
  }

  async latestHeight(): Promise<number> {
    const tip = await this.inner.latestHeight()
    return this.cap === null ? tip : Math.min(tip, this.cap)
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    for await (const raw of this.inner.blocks(from, to)) {
      if (this.killAtFetch !== null && raw.height >= this.killAtFetch) process.kill(process.pid, 'SIGKILL')
      yield raw
    }
  }
}

const num = (v: string | undefined): number | null => (v === undefined || v === '' ? null : Number(v))

async function main(): Promise<void> {
  const exec = process.env.CHAIN_EXEC
  const url = process.env.CHAIN_RPC ?? (exec ? 'http://exec' : undefined)
  if (!url) throw new Error('CHAIN_RPC or CHAIN_EXEC is required')
  const rpc = () => new RpcSource(url, exec ? { fetch: execFetch(exec) } : {})
  const db = knexFactory(getConfigForEnv())
  const killApply = num(process.env.KILL_AT_APPLY)
  const codecs = createCodecs()
  let peak = 0
  const timer = setInterval(() => {
    peak = Math.max(peak, process.memoryUsage().rss)
  }, 200)
  try {
    const follow = process.env.SYNC_FOLLOW === '1'
    const source = new LiveSource(
      rpc(),
      follow ? num(process.env.SYNC_TO) : (num(process.env.SYNC_TO) ?? (await rpc().latestHeight())),
      num(process.env.KILL_AT_FETCH)
    )
    const applier = new Applier({
      db,
      registry: await loadRegistry(),
      source,
      follow,
      commitBlocks: num(process.env.COMMIT_BLOCKS) ?? undefined,
      commitMs: num(process.env.COMMIT_MS) ?? undefined,
      previousSource: process.env.PREVIOUS_CHAIN_RPC ? new RpcSource(process.env.PREVIOUS_CHAIN_RPC) : undefined,
      decode: (raw, chainId) => {
        if (killApply !== null && raw.height === killApply) process.kill(process.pid, 'SIGKILL')
        return decodeBlock(raw, chainId, codecs)
      },
      log: {
        debug() {},
        info: (m, d) => process.stderr.write(`info ${m} ${JSON.stringify(d ?? {})}\n`),
        warn: (m, d) => process.stderr.write(`warn ${m} ${JSON.stringify(d ?? {})}\n`),
        error: (m, d) => process.stderr.write(`error ${m} ${JSON.stringify(d ?? {})}\n`),
      },
    })
    for (const sig of ['SIGINT', 'SIGTERM'] as const) process.on(sig, () => applier.stop())
    const result = await applier.run()
    process.stdout.write(`${JSON.stringify({ ...result, peak_rss_mb: Math.round(peak / 1048576) })}\n`)
    if (result.status === 'stopped') process.exitCode = 1
  } finally {
    clearInterval(timer)
    await db.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : error}\n`)
  process.exit(1)
})
