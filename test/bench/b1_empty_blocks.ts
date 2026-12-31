import { createReadStream } from 'node:fs'
import path from 'node:path'
import { createInterface } from 'node:readline'
import { createGunzip } from 'node:zlib'
import { Applier } from '../../src/core/apply/applier'
import type { BlockSource, GenesisDoc, RawBlock } from '../../src/core/fetch/source'
import { loadRegistry } from '../../src/core/registry'
import { dropDatabase, freshDatabase, mb, RssSampler, sizes } from './support'

const BLOCKS = Number(process.env.B1_BLOCKS ?? 200_000)
const FLOOR = 300
const EPOCH_BLOCKS = 120
const RECORDINGS = process.env.IDX5_RECORDINGS_DIR
const DB = 'idx5_bench_b1'

interface Template {
  genesis: GenesisDoc
  empty: RawBlock
  epoch: RawBlock
}

// Real shapes from the recording: an empty block without events and an empty block that closes an epoch
async function loadTemplates(file: string): Promise<Template> {
  const rl = createInterface({
    input: createReadStream(file).pipe(createGunzip()),
    crlfDelay: Number.POSITIVE_INFINITY,
  })
  let genesis: GenesisDoc | null = null
  let empty: RawBlock | null = null
  let epoch: RawBlock | null = null
  for await (const line of rl) {
    const d = JSON.parse(line) as {
      kind: string
      genesis?: GenesisDoc
      height?: number
      block: { block: { data: { txs: unknown[] } } }
      block_results: { finalize_block_events: { type: string }[] | null }
    }
    if (d.kind === 'header') {
      genesis = d.genesis as GenesisDoc
      continue
    }
    if (d.kind !== 'block' || (d.block.block.data.txs as unknown[]).length > 0) continue
    const events = d.block_results.finalize_block_events as { type: string }[] | null
    const raw: RawBlock = { height: d.height as number, block: d.block, block_results: d.block_results }
    if ((d.height as number) > 100 && events === null) empty ??= raw
    if (events?.some((e) => e.type === 'close_epoch')) epoch ??= raw
    if (empty && epoch) break
  }
  rl.close()
  if (!genesis || !empty || !epoch) throw new Error(`no empty and epoch-close blocks in ${file}`)
  return { genesis, empty, epoch }
}

const hex = (n: number): string => n.toString(16).toUpperCase().padStart(64, '0')

class SyntheticSource implements BlockSource {
  generated = 0
  generateMs = 0
  readonly marks: { height: number; at: number; rss: number }[] = []
  private readonly t0: number

  constructor(
    private readonly t: Template,
    private readonly total: number
  ) {
    this.t0 = Date.parse(t.genesis.genesis_time)
  }

  async genesis(): Promise<GenesisDoc> {
    return this.t.genesis
  }

  async latestHeight(): Promise<number> {
    return this.total
  }

  private make(height: number): RawBlock {
    const started = performance.now()
    const base = height % EPOCH_BLOCKS === 0 ? this.t.epoch : this.t.empty
    const raw = structuredClone(base)
    const header = raw.block as {
      block_id: { hash: string }
      block: {
        header: { height: string; time: string; app_hash: string; last_block_id: { hash: string } }
        last_commit: { height: string }
      }
    }
    const results = raw.block_results as { height: string }
    raw.height = height
    header.block_id.hash = hex(height)
    header.block.header.height = String(height)
    header.block.header.time = new Date(this.t0 + height * 1000).toISOString().replace('.000Z', '.123456789Z')
    header.block.header.last_block_id.hash = hex(height - 1)
    header.block.header.app_hash = hex(height * 7)
    header.block.last_commit.height = String(height - 1)
    results.height = String(height)
    this.generateMs += performance.now() - started
    return raw
  }

  async *blocks(from: number, to: number): AsyncGenerator<RawBlock> {
    for (let h = from; h <= to; h++) {
      if (h % 20_000 === 0) this.marks.push({ height: h, at: performance.now(), rss: process.memoryUsage().rss })
      this.generated++
      yield this.make(h)
    }
  }
}

async function generateOnly(t: Template, n: number): Promise<number> {
  const source = new SyntheticSource(t, n)
  const started = performance.now()
  for await (const _ of source.blocks(1, n)) void _
  return n / ((performance.now() - started) / 1000)
}

async function main(): Promise<void> {
  if (!RECORDINGS) {
    process.stdout.write('skipped: set IDX5_RECORDINGS_DIR to the folder with seg1.jsonl.gz\n')
    return
  }
  const templates = await loadTemplates(path.join(RECORDINGS, 'seg1.jsonl.gz'))
  const generation = await generateOnly(templates, 50_000)
  const db = await freshDatabase(DB)
  const rss = new RssSampler()
  try {
    const registry = await loadRegistry()
    const source = new SyntheticSource(templates, BLOCKS)
    const applier = new Applier({ db, registry, source, follow: false })
    rss.start()
    const started = performance.now()
    const result = await applier.run()
    const seconds = (performance.now() - started) / 1000
    const peak = rss.stop()
    if (result.status !== 'done') throw new Error(`applier ${result.status}: ${result.error?.message}`)

    const blocks = (await db('blocks').count('* as n').first()) as { n: string }
    const range = (await db('blocks').min('height as lo').max('height as hi').first()) as { lo: string; hi: string }
    const skips = (await db('event_skips')
      .select('event_module', 'event_type', 'kind', 'count')
      .orderBy('count', 'desc')) as unknown[]
    const state = await db('indexer_state').first('processed_height', 'chain_applied_height')
    const size = await sizes(db)
    const rate = BLOCKS / seconds
    const segments = source.marks.slice(1).map((m, i) => ({
      to: m.height,
      blocks_per_s: Math.round(20_000 / ((m.at - source.marks[i].at) / 1000)),
      rss: mb(m.rss),
    }))
    const out = {
      bench: 'B1 empty blocks',
      blocks: BLOCKS,
      seconds: Number(seconds.toFixed(1)),
      blocks_per_s: Math.round(rate),
      floor: FLOOR,
      pass: rate >= FLOOR,
      commits: result.commits,
      peak_rss: mb(peak),
      peak_rss_resource_usage: mb(process.resourceUsage().maxRSS * 1024),
      generator_only_blocks_per_s: Math.round(generation),
      generator_share_pct: Number(((source.generateMs / 1000 / seconds) * 100).toFixed(1)),
      rows: {
        blocks: Number(blocks.n),
        min: Number(range.lo),
        max: Number(range.hi),
        gaps: Number(range.hi) - Number(range.lo) + 1 - Number(blocks.n),
      },
      indexer_state: state,
      postgres: size,
      event_skips: skips,
      per_20k_blocks: segments,
    }
    process.stdout.write(`${JSON.stringify(out, null, 2)}\n`)
    if (rate < FLOOR) process.exitCode = 1
  } finally {
    await db.destroy()
    if (process.env.BENCH_KEEP_DB !== '1') await dropDatabase(DB)
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : error}\n`)
  process.exit(1)
})
