import path from 'node:path'
import knexFactory from 'knex'
import { loadRegistry } from '../core/registry'
import { getConfigForEnv } from '../knexfile'
import { replayRecordings } from './replay'

// tsx src/scripts/replay_cli.ts <recording.jsonl.gz>...   (database from the environment, modules from src/modules)
async function main(): Promise<void> {
  const files = process.argv.slice(2).map((f) => path.resolve(f))
  if (files.length === 0) throw new Error('usage: replay_cli.ts <recording.jsonl.gz>...')
  const db = knexFactory(getConfigForEnv())
  try {
    const registry = await loadRegistry()
    const results = await replayRecordings({ db, registry, files, vprId: process.env.VPR_ID || undefined })
    for (const [i, r] of results.entries()) {
      const rate = Math.round(r.blocks / Math.max(0.001, r.elapsedMs / 1000))
      process.stdout.write(
        `${path.basename(files[i])}: ${r.status}, ${r.blocks} blocks, ${r.commits} commits, ${rate} blocks/s\n`
      )
      if (r.error) process.stdout.write(`  error: ${r.error.message}\n`)
    }
    if (results.some((r) => r.status !== 'done')) process.exitCode = 1
  } finally {
    await db.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : error}\n`)
  process.exit(1)
})
