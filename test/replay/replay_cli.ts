import { replayFile } from './stub_pipeline'

// usage: node --import=tsx test/replay/replay_cli.ts <recording.jsonl.gz>...
async function main() {
  const files = process.argv.slice(2)
  if (files.length === 0) throw new Error('usage: replay_cli.ts <recording.jsonl.gz>...')
  for (const file of files) {
    const report = await replayFile(file)
    process.stdout.write(`${JSON.stringify(report)}\n`)
  }
}

main().catch((err) => {
  process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`)
  process.exit(1)
})
