import { readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { parseEventsTsv, pendingEvents, renderPending } from './pending_events'

// tsx src/scripts/gen_pending.ts <events.tsv> [out]   (out defaults to src/modules/_pending/events.ts)
const [input, out] = process.argv.slice(2)
if (!input) {
  process.stderr.write('usage: gen_pending.ts <events.tsv> [out]\n')
  process.exit(1)
}
const target = path.resolve(out ?? path.join('src', 'modules', '_pending', 'events.ts'))
writeFileSync(target, renderPending(pendingEvents(parseEventsTsv(readFileSync(input, 'utf8')))))
