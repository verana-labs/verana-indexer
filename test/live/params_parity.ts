import { execFileSync } from 'node:child_process'
import knexFactory from 'knex'
import { loadRegistry } from '../../src/core/registry'
import { normalise, type Params, paramsAt, readRecording } from '../replay/recorded_params'

// MODULE_PARAMS stored by the indexer against the node's GET /<mod>/v1/params at the same height
// (x-cosmos-block-height) and, for ds (no REST route) and as a second reading, against the recording of the chain.
//   tsx test/live/params_parity.ts <db> <chain-container> [recording.jsonl.gz,...]
// With PARITY_NODE=<node REST URL> the node is asked directly and <chain-container> is ignored ("-").
// Env: PARITY_MIN (first height served by the node, default 1), PARITY_SAMPLES (extra evenly spaced heights, default 6),
// PARITY_MAX (last height to check), PARITY_HEIGHTS (comma list that replaces the choice). Host 127.0.0.1:55432 idx5/idx5 (PGHOST/PGPORT override).
const REST = ['ac', 'co', 'cs', 'de', 'di', 'ec', 'gf', 'td', 'vs', 'xr']
const ALL = [...REST, 'ds']

const rest = async (container: string, path: string, height: number): Promise<{ code: number; body: string }> => {
  const node = process.env.PARITY_NODE
  if (node) {
    const r = await fetch(`${node}${path}`, { headers: { 'x-cosmos-block-height': String(height) } })
    return { code: r.status, body: await r.text() }
  }
  const out = execFileSync(
    'docker',
    [
      'exec',
      container,
      'curl',
      '-s',
      '-w',
      '\n%{http_code}',
      '-H',
      `x-cosmos-block-height: ${height}`,
      `http://localhost:1317${path}`,
    ],
    { encoding: 'utf8', maxBuffer: 1 << 24 }
  )
  const at = out.lastIndexOf('\n')
  return { code: Number(out.slice(at + 1)), body: out.slice(0, at) }
}

const sorted = (v: unknown): unknown =>
  Array.isArray(v)
    ? v.map(sorted)
    : v !== null && typeof v === 'object'
      ? Object.fromEntries(
          Object.entries(v as Params)
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([k, x]) => [k, sorted(x)])
        )
      : v

const canon = (v: unknown): string => JSON.stringify(sorted(normalise(v === '' ? null : v))) ?? 'absent'

function diff(a: Params, b: Params): string[] {
  const out: string[] = []
  for (const k of [...new Set([...Object.keys(a), ...Object.keys(b)])].sort()) {
    if (canon(a[k]) !== canon(b[k])) out.push(`${k}: ${canon(a[k]).slice(0, 160)} != ${canon(b[k]).slice(0, 160)}`)
  }
  return out
}

async function main(): Promise<void> {
  const [database, container, recs] = process.argv.slice(2)
  if (!database || !container) throw new Error('usage: params_parity.ts <db> <chain-container> [recordings]')
  const db = knexFactory({
    client: 'pg',
    connection: {
      host: process.env.PGHOST ?? '127.0.0.1',
      port: Number(process.env.PGPORT ?? 55432),
      user: 'idx5',
      password: 'idx5',
      database,
    },
    pool: { min: 0, max: 2 },
  })
  const registry = await loadRegistry()
  const recordings = recs ? await Promise.all(recs.split(',').map(readRecording)) : []
  try {
    const state = await db('indexer_state').first('processed_height')
    const last = Math.min(Number(state.processed_height), Number(process.env.PARITY_MAX ?? Number.POSITIVE_INFINITY))
    const min = Number(process.env.PARITY_MIN ?? 1)
    const updates = new Set<number>()
    for (const m of ALL)
      for (const r of (await db(`module_params_${m}_v`).select('valid_from')) as { valid_from: string }[])
        updates.add(Number(r.valid_from))
    const heights = new Set<number>()
    if (process.env.PARITY_HEIGHTS) for (const h of process.env.PARITY_HEIGHTS.split(',')) heights.add(Number(h))
    else {
      for (const u of updates) for (const h of [u - 1, u]) heights.add(h)
      const n = Number(process.env.PARITY_SAMPLES ?? 6)
      for (let i = 0; i <= n; i++) heights.add(Math.max(min, Math.round(min + ((last - min) * i) / n)))
      heights.add(last)
    }
    const list = [...heights].filter((h) => h >= min && h <= last).sort((a, b) => a - b)

    const stored = async (module: string, height: number): Promise<Params> => {
      const def = registry.defFor('MODULE_PARAMS', module)
      if (!def) throw new Error(`no def for ${module}`)
      const row = await db(`module_params_${module}_v`)
        .where('valid_from', '<=', height)
        .andWhere((q) => q.whereNull('valid_to').orWhere('valid_to', '>', height))
        .first()
      if (!row) throw new Error(`${module}: no version at ${height}`)
      const out: Params = {}
      // epoch_length_ns is the indexer's own copy of epoch_length, never served
      for (const f of def.fields) if (f.name !== 'epoch_length_ns') out[f.name] = row[f.column ?? f.name]
      return out
    }

    let failures = 0
    let checks = 0
    process.stdout.write(`heights ${list.join(' ')}\nupdate heights ${[...updates].sort((a, b) => a - b).join(' ')}\n`)
    for (const h of list) {
      const want = recordings.length > 0 ? paramsAt(recordings, h) : null
      for (const m of ALL) {
        const s = await stored(m, h)
        const lines: string[] = []
        if (REST.includes(m)) {
          const r = await rest(container, `/${m}/v1/params`, h)
          if (r.code !== 200) lines.push(`rest ${r.code} ${r.body.slice(0, 120)}`)
          else {
            const body = JSON.parse(r.body) as { params: Params; pending_tu_decay_rate?: string | null }
            const node: Params = { ...body.params }
            if (m === 'td') node.pending_tu_decay_rate = body.pending_tu_decay_rate ?? null
            lines.push(...diff(s, node).map((d) => `node ${d}`))
          }
          checks++
        }
        if (want?.[m]) {
          lines.push(...diff(s, want[m]).map((d) => `recording ${d}`))
          checks++
        }
        if (lines.length > 0) failures++
        process.stdout.write(
          `${lines.length === 0 ? 'ok  ' : 'FAIL'} H=${h} ${m}${lines.length ? `  ${lines.join('; ')}` : ''}\n`
        )
      }
    }
    process.stdout.write(`${list.length} heights, ${checks} comparisons, ${failures} module/height pairs failed\n`)
    if (failures > 0) process.exitCode = 1
  } finally {
    await db.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : error}\n`)
  process.exit(1)
})
