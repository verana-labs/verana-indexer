import knexFactory, { type Knex } from 'knex'

// Compares every table of two databases row by row (md5 of the sorted row texts), leaving out wall-clock columns.
//   tsx test/live/compare.ts <dbA> <dbB>      (host 127.0.0.1:55432, idx5/idx5; PGHOST/PGPORT override)
const WALL_CLOCK: Record<string, string[]> = {
  indexer_state: [
    'processed_at_ns',
    'heartbeat_at_ns',
    'stopped_at',
    'last_error',
    'is_running',
    'is_crawling',
    'stopped_reason',
  ],
}
const SKIP = new Set(['knex_migrations', 'knex_migrations_lock'])

const open = (database: string): Knex =>
  knexFactory({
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

interface TableHash {
  rows: number
  md5: string
}

async function hashes(db: Knex): Promise<Map<string, TableHash>> {
  const tables = (
    await db.raw(
      `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1`
    )
  ).rows as { relname: string }[]
  const out = new Map<string, TableHash>()
  for (const { relname } of tables) {
    if (SKIP.has(relname)) continue
    const skip = WALL_CLOCK[relname] ?? []
    const columns = (
      await db.raw(
        `SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = ? ORDER BY ordinal_position`,
        [relname]
      )
    ).rows as { column_name: string }[]
    const list = columns
      .map((c) => c.column_name)
      .filter((c) => !skip.includes(c))
      .map((c) => `"${c}"`)
      .join(', ')
    const r = await db.raw(
      `SELECT count(*) AS n, COALESCE(md5(string_agg(t::text, E'\\n' ORDER BY t::text)), '') AS h FROM (SELECT ${list} FROM "${relname}") t`
    )
    out.set(relname, { rows: Number(r.rows[0].n), md5: r.rows[0].h as string })
  }
  return out
}

async function main(): Promise<void> {
  const [a, b] = process.argv.slice(2)
  if (!a || !b) throw new Error('usage: compare.ts <dbA> <dbB>')
  const dbA = open(a)
  const dbB = open(b)
  try {
    const [ha, hb] = await Promise.all([hashes(dbA), hashes(dbB)])
    let different = 0
    for (const name of [...new Set([...ha.keys(), ...hb.keys()])].sort()) {
      const x = ha.get(name)
      const y = hb.get(name)
      const same = x !== undefined && y !== undefined && x.md5 === y.md5 && x.rows === y.rows
      if (!same) different++
      process.stdout.write(`${same ? 'same' : 'DIFF'} ${name.padEnd(34)} rows ${x?.rows ?? '-'} / ${y?.rows ?? '-'}\n`)
    }
    process.stdout.write(`${ha.size} tables, ${different} different\n`)
    if (different > 0) process.exitCode = 1
  } finally {
    await dbA.destroy()
    await dbB.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : error}\n`)
  process.exit(1)
})
