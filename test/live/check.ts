import knexFactory from 'knex'

// Integrity and closed-world report of one database: contiguous blocks and ids, segments, event skips.
//   tsx test/live/check.ts <db>      (host 127.0.0.1:55432, idx5/idx5; PGHOST/PGPORT override)
async function main(): Promise<void> {
  const database = process.argv[2]
  if (!database) throw new Error('usage: check.ts <db>')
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
  try {
    const one = async (sql: string) => (await db.raw(sql)).rows[0] as Record<string, string>
    const out: Record<string, unknown> = {}
    out.state = await db('indexer_state').first(
      'chain_applied_height',
      'processed_height',
      'history_complete',
      'vpr_id',
      'is_running',
      'stopped_reason',
      'last_error'
    )
    out.segments = await db('segments').orderBy('seq')
    const blocks = await one('SELECT count(*) AS n, min(height) AS lo, max(height) AS hi FROM blocks')
    out.blocks = { ...blocks, gaps: `${BigInt(blocks.hi) - BigInt(blocks.lo) + 1n - BigInt(blocks.n)}` }
    const items = await one(
      'SELECT count(*) AS n, min(id) AS lo, max(id) AS hi, count(DISTINCT id) AS d FROM activity_items'
    )
    out.activity_items = {
      ...items,
      gaps: Number(items.hi ?? 0) - Number(items.lo ?? 0) + 1 - Number(items.n),
      duplicates: Number(items.n) - Number(items.d),
    }
    out.txs = await one('SELECT count(*) AS n FROM txs')
    out.event_skips = await db('event_skips').orderBy(['kind', 'event_module', 'event_type'])
    out.skips_by_kind = (
      await db.raw('SELECT kind, count(*) AS rows, sum(count) AS events FROM event_skips GROUP BY kind')
    ).rows
    const versions = (
      await db.raw(
        `SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'entry_id'
         WHERE n.nspname = 'public' AND c.relkind = 'r' AND c.relname LIKE '%\\_v' ORDER BY 1`
      )
    ).rows as { relname: string }[]
    const perEntity: Record<string, unknown> = {}
    for (const { relname } of versions) {
      const r = await one(
        `SELECT count(*) AS versions, count(DISTINCT entry_id) AS entries, min(entry_id) AS lo, max(entry_id) AS hi,
                count(*) FILTER (WHERE valid_to IS NULL) AS live FROM "${relname}"`
      )
      const dup = await one(
        `SELECT count(*) AS n FROM (SELECT entry_id, valid_from FROM "${relname}" GROUP BY 1, 2 HAVING count(*) > 1) d`
      )
      perEntity[relname] = {
        ...r,
        duplicate_versions: dup.n,
        id_gaps: Number(r.hi ?? 0) - Number(r.lo ?? 0) + 1 - Number(r.entries),
      }
    }
    out.versions = perEntity
    process.stdout.write(`${JSON.stringify(out, null, 2)}\n`)
  } finally {
    await db.destroy()
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : error}\n`)
  process.exit(1)
})
