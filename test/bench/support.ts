import path from 'node:path'
import knexFactory, { type Knex } from 'knex'

export interface BenchPg {
  host: string
  port: number
  user: string
  password: string
  admin: string
}

export const benchPg = (): BenchPg => ({
  host: process.env.BENCH_PG_HOST ?? '127.0.0.1',
  port: Number(process.env.BENCH_PG_PORT ?? 55433),
  user: process.env.BENCH_PG_USER ?? 'idx5',
  password: process.env.BENCH_PG_PASSWORD ?? 'idx5',
  admin: process.env.BENCH_PG_DB ?? 'idx5_bench',
})

const connection = (pg: BenchPg, database: string) => ({
  host: pg.host,
  port: pg.port,
  user: pg.user,
  password: pg.password,
  database,
})

// A fresh database with every migration applied; the previous one of the same name is dropped
export async function freshDatabase(name: string, poolMax = 5): Promise<Knex> {
  const pg = benchPg()
  const admin = knexFactory({ client: 'pg', connection: connection(pg, pg.admin), pool: { min: 0, max: 1 } })
  try {
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [name])
    await admin.raw('CREATE DATABASE ??', [name])
  } finally {
    await admin.destroy()
  }
  const db = knexFactory({
    client: 'pg',
    connection: connection(pg, name),
    pool: { min: 1, max: poolMax },
    migrations: {
      directory: path.join(process.cwd(), 'src', 'migrations'),
      loadExtensions: ['.ts'],
      tableName: 'knex_migrations',
    },
  })
  await db.migrate.latest()
  return db
}

export async function dropDatabase(name: string): Promise<void> {
  const pg = benchPg()
  const admin = knexFactory({ client: 'pg', connection: connection(pg, pg.admin), pool: { min: 0, max: 1 } })
  try {
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [name])
  } finally {
    await admin.destroy()
  }
}

// Peak resident set size, sampled
export class RssSampler {
  peak = 0
  private timer: ReturnType<typeof setInterval> | null = null

  start(everyMs = 100): void {
    this.sample()
    this.timer = setInterval(() => this.sample(), everyMs)
  }

  stop(): number {
    if (this.timer) clearInterval(this.timer)
    this.sample()
    return this.peak
  }

  private sample(): void {
    this.peak = Math.max(this.peak, process.memoryUsage().rss)
  }
}

export const mb = (bytes: number): string => `${(bytes / 1024 / 1024).toFixed(0)} MB`

export function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return Number.NaN
  const rank = Math.ceil((p / 100) * sorted.length) - 1
  return sorted[Math.max(0, Math.min(sorted.length - 1, rank))]
}

export async function sizes(db: Knex): Promise<{ total: string; tables: Record<string, string> }> {
  const total = await db.raw('SELECT pg_size_pretty(pg_database_size(current_database())) AS s')
  const rows = await db.raw(
    `SELECT relname, pg_size_pretty(pg_total_relation_size(c.oid)) AS s
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
     ORDER BY pg_total_relation_size(c.oid) DESC LIMIT 8`
  )
  const tables: Record<string, string> = {}
  for (const r of rows.rows as { relname: string; s: string }[]) tables[r.relname] = r.s
  return { total: total.rows[0].s as string, tables }
}
