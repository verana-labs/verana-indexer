import type { Knex } from 'knex'
import { encoders } from '../../src/core/encode'
import { createEntityTables, tableNames } from '../../src/core/store/entity_table'
import { VersionStore } from '../../src/core/store/store'
import { type EntityDef, emptyRouting, type FieldDef } from '../../src/core/types'
import { dropDatabase, freshDatabase, mb, percentile, RssSampler, sizes } from './support'

const VERSIONS = Number(process.env.B2_VERSIONS ?? 1_000_000)
const HEIGHTS = Number(process.env.B2_HEIGHTS ?? 200_000)
const PAGE = 64
const SAMPLES = Number(process.env.B2_SAMPLES ?? 60)
const FLOOR_MS = 300
const DB = 'idx5_bench_b2'
const VARIANT = process.env.B2_INDEX ?? 'base'
const KEEP = process.env.BENCH_KEEP_DB === '1'
const REUSE = process.env.B2_REUSE === '1'

const field = (name: string, sql: FieldDef['sql'], encode: FieldDef['encode']): FieldDef => ({
  name,
  kind: 'stored',
  sql,
  nullable: true,
  encode,
})

const ENTITY: EntityDef = {
  type: 'BENCH_ENTITY',
  table: 'bench_entity',
  key: { kind: 'chain_id', parts: ['id'], reusable: false },
  deletable: true,
  fields: [
    field('vs_id', 'int8', encoders.int64),
    field('name', 'text', encoders.text),
    field('amount', 'numeric', encoders.int64),
    field('modified', 'int8', encoders.time('sub')),
    field('config', 'jsonb', encoders.json),
  ],
  route: () => emptyRouting(),
}

// small deterministic generator
function rng(seed: number): () => number {
  let s = seed >>> 0
  return () => {
    s = (s + 0x6d2b79f5) >>> 0
    let t = s
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

async function fill(db: Knex): Promise<{ entries: number; versions: number; deleted: number; seconds: number }> {
  const store = new VersionStore()
  const rand = rng(42)
  const live: number[] = []
  let nextId = 1
  let versions = 0
  let deleted = 0
  const perHeight = VERSIONS / HEIGHTS
  const started = performance.now()
  const BATCH = 500
  for (let from = 1; from <= HEIGHTS; from += BATCH) {
    const trx = await db.transaction()
    for (let h = from; h < from + BATCH && h <= HEIGHTS; h++) {
      // 1..2*perHeight-1 writes, mean perHeight
      const n = Math.max(1, Math.round(perHeight * 2 * rand()))
      for (let i = 0; i < n && versions < VERSIONS; i++) {
        const p = rand()
        const fields = {
          vs_id: String(1 + Math.floor(rand() * 5000)),
          name: `entry-${Math.floor(rand() * 1e9)}`,
          amount: String(Math.floor(rand() * 1e12)),
          modified: String(BigInt(h) * 1_000_000_000n + BigInt(Math.floor(rand() * 1e9))),
          config: { a: Math.floor(rand() * 100), b: 'x' },
        }
        if (p < 0.3 || live.length === 0) {
          const id = nextId++
          await store.newEntry(trx, ENTITY, String(id))
          await store.write(trx, ENTITY, id, h, fields)
          live.push(id)
        } else if (p < 0.9) {
          await store.write(trx, ENTITY, live[Math.floor(rand() * live.length)], h, fields)
        } else {
          const at = Math.floor(rand() * live.length)
          const id = live[at]
          live[at] = live[live.length - 1]
          live.pop()
          await store.write(trx, ENTITY, id, h, {
            deleted: true,
            deleted_at: String(BigInt(h) * 1_000_000_000n),
            deleted_height: String(h),
            end_reason: 'REVOKED',
          })
          deleted++
        }
        versions++
      }
    }
    await trx.commit()
    if ((from - 1) % 20_000 < BATCH && from > 1)
      process.stderr.write(
        `fill: height ${from} versions ${versions} ${Math.round((performance.now() - started) / 1000)} s\n`
      )
  }
  return { entries: nextId - 1, versions, deleted, seconds: (performance.now() - started) / 1000 }
}

type Rows = Record<string, unknown>[]

// the predicate of the store's read; the range variant states it with the range operator so that a GiST index applies
const AT = (h: number) =>
  VARIANT.startsWith('gist_op')
    ? `int8range(v.valid_from, v.valid_to) @> ${h}::int8`
    : `v.valid_from <= ${h} AND (v.valid_to IS NULL OR v.valid_to > ${h})`

async function liveAt(db: Knex, h: number): Promise<Rows> {
  const r = await db.raw(
    `SELECT entry_id, modified FROM bench_entity_v v WHERE ${AT(h)} AND NOT deleted ORDER BY entry_id`
  )
  return r.rows as Rows
}

async function measure(
  fn: () => Promise<unknown>,
  n: number
): Promise<{ p50: number; p95: number; p99: number; max: number }> {
  const times: number[] = []
  for (let i = 0; i < n; i++) {
    const started = performance.now()
    await fn()
    times.push(performance.now() - started)
  }
  times.sort((a, b) => a - b)
  return {
    p50: percentile(times, 50),
    p95: percentile(times, 95),
    p99: percentile(times, 99),
    max: times[times.length - 1],
  }
}

const round = (v: number): number => Number(v.toFixed(2))

async function applyVariant(db: Knex): Promise<void> {
  const t = tableNames(ENTITY).versions
  for (const name of ['range_gist', 'range_idx', 'modified_idx']) await db.raw(`DROP INDEX IF EXISTS ${t}_${name}`)
  if (VARIANT === 'gist') {
    await db.raw('CREATE EXTENSION IF NOT EXISTS btree_gist')
    await db.raw(`CREATE INDEX ${t}_range_gist ON ${t} USING gist (entry_id, int8range(valid_from, valid_to))`)
  }
  if (VARIANT === 'gist_op') {
    await db.raw(`CREATE INDEX ${t}_range_gist ON ${t} USING gist (int8range(valid_from, valid_to))`)
  }
  if (VARIANT === 'range_btree' || VARIANT === 'range_btree+sort') {
    await db.raw(`CREATE INDEX ${t}_range_idx ON ${t} (valid_to, valid_from)`)
  }
  if (VARIANT.endsWith('+sort')) {
    await db.raw(`CREATE INDEX ${t}_modified_idx ON ${t} (modified, entry_id)`)
  }
  await db.raw(`ANALYZE ${t}`)
}

async function main(): Promise<void> {
  const db = REUSE ? await reopen() : await freshDatabase(DB, 4)
  const rss = new RssSampler()
  rss.start()
  try {
    let filled: Awaited<ReturnType<typeof fill>> | null = null
    if (!REUSE) {
      await createEntityTables(db, ENTITY)
      filled = await fill(db)
    }
    await db.raw('VACUUM ANALYZE bench_entity_v')
    await applyVariant(db)
    const store = new VersionStore()
    const out: Record<string, unknown> = {
      bench: 'B2 versioned list reads',
      variant: VARIANT,
      fill: filled,
      floor_ms: FLOOR_MS,
    }
    const counts = (
      await db.raw('SELECT count(*) AS versions, count(DISTINCT entry_id) AS entries FROM bench_entity_v')
    ).rows[0]
    out.table = { ...counts, size: (await sizes(db)).tables }
    const heights = [0.1, 0.5, 1].map((f) => Math.round(HEIGHTS * f))
    const results: Record<string, unknown>[] = []
    let worst: { p95: number; label: string; sql: string; params: unknown[] } | null = null

    for (const h of heights) {
      const live = await liveAt(db, h)
      const bySort = [...live].sort(
        (a, b) =>
          Number(BigInt(a.modified as string) - BigInt(b.modified as string)) || Number(a.entry_id) - Number(b.entry_id)
      )
      const depths: [string, number][] = [
        ['first', 0],
        ['25%', 0.25],
        ['50%', 0.5],
        ['90%', 0.9],
        ['last', 1],
      ]
      for (const [label, frac] of depths) {
        // cursors spread inside a band around the depth, so that one page does not stay cached
        const position = (n: number, size: number): number => {
          if (frac === 1) return Math.max(0, size - 64 - (n % 8))
          const band = Math.max(1, Math.floor(size * 0.02))
          return Math.min(size - 1, Math.floor(size * frac) + ((n * 37) % band))
        }
        const keyCursor = (n: number): number | undefined =>
          frac === 0 ? undefined : Number(live[position(n, live.length)].entry_id)
        let i = 0
        const keySql = (c: number | undefined) =>
          `SELECT v.* FROM bench_entity_v v WHERE ${AT(h)} AND v.deleted = false ${c === undefined ? '' : `AND v.entry_id > ${c}`} ORDER BY v.entry_id ASC LIMIT ${PAGE}`
        const key = await measure(async () => {
          const c = keyCursor(i++)
          if (VARIANT.startsWith('gist_op')) await db.raw(keySql(c))
          else await store.list(db, ENTITY, {}, h, { limit: PAGE, ...(c === undefined ? {} : { after: c }) })
        }, SAMPLES)
        results.push({ H: h, order: 'key (store.list)', depth: label, live: live.length, ...mapRound(key) })
        if (!worst || key.p95 > worst.p95) {
          const c = keyCursor(3)
          worst = {
            p95: key.p95,
            label: `key H=${h} ${label}`,
            sql: keySql(c),
            params: [],
          }
        }

        const sortCursor = (n: number): { modified: string; entry_id: string } | null => {
          if (frac === 0) return null
          const r = bySort[position(n, bySort.length)]
          return { modified: String(r.modified), entry_id: String(r.entry_id) }
        }
        const sortSql = (c: { modified: string; entry_id: string } | null) => ({
          sql: `SELECT v.* FROM bench_entity_v v WHERE ${AT(h)} AND NOT v.deleted ${c ? `AND (v.modified, v.entry_id) > (${c.modified}, ${c.entry_id})` : ''} ORDER BY v.modified, v.entry_id LIMIT ${PAGE}`,
          params: [] as unknown[],
        })
        let j = 0
        const sort = await measure(async () => {
          await db.raw(sortSql(sortCursor(j++)).sql)
        }, SAMPLES)
        results.push({
          H: h,
          order: 'sort column modified (raw query)',
          depth: label,
          live: bySort.length,
          ...mapRound(sort),
        })
        if (!worst || sort.p95 > worst.p95)
          worst = { p95: sort.p95, label: `sort H=${h} ${label}`, ...sortSql(sortCursor(3)) }
      }
    }
    if (worst) {
      const plan = await db.raw(`EXPLAIN (ANALYZE, BUFFERS) ${(worst as { sql: string }).sql}`)
      out.worst_case = { label: (worst as { label: string }).label, sql: (worst as { sql: string }).sql }
      out.explain = (plan.rows as { 'QUERY PLAN': string }[]).map((r) => r['QUERY PLAN'])
    }

    out.results = results
    const max = Math.max(...results.map((r) => r.p95_ms as number))
    out.worst_p95_ms = max
    out.pass = max < FLOOR_MS
    out.peak_rss = mb(rss.stop())
    process.stdout.write(`${JSON.stringify(out, null, 2)}\n`)
    if (!out.pass) process.exitCode = 1
  } finally {
    await db.destroy()
    if (!KEEP) await dropDatabase(DB)
  }
}

const mapRound = (m: { p50: number; p95: number; p99: number; max: number }) => ({
  p50_ms: round(m.p50),
  p95_ms: round(m.p95),
  p99_ms: round(m.p99),
  max_ms: round(m.max),
})

function _sortAtAbs(rows: Rows, i: number): { modified: string; entry_id: string } {
  const r = rows[Math.max(0, i)]
  return { modified: String(r.modified), entry_id: String(r.entry_id) }
}

async function reopen(): Promise<Knex> {
  const { default: knexFactory } = await import('knex')
  const { benchPg } = await import('./support')
  const pg = benchPg()
  return knexFactory({
    client: 'pg',
    connection: { host: pg.host, port: pg.port, user: pg.user, password: pg.password, database: DB },
    pool: { min: 1, max: 4 },
  })
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : error}\n`)
  process.exit(1)
})
