// B3: the M2 list methods (CO-QRY-2, VS-QRY-2) over a large history, through the API.
// B3_LISTS=1 runs it; without it the script exits at once. Bench Postgres as in support.ts (BENCH_PG_*).
import { Buffer } from 'node:buffer'
import { request } from 'node:http'
import { toBech32 } from '@cosmjs/encoding'
import type { Knex } from 'knex'
import { apiConfig } from '../../src/api/config'
import { loadRoutes } from '../../src/api/framework/registry'
import { createApiServer } from '../../src/api/server'
import { ensureBlockPartitions } from '../../src/core/store/partitions'
import { dropDatabase, freshDatabase, mb, percentile, RssSampler } from './support'

const CORPORATIONS = Number(process.env.B3_CORPORATIONS ?? 100_000)
const SERVICES = Number(process.env.B3_SERVICES ?? 300_000)
const HEIGHTS = Number(process.env.B3_HEIGHTS ?? 100_000)
const SAMPLES = Number(process.env.B3_SAMPLES ?? 60)
const PAGE = 64
const FLOOR_MS = 300
const DB = process.env.B3_DB ?? 'idx5_bench_b3'
const KEEP = process.env.BENCH_KEEP_DB === '1'
const NS = 1_000_000_000n
const T0 = 1_760_000_000n * NS
const timeAt = (h: number): bigint => T0 + BigInt(h) * 6n * NS
const CHUNK = 2000

type Row = Record<string, unknown>

// Rows of a table with every NOT NULL column without a default given a neutral value, then the overrides
async function filler(db: Knex, table: string): Promise<(over: Row) => Row> {
  const { rows } = await db.raw(
    `SELECT column_name, data_type, udt_name FROM information_schema.columns
     WHERE table_schema = current_schema() AND table_name = ? AND is_nullable = 'NO' AND column_default IS NULL AND is_identity = 'NO'`,
    [table]
  )
  const base: Row = {}
  for (const c of rows as { column_name: string; data_type: string; udt_name: string }[]) {
    if (c.data_type === 'ARRAY') base[c.column_name] = '{}'
    else if (c.udt_name === 'jsonb' || c.udt_name === 'json') base[c.column_name] = '{}'
    else if (c.udt_name === 'bool') base[c.column_name] = false
    else if (c.udt_name.startsWith('int') || c.udt_name === 'numeric') base[c.column_name] = 0
    else base[c.column_name] = ''
  }
  return (over) => ({ ...base, ...over })
}

async function insertAll(db: Knex, table: string, count: number, make: (i: number) => Row[]): Promise<number> {
  let buffer: Row[] = []
  let total = 0
  for (let i = 1; i <= count; i++) {
    buffer.push(...make(i))
    if (buffer.length >= CHUNK) {
      await db.batchInsert(table, buffer, CHUNK)
      total += buffer.length
      buffer = []
    }
  }
  if (buffer.length > 0) {
    await db.batchInsert(table, buffer, CHUNK)
    total += buffer.length
  }
  return total
}

const rng = (seed: number): (() => number) => {
  let s = seed >>> 0
  return () => {
    s = (s + 0x6d2b79f5) >>> 0
    let t = s
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const bytesOf = (tag: number, i: number): Uint8Array => {
  const out = new Uint8Array(20)
  new DataView(out.buffer).setUint32(0, tag)
  new DataView(out.buffer).setUint32(4, i)
  return out
}
const policyOf = (i: number): string => toBech32('verana', bytesOf(1, i))
const vsAccountOf = (j: number): string => toBech32('verana', bytesOf(2, j))
const memberOf = (n: number): string => toBech32('verana', bytesOf(3, n))
const vidOf = (n: number): string => `did:example:bench-${n}`
const MSG_TYPES = ['MSG_TYPE_STORE_DIGEST', 'MSG_TYPE_ISSUE_CREDENTIAL']

// Corporation i is created at c(i); its own entry is the service i; the other services are spread over the owners
const createdAt = (i: number): number => 1 + Math.floor(((i - 1) * HEIGHTS * 0.9) / CORPORATIONS)
const serviceCreatedAt = (j: number): number =>
  j <= CORPORATIONS ? createdAt(j) : Math.min(Math.floor(HEIGHTS * 0.95), createdAt(ownerOf(j)) + 1 + (j % 500))
const ownerOf = (j: number): number => (j <= CORPORATIONS ? j : ((j - 1) % CORPORATIONS) + 1)

async function fill(db: Knex): Promise<Record<string, number>> {
  const rand = rng(7)
  const counts: Record<string, number> = {}

  const corp = await filler(db, 'corporation_v')
  counts.corporation_v = await insertAll(db, 'corporation_v', CORPORATIONS, (i) => {
    const c = createdAt(i)
    const created = timeAt(c).toString()
    const base = corp({
      entry_id: i,
      id: i,
      policy_address: policyOf(i),
      created: created,
      language: 'en',
      active_version: 1,
      accepted_ngf_version: 1,
      modified: created,
    })
    // a third of the corporations change their vs_id later
    if (i % 3 !== 0) return [{ ...base, valid_from: c, valid_to: null, vs_id: i }]
    const u = Math.min(HEIGHTS, c + 1 + Math.floor(rand() * 200))
    return [
      { ...base, valid_from: c, valid_to: u, vs_id: i },
      { ...base, valid_from: u, valid_to: null, vs_id: i, modified: timeAt(u).toString() },
    ]
  })

  const vs = await filler(db, 'verifiable_service_v')
  counts.verifiable_service_v = await insertAll(db, 'verifiable_service_v', SERVICES, (j) => {
    const c = serviceCreatedAt(j)
    const created = timeAt(c).toString()
    const base = vs({
      entry_id: j,
      id: j,
      corporation_id: ownerOf(j),
      vs_account: j % 4 === 0 ? vsAccountOf(j) : '',
      msg_types: j % 4 === 0 ? `{${MSG_TYPES.join(',')}}` : '{}',
      period: j % 4 === 0 ? 3600 : null,
      spend_limit: '[]',
      fee_spend_limit: '[]',
      created: created,
      modified: created,
    })
    // a fifth of the services rotate their identifier later
    if (j % 5 !== 0) return [{ ...base, valid_from: c, valid_to: null, vid: vidOf(j) }]
    const u = Math.min(HEIGHTS, c + 1 + Math.floor(rand() * 300))
    return [
      { ...base, valid_from: c, valid_to: u, vid: vidOf(j) },
      { ...base, valid_from: u, valid_to: null, vid: `${vidOf(j)}-r`, modified: timeAt(u).toString() },
    ]
  })

  // groups: the council is group 1; corporation i has group i + 1 with three members and every fifth a proposal
  const pm = await filler(db, 'policy_map')
  await db.batchInsert(
    'policy_map',
    [pm({ policy_address: memberOf(0), group_id: 1, council: true, created_height: 1, anchored_height: 1 })],
    1
  )
  counts.policy_map =
    1 +
    (await insertAll(db, 'policy_map', CORPORATIONS, (i) => [
      pm({
        policy_address: policyOf(i),
        group_id: i + 1,
        corporation_id: i,
        council: false,
        created_height: createdAt(i),
        anchored_height: createdAt(i),
      }),
    ]))
  const grp = await filler(db, 'group_state_v')
  counts.group_state_v = await insertAll(db, 'group_state_v', CORPORATIONS, (i) => [
    grp({
      entry_id: i + 1,
      valid_from: createdAt(i),
      valid_to: null,
      group_id: i + 1,
      version: 1,
      total_weight: '3',
      policy_address: policyOf(i),
      decision_policy: JSON.stringify({ '@type': '/cosmos.group.v1.ThresholdDecisionPolicy', threshold: '2' }),
    }),
  ])
  const mem = await filler(db, 'group_members')
  counts.group_members = await insertAll(db, 'group_members', CORPORATIONS, (i) =>
    [0, 1, 2].map((k) =>
      mem({
        group_id: i + 1,
        address: memberOf(i * 3 + k),
        weight: '1',
        valid_from: createdAt(i),
        valid_to: null,
        added_at: timeAt(createdAt(i)).toString(),
      })
    )
  )
  const council = Array.from({ length: 10 }, (_, k) =>
    mem({
      group_id: 1,
      address: policyOf(1 + k * 7),
      weight: '1',
      valid_from: 1,
      valid_to: null,
      added_at: timeAt(1).toString(),
    })
  )
  await db.batchInsert('group_members', council, 10)
  const prop = await filler(db, 'group_proposal_v')
  counts.group_proposal_v = await insertAll(db, 'group_proposal_v', Math.floor(CORPORATIONS / 5), (k) => {
    const i = k * 5
    return [
      prop({
        entry_id: k,
        valid_from: Math.min(HEIGHTS, createdAt(i) + 2),
        valid_to: null,
        id: k,
        group_policy_address: policyOf(i),
        status: 'PROPOSAL_STATUS_SUBMITTED',
        voting_period_end: timeAt(HEIGHTS + 10_000).toString(),
        submit_time: timeAt(createdAt(i) + 2).toString(),
        modified_at: timeAt(createdAt(i) + 2).toString(),
      }),
    ]
  })
  return counts
}

async function seedState(db: Knex): Promise<void> {
  await db.transaction((trx) => ensureBlockPartitions(trx, 1, 1_000_000_000))
  const blocks = await filler(db, 'blocks')
  const heights = new Set([1, ...[0.1, 0.5, 1].map((f) => Math.round(HEIGHTS * f))])
  await db.batchInsert(
    'blocks',
    [...heights].map((h) => blocks({ height: h, time_ns: timeAt(h).toString(), hash: `H${h}` })),
    100
  )
  const seg = await filler(db, 'segments')
  await db('segments').insert(
    seg({ seq: 1, chain_id: 'bench-1', kind: 'FIRST', initial_height: 1, genesis_time_ns: timeAt(0).toString() })
  )
}

const beat = async (db: Knex): Promise<void> => {
  await db('indexer_state')
    .where('id', 1)
    .update({
      chain_applied_height: HEIGHTS,
      processed_height: HEIGHTS,
      processed_time_ns: timeAt(HEIGHTS).toString(),
      processed_at_ns: (BigInt(Date.now()) * 1_000_000n).toString(),
      heartbeat_at_ns: (BigInt(Date.now()) * 1_000_000n).toString(),
      history_complete: true,
      is_running: true,
      vpr_id: 'bench-1',
    })
}

function get(port: number, path: string, height: number): Promise<{ status: number; body: Row }> {
  return new Promise((resolve, reject) => {
    const req = request(
      { host: '127.0.0.1', port, path, method: 'GET', headers: { 'At-Block-Height': String(height) } },
      (res) => {
        const chunks: Buffer[] = []
        res.on('data', (c: Buffer) => chunks.push(c))
        res.on('end', () =>
          resolve({ status: res.statusCode ?? 0, body: JSON.parse(Buffer.concat(chunks).toString('utf8')) })
        )
      }
    )
    req.on('error', reject)
    req.end()
  })
}

const round = (v: number): number => Number(v.toFixed(2))

async function main(): Promise<void> {
  if (process.env.B3_LISTS !== '1') {
    process.stdout.write('skipped: set B3_LISTS=1 (and BENCH_PG_* for the Postgres to use)\n')
    return
  }
  const db = await freshDatabase(DB, 8)
  const rss = new RssSampler()
  rss.start()
  let timer: ReturnType<typeof setInterval> | null = null
  try {
    const started = performance.now()
    const counts = await fill(db)
    await seedState(db)
    await beat(db)
    for (const t of [
      'corporation_v',
      'verifiable_service_v',
      'group_state_v',
      'group_members',
      'group_proposal_v',
      'policy_map',
    ])
      await db.raw(`VACUUM ANALYZE ${t}`)
    const fillSeconds = (performance.now() - started) / 1000
    timer = setInterval(() => void beat(db), 2000)
    timer.unref()
    const api = createApiServer({
      db,
      routes: await loadRoutes(),
      config: apiConfig({}, { requestTimeoutMs: 20_000, stateCacheMs: 1000, cors: undefined }),
    })
    const port = await api.listen(0, '127.0.0.1')

    const heights = [0.1, 0.5, 1].map((f) => Math.round(HEIGHTS * f))
    const results: Row[] = []
    const cases: { name: string; path: string; key: string }[] = [
      {
        name: 'CO-QRY-2 corporations',
        path: '/v5/corporation/list',
        key: 'corporations',
      },
      {
        name: 'VS-QRY-2 services',
        path: '/v5/verifiable-service/list',
        key: 'verifiable_services',
      },
    ]
    let worst = 0
    for (const c of cases) {
      for (const h of heights) {
        // the ids live at h, newest first, so the cursors can be spread over the whole list
        const live = (
          (await db
            .raw(
              `SELECT entry_id FROM ${c.path.includes('corporation') ? 'corporation_v' : 'verifiable_service_v'}
               WHERE valid_from <= ? AND (valid_to IS NULL OR valid_to > ?) ORDER BY entry_id DESC`,
              [h, h]
            )
            .then((r) => r.rows)) as { entry_id: string }[]
        ).map((r) => Number(r.entry_id))
        for (const [label, frac] of [
          ['first', 0],
          ['25%', 0.25],
          ['50%', 0.5],
          ['90%', 0.9],
          ['last', 1],
        ] as [string, number][]) {
          const times: number[] = []
          let short = 0
          for (let n = 0; n < SAMPLES; n++) {
            const band = Math.max(1, Math.floor(live.length * 0.02))
            const at =
              frac === 1
                ? Math.max(0, live.length - PAGE - (n % 8))
                : Math.min(live.length - PAGE - 1, Math.floor(live.length * frac) + ((n * 37) % band))
            const cursor = frac === 0 ? '' : `&max_id=${live[at]}`
            const begin = performance.now()
            const r = await get(port, `${c.path}?limit=${PAGE}${cursor}`, h)
            times.push(performance.now() - begin)
            if (r.status !== 200) throw new Error(`${c.path} ${r.status} ${JSON.stringify(r.body)}`)
            if ((r.body[c.key] as unknown[]).length < PAGE && frac !== 1) short++
          }
          times.sort((a, b) => a - b)
          const p95 = percentile(times, 95)
          worst = Math.max(worst, p95)
          results.push({
            method: c.name,
            H: h,
            live: live.length,
            depth: label,
            p50_ms: round(percentile(times, 50)),
            p95_ms: round(p95),
            p99_ms: round(percentile(times, 99)),
            max_ms: round(times[times.length - 1]),
            short_pages: short,
          })
        }
      }
    }

    // one filter of each method at the full history
    const filtered: { name: string; path: string; sample: () => Promise<string> }[] = [
      {
        name: 'CO vs_id',
        path: '/v5/corporation/list',
        sample: async () => `vs_id=${1 + Math.floor(Math.random() * CORPORATIONS)}`,
      },
      {
        name: 'CO policy_address',
        path: '/v5/corporation/list',
        sample: async () => `policy_address=${policyOf(1 + Math.floor(Math.random() * CORPORATIONS))}`,
      },
      { name: 'CO council_member=true', path: '/v5/corporation/list', sample: async () => 'council_member=true' },
      {
        name: 'CO modified_after',
        path: '/v5/corporation/list',
        sample: async () =>
          `modified_after=${new Date(Number(timeAt(Math.round(HEIGHTS * 0.9)) / 1_000_000n)).toISOString()}`,
      },
      {
        name: 'CO vid',
        path: '/v5/corporation/list',
        sample: async () => `vid=${encodeURIComponent(vidOf(1 + Math.floor(Math.random() * CORPORATIONS)))}`,
      },
      {
        name: 'VS corporation_id',
        path: '/v5/verifiable-service/list',
        sample: async () => `corporation_id=${1 + Math.floor(Math.random() * CORPORATIONS)}`,
      },
      {
        name: 'VS vid',
        path: '/v5/verifiable-service/list',
        sample: async () => `vid=${encodeURIComponent(vidOf(1 + Math.floor(Math.random() * SERVICES)))}`,
      },
      {
        name: 'VS vid_prefix',
        path: '/v5/verifiable-service/list',
        sample: async () =>
          `vid_prefix=${encodeURIComponent(`did:example:bench-${1 + Math.floor(Math.random() * 9)}`)}`,
      },
      { name: 'VS msg_type', path: '/v5/verifiable-service/list', sample: async () => `msg_type=${MSG_TYPES[0]}` },
      {
        name: 'VS vs_account',
        path: '/v5/verifiable-service/list',
        sample: async () => `vs_account=${vsAccountOf(4 * (1 + Math.floor(Math.random() * 1000)))}`,
      },
      {
        name: 'VS modified_after',
        path: '/v5/verifiable-service/list',
        sample: async () =>
          `modified_after=${new Date(Number(timeAt(Math.round(HEIGHTS * 0.9)) / 1_000_000n)).toISOString()}`,
      },
    ]
    const filterResults: Row[] = []
    for (const f of filtered) {
      const times: number[] = []
      let status = 0
      for (let n = 0; n < SAMPLES; n++) {
        const q = await f.sample()
        const begin = performance.now()
        const r = await get(port, `${f.path}?limit=${PAGE}&${q}`, HEIGHTS)
        times.push(performance.now() - begin)
        status = r.status
      }
      times.sort((a, b) => a - b)
      filterResults.push({
        filter: f.name,
        status,
        p50_ms: round(percentile(times, 50)),
        p95_ms: round(percentile(times, 95)),
        max_ms: round(times[times.length - 1]),
      })
    }

    const sizeRows = (
      await db.raw(
        `SELECT relname, pg_total_relation_size(oid) AS bytes FROM pg_class
         WHERE relname IN ('corporation_v','verifiable_service_v','group_state_v','group_members','group_proposal_v')`
      )
    ).rows as { relname: string; bytes: string }[]
    const out = {
      bench: 'B3 M2 list methods',
      corporations: CORPORATIONS,
      services: SERVICES,
      heights: HEIGHTS,
      rows: counts,
      fill_seconds: round(fillSeconds),
      table_mb: Object.fromEntries(sizeRows.map((r) => [r.relname, round(Number(r.bytes) / 1048576)])),
      floor_ms: FLOOR_MS,
      results,
      filters: filterResults,
      worst_p95_ms: round(worst),
      pass: worst < FLOOR_MS,
      peak_rss: mb(rss.stop()),
    }
    process.stdout.write(`${JSON.stringify(out, null, 2)}\n`)
    await api.close()
    if (!out.pass) process.exitCode = 1
  } finally {
    if (timer) clearInterval(timer)
    await db.destroy()
    if (!KEEP) await dropDatabase(DB)
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : error}\n`)
  process.exit(1)
})
