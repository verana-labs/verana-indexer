// The seam of the spec-first M1b suite over the real system: the applier writes the database, the API is the one the
// service starts. Each seam database name is a Postgres database of its own.
import path from 'node:path'
import knexFactory, { type Knex } from 'knex'
import type { ApiServer } from '../../src/api/server'
import { startApi as startRealApi } from '../../src/api/start'
import { listMigrationFiles } from '../../src/common/utils/migrations'
import { Applier, type ApplierOptions } from '../../src/core/apply/applier'
import { markRunning, publicMessage } from '../../src/core/apply/status'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import type { BlockSource, Continuation, GenesisDoc, RawBlock } from '../../src/core/fetch/source'
import { loadRegistry } from '../../src/core/registry'
import type { Logger } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import type { FakeNode } from '../spec/m1b/_fake_node'
import type { Api, StatePatch } from '../spec/m1b/_harness'

const migrationsDir = path.join(process.cwd(), 'src', 'migrations')
const fresh = new Set<string>()
const running = new Map<string, Set<{ api: ApiServer }>>()

const connection = (database: string): Knex.Config => {
  const base = getConfigForEnv('test')
  return { ...base, connection: { ...(base.connection as object), database }, pool: { min: 0, max: 4 } }
}

const dbOf = (name: string): Knex => knexFactory(connection(name))

// Stops at `cap`, so a recording can be played in steps
class Capped implements BlockSource {
  constructor(
    private readonly inner: RecordingSource,
    private readonly cap: number
  ) {}
  genesis(): Promise<GenesisDoc> {
    return this.inner.genesis()
  }
  continuation(): Promise<Continuation | null> {
    return this.inner.continuation()
  }
  async latestHeight(): Promise<number> {
    return Math.min(this.cap, await this.inner.latestHeight())
  }
  blocks(from: number, to: number): AsyncIterable<RawBlock> {
    return this.inner.blocks(from, Math.min(to, this.cap))
  }
}

async function createDatabase(name: string): Promise<void> {
  const admin = knexFactory(connection('postgres'))
  try {
    await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [name])
    await admin.raw('CREATE DATABASE ??', [name])
  } finally {
    await admin.destroy()
  }
  const db = dbOf(name)
  try {
    for (const file of listMigrationFiles(migrationsDir, '.ts')) {
      await (await import(path.join(migrationsDir, file))).up(db)
    }
  } finally {
    await db.destroy()
  }
}

export async function syncRecording(
  name: string,
  recording: string,
  opts: {
    to?: number
    // more applier options, such as the resolver's phase 2
    applier?: Partial<ApplierOptions> | ((db: Knex) => Partial<ApplierOptions>)
    // run once on a new database, before the first block
    prepare?: (db: Knex) => Promise<void>
  } = {}
): Promise<void> {
  const created = !fresh.has(name)
  if (created) {
    await createDatabase(name)
    fresh.add(name)
  }
  const db = dbOf(name)
  try {
    if (created && opts.prepare) await opts.prepare(db)
    if (opts.to === 0) {
      await markRunning(db)
      return
    }
    const source = new RecordingSource(recording)
    const applier = new Applier({
      db,
      registry: await loadRegistry(),
      source: opts.to === undefined ? source : new Capped(source, opts.to),
      follow: false,
      commitBlocks: 100,
      ...(typeof opts.applier === 'function' ? opts.applier(db) : opts.applier),
    })
    const result = await applier.run()
    if (result.status !== 'done') throw new Error(`the applier stopped: ${JSON.stringify(result.error)}`)
  } finally {
    await db.destroy()
  }
}

export async function startApi(
  name: string,
  opts: { proxy?: FakeNode; allChains?: boolean; log?: Logger } = {}
): Promise<Api> {
  const db = knexFactory({ ...connection(name), pool: { min: 0, max: 10 } })
  // with `allChains` the fake node also answers for the earlier chain ids, so proxied fields are served in each segment
  const chains =
    opts.proxy && opts.allChains
      ? ((await db('segments').distinct('chain_id')) as { chain_id: string }[]).map((r) => r.chain_id)
      : []
  const urls = Object.fromEntries(chains.map((chainId) => [chainId, opts.proxy?.url]))
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    NODE_REST_URL: opts.proxy?.url ?? '',
    NODE_REST_URLS: chains.length > 0 ? JSON.stringify(urls) : '',
  }
  const { api, port } = await startRealApi({
    db,
    port: 0,
    host: '127.0.0.1',
    env,
    config: { appVersion: '5.0.0-dev.0' },
    log: opts.log,
  })
  const entry = { api }
  if (!running.has(name)) running.set(name, new Set())
  running.get(name)?.add(entry)
  return {
    url: `http://127.0.0.1:${port}`,
    wsUrl: `ws://127.0.0.1:${port}`,
    async close() {
      running.get(name)?.delete(entry)
      await api.close()
      await db.destroy()
    },
  }
}

export async function setIndexerState(name: string, patch: StatePatch): Promise<void> {
  const db = dbOf(name)
  try {
    const row: Record<string, unknown> = {}
    if (patch.is_running !== undefined) row.is_running = patch.is_running
    if (patch.is_crawling !== undefined) {
      row.is_crawling = patch.is_crawling
      row.stopped_at = patch.is_crawling ? null : (BigInt(Date.now()) * BigInt(1_000_000)).toString()
    }
    if (patch.heartbeat_now || patch.is_crawling)
      row.heartbeat_at_ns = (BigInt(Date.now()) * BigInt(1_000_000)).toString()
    if (patch.node_latest_height !== undefined) row.node_latest_height = patch.node_latest_height
    if (patch.stopped_reason !== undefined) row.stopped_reason = patch.stopped_reason
    if (patch.last_error !== undefined) {
      row.last_error =
        patch.last_error === null
          ? null
          : JSON.stringify({
              message: publicMessage(new Error(patch.last_error.message)),
              timestamp: new Date().toISOString(),
              service: patch.last_error.service,
            })
    }
    await db('indexer_state').where('id', 1).update(row)
  } finally {
    await db.destroy()
  }
}

export async function notifyProcessed(name: string): Promise<void> {
  for (const { api } of running.get(name) ?? []) api.notifyProcessed()
}
