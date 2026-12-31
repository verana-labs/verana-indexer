import { afterEach, beforeAll, beforeEach, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import type { Applier, ApplierOptions } from '../../../../src/core/apply/applier'
import { type DecodedBlock, defineModule } from '../../../../src/core/types'
import { getConfigForEnv } from '../../../../src/knexfile'
import { noHooks, ResolverRunner } from '../../../../src/resolver/runner'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'
import { control } from '../../../fixtures/modules_m1a/control'
import type { TestDb } from '../harness'
import { fxRegistry, makeApplier, openApplierDb, snapshot, state } from './helpers'
import { Relay } from './relay'

const doc = genesisDoc('test-1', 1, T0 - 5n * SEC)

const created = (n: number): DecodedBlock[] =>
  Array.from({ length: n }, (_, i) =>
    blk(i + 1, T0 + BigInt(i) * SEC, { txs: [tx([vev('fx_create', { id: String(i + 1), name: `n${i + 1}` })])] })
  )

// the ids of the activity items are identities of the database; a rolled-back run leaves holes in them
const noIds = (rows: unknown[]): unknown[] =>
  rows.map((r) => {
    const { id: _id, ...rest } = r as Record<string, unknown>
    return rest
  })

async function content(db: Knex): Promise<Record<string, unknown[]>> {
  const { activity_items, ...rest } = await snapshot(db)
  return { ...rest, activity_items: noIds(activity_items) }
}

// a restart opens a bootstrap row of its own, the rest of the work must match
const work = async (db: Knex) =>
  (await db('resolver_work').whereNot('kind', 'BOOTSTRAP').orderBy(['height', 'kind'])).map((r) => [
    r.height,
    r.kind,
    r.done,
    r.done_height,
  ])

const slowModule = defineModule({
  name: 'sq',
  entities: [],
  seedAfter: ['fx_core'],
  skips: [],
  ticks: [],
  handlers: {
    'vs/fx_slow': async (ctx) => {
      await ctx.trx.raw('set local statement_timeout = 50')
      await ctx.trx.raw('select pg_sleep(2)')
    },
  },
})

const resolverModule = defineModule({
  name: 'rz',
  entities: [],
  seedAfter: ['fx_core'],
  skips: [],
  ticks: [],
  handlers: { 'ac/trigger_resolver': async () => undefined },
})

const chain = created(12)

const triggerChain = (): DecodedBlock[] => {
  const blocks = emptyBlocks(1, 6, T0)
  blocks[4] = blk(5, T0 + 4n * SEC, {
    txs: [tx([vev('trigger_resolver', { vs_id: '7', vid: 'did:web:late' }, 0, { module: 'ac' })])],
  })
  return blocks
}

const options = (over: Partial<ApplierOptions> = {}): Partial<ApplierOptions> => ({
  commitBlocks: 4,
  prefetch: { windowSize: 1, concurrency: 1 },
  ...over,
})

const withPhase2 = (db: Knex): Partial<ApplierOptions> =>
  options({
    commitBlocks: 500,
    registry: fxRegistry([resolverModule]),
    phase2: new ResolverRunner(db, noHooks),
    resolverWork: true,
    blockIntervalMs: 60_000,
  })

let t: TestDb
let relay: Relay
let faulty: Knex
let expected: Record<string, unknown[]>
let expectedPhase2: { content: Record<string, unknown[]>; work: unknown[][] }

// knex the way the service builds it, behind a relay and with its own application name
async function openFaulty(): Promise<Knex> {
  const base = getConfigForEnv('test')
  const connection = base.connection as { host: string; port: number; password?: string }
  relay = new Relay(connection)
  await relay.listen()
  return knexFactory({
    ...base,
    // knex hides the password from a copy of the connection
    connection: {
      ...connection,
      password: connection.password,
      host: '127.0.0.1',
      port: relay.port,
      application_name: t.schema,
    },
    searchPath: [t.schema],
    pool: { ...(base.pool as object), min: 0, max: 2 },
  })
}

async function killBackends(): Promise<void> {
  await t.db.raw(
    'select pg_terminate_backend(pid) from pg_stat_activity where application_name = ? and pid <> pg_backend_pid()',
    [t.schema]
  )
}

// What clean runs of the two chains leave behind, to compare the runs that met a fault with
beforeAll(async () => {
  control.reset()
  const plain = await openApplierDb()
  expect((await makeApplier(plain, new MemorySource(doc, chain), options()).run()).status).toBe('done')
  expected = await content(plain.db)
  await plain.close()
  const resolving = await openApplierDb()
  const result = await makeApplier(resolving, new MemorySource(doc, triggerChain()), withPhase2(resolving.db)).run()
  expect(result.status).toBe('done')
  expectedPhase2 = { content: await content(resolving.db), work: await work(resolving.db) }
  await resolving.close()
})

beforeEach(async () => {
  control.reset()
  t = await openApplierDb()
  faulty = await openFaulty()
})
afterEach(async () => {
  await faulty.destroy()
  await relay.close()
  await t.close()
})

// An applier on the faulty connection that stops at its first wait for a retry, so a failure shows as the stop it leaves
function stopAtRetry(source: MemorySource, over: Partial<ApplierOptions> = {}) {
  const announced: number[] = []
  const atRetry: { announced: number[]; row?: Record<string, unknown> } = { announced: [] }
  const holder: { applier?: Applier } = {}
  const applier = makeApplier(t, source, {
    ...options(),
    db: faulty,
    sleep: async () => {
      atRetry.announced = [...announced]
      atRetry.row = await state(t.db)
      holder.applier?.stop()
    },
    onProcessed: (h) => void announced.push(h),
    ...over,
  })
  holder.applier = applier
  return { applier, announced, atRetry }
}

describe('a commit that fails', () => {
  test('a COMMIT that never reaches the server is not announced, and a restart applies every block', async () => {
    relay.cut('COMMIT;', 2, 'before')
    const { applier, atRetry } = stopAtRetry(new MemorySource(doc, chain))
    await applier.run()
    expect(atRetry.announced).toEqual([4])
    expect(atRetry.row).toMatchObject({ processed_height: '4' })
    expect(await t.db('blocks').count()).toEqual([{ count: '4' }])

    const again = await makeApplier(t, new MemorySource(doc, chain), options()).run()
    expect(again.status).toBe('done')
    expect(await content(t.db)).toEqual(expected)
  })

  test('a COMMIT that was done but whose answer was lost is not announced, and a restart goes on without a gap', async () => {
    relay.cut('COMMIT;', 2, 'after-ack')
    const { applier, atRetry } = stopAtRetry(new MemorySource(doc, chain))
    await applier.run()
    expect(atRetry.announced).toEqual([4])

    const again = await makeApplier(t, new MemorySource(doc, chain), options()).run()
    expect(again.status).toBe('done')
    expect(await content(t.db)).toEqual(expected)
  })

  test.each([
    'before',
    'after-ack',
  ] as const)('the commit of phase 2 (%s): the block is not announced, and a restart finishes phase 2', async (mode) => {
    relay.cut('COMMIT;', 2, mode)
    const source = new MemorySource(doc, triggerChain())
    const { applier, atRetry } = stopAtRetry(source, withPhase2(faulty))
    await applier.run()
    expect(atRetry.announced).toEqual([])
    expect(atRetry.row).toMatchObject({ chain_applied_height: '5', processed_height: mode === 'before' ? '0' : '5' })

    const again = await makeApplier(t, source, withPhase2(t.db)).run()
    expect(again.status).toBe('done')
    expect(await content(t.db)).toEqual(expectedPhase2.content)
    expect(await work(t.db)).toEqual(expectedPhase2.work)
  })
})

describe('a database that goes away and comes back', () => {
  test('backends terminated while a run is open: it retries with the backoff and completes like a clean run', async () => {
    const waits: number[] = []
    const seen: Record<string, unknown>[] = []
    const source = new MemorySource(doc, chain)
    const real = source.blocks.bind(source)
    const killAt = new Set([6, 10])
    source.blocks = async function* (from, to) {
      for await (const raw of real(from, to)) {
        if (killAt.delete(raw.height)) await killBackends()
        yield raw
      }
    }
    const warnings: string[] = []
    const result = await makeApplier(t, source, {
      ...options(),
      db: faulty,
      sleep: async (ms) => {
        waits.push(ms)
        seen.push(await state(t.db))
      },
      log: { debug() {}, info() {}, warn: (m) => void warnings.push(m), error() {} },
    }).run()
    expect(result.status).toBe('done')
    expect(waits).toEqual([10_000, 10_000])
    expect(warnings).toEqual(['storage failed, retrying', 'storage failed, retrying'])
    // the node was not the cause: its height stays known and nothing says "waiting for the node"
    for (const row of seen) {
      expect(row.node_latest_height).not.toBeNull()
      expect(row.stopped_reason).not.toBe('waiting for the node')
    }
    expect(await state(t.db)).toMatchObject({ is_crawling: true, stopped_reason: null, stopped_at: null })
    expect(await content(t.db)).toEqual(expected)
  })

  test('a BEGIN that fails is retried', async () => {
    relay.cut('BEGIN;', 2, 'before')
    const waits: number[] = []
    const result = await makeApplier(t, new MemorySource(doc, chain), {
      ...options(),
      db: faulty,
      sleep: async (ms) => void waits.push(ms),
    }).run()
    expect(result.status).toBe('done')
    expect(waits).toEqual([10_000])
    expect(await content(t.db)).toEqual(expected)
  })

  test('a statement cancelled by its timeout is a fail-stop, not a retry', async () => {
    const waits: number[] = []
    const source = new MemorySource(doc, [
      blk(1, T0, { txs: [tx([vev('fx_create', { id: '1', name: 'a' })])] }),
      blk(2, T0 + SEC, { txs: [tx([vev('fx_slow')])] }),
    ])
    const result = await makeApplier(t, source, {
      registry: fxRegistry([slowModule]),
      sleep: async (ms) => void waits.push(ms),
    }).run()
    expect(result.status).toBe('stopped')
    expect(waits).toEqual([])
    expect(await state(t.db)).toMatchObject({ is_crawling: false, stopped_reason: 'fail-stop' })
  })

  test('an event the release does not know is a fail-stop at once', async () => {
    const waits: number[] = []
    const source = new MemorySource(doc, [blk(1, T0, { txs: [tx([vev('fx_nope')])] })])
    const result = await makeApplier(t, source, { sleep: async (ms) => void waits.push(ms) }).run()
    expect(result.status).toBe('stopped')
    expect(result.error?.message).toBe('block 1: unknown event vs/fx_nope')
    expect(waits).toEqual([])
  })
})

describe('a status write that fails', () => {
  test('run() does not reject: the fail-stop is written when the write works again', async () => {
    await t.db.raw('create sequence fail_first_write')
    await t.db.raw(`
      create function refuse_first_write() returns trigger language plpgsql as $$
      begin
        if nextval('fail_first_write') = 1 then raise exception 'write refused'; end if;
        return new;
      end $$`)
    await t.db.raw(
      `create trigger refuse_first_write before update on indexer_state
       for each row when (new.stopped_reason = 'fail-stop') execute function refuse_first_write()`
    )
    const waits: number[] = []
    const source = new MemorySource(doc, [blk(1, T0, { txs: [tx([vev('fx_nope')])] })])
    const result = await makeApplier(t, source, { sleep: async (ms) => void waits.push(ms) }).run()
    expect(result.status).toBe('stopped')
    expect(waits).toEqual([10_000])
    expect(await state(t.db)).toMatchObject({ is_running: true, is_crawling: false, stopped_reason: 'fail-stop' })
  })
})
