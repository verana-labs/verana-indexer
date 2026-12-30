import type { Knex } from 'knex'
import { type EcsEntry, syncEcsWhitelist } from '../../resolver/whitelist'
import { classifyBlock, hasStreamSource, streamRow, writeWork } from '../../resolver/work'
import { ActivityItemWriter, type ItemWriterOptions } from '../activity/item_writer'
import { splitBlockWithProposals } from '../batch/split'
import { type Codecs, createCodecs, decodeBlock } from '../decode'
import { HeightNotFound } from '../fetch/errors'
import { BlockGuard } from '../fetch/guard'
import { type PrefetchOptions, prefetchBlocks } from '../fetch/prefetch'
import type { BlockSource, RawBlock } from '../fetch/source'
import { historyCompleteAt } from '../genesis/kind'
import { loadGenesis, type ParsedGenesis, parseGenesis } from '../genesis/loader'
import { ContinuityError, continuityFailures, sameGenesis } from '../genesis/restart'
import { compareAll, seedAll, storeGenesisProposals } from '../genesis/seed'
import { resolveVprId, vprIdOfAppState } from '../genesis/vpr_id'
import { EntityMetricWriter } from '../metrics/metric_writer'
import { type Registry, topologicalOrder } from '../registry'
import { corporationOf } from '../store/policy_map'
import { VersionStore } from '../store/store'
import { type Batch, type BlockCtx, type DecodedBlock, type Logger, type Segment, type Trx } from '../types'
import { BlockRows, SkipCounter } from './buffers'
import { moduleOfEvent, VPR_MODULES, withModule } from './event_key'
import type { Phase2 } from './phase2'
import { ProposalCache } from './proposals'
import { TickSchedule } from './schedule'
import { blockTime, closeSegment, type IndexerState, insertSegment, readSegments, readState } from './state'
import {
  backoffMs,
  beat,
  fullMessage,
  isStorageFailure,
  isTransient,
  markNodeDown,
  markRunning,
  markShutdown,
  markStopped,
  noteNodeHeight,
  type PublicError,
  processedAt,
  runningStatus,
  toPublicError,
} from './status'

export interface ApplierOptions {
  db: Knex
  registry: Registry
  source: BlockSource
  // node of the earlier chain, to finish it before a restart
  previousSource?: BlockSource
  genesisFile?: string
  commitBlocks?: number
  commitMs?: number
  partitionStep?: number
  prefetch?: Partial<Omit<PrefetchOptions, 'guard'>>
  blockIntervalMs?: number
  // keep waiting for new blocks at the tip
  follow?: boolean
  log?: Logger
  codecs?: Codecs
  decode?: (raw: RawBlock, chainId: string) => DecodedBlock
  items?: ItemWriterOptions
  // phase 2 of a block with resolver work
  phase2?: Phase2
  // write the resolver work the events of each block ask for (needs phase2 to run it)
  resolverWork?: boolean
  // WL-ECS list in the configuration; a different one opens a new version at the next block
  ecsWhitelist?: readonly EcsEntry[]
  sleep?: (ms: number) => Promise<void>
  now?: () => number
  // called after a commit that moved processed_height
  onProcessed?: (height: number) => void
}

export interface RunResult {
  status: 'done' | 'stopped' | 'aborted'
  error: PublicError | null
  processedHeight: number
  blocks: number
  commits: number
  elapsedMs: number
}

interface Pending {
  genesis: ParsedGenesis
  vprId: string
  previous: Segment | null
}

interface Run {
  trx: Trx
  startedAt: number
  blocks: number
  segment: Segment | null
  newSegment: Segment | null
  lastHeight: number
  lastTimeNs: bigint | null
  rows: BlockRows
  skips: SkipCounter
  scheduled: boolean
  resolverWork: boolean
  bootstrapped: boolean
  // blocks whose only resolver work is recording their envelopes, done by the commit of the batch
  streams: number[]
}

export class BlockError extends Error {
  constructor(
    readonly height: number,
    cause: unknown
  ) {
    super(`block ${height}: ${cause instanceof Error ? cause.message : String(cause)}`)
    this.name = 'BlockError'
    this.cause = cause
  }
}

const noLog: Logger = { debug() {}, info() {}, warn() {}, error() {} }
// phase 2 evaluates credentials between its statements, which can take longer than a transaction may be idle
const NO_IDLE_LIMIT = 'SET LOCAL idle_in_transaction_session_timeout = 0'
const defaultSleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

export class Applier {
  private readonly db: Knex
  private readonly registry: Registry
  private readonly log: Logger
  private readonly store = new VersionStore()
  private readonly items: ActivityItemWriter
  private readonly metrics = new EntityMetricWriter()
  private readonly cache = new ProposalCache()
  private readonly schedule: TickSchedule
  private readonly commitBlocks: number
  private readonly commitMs: number
  private readonly step: number
  private readonly follow: boolean
  private readonly blockIntervalMs: number
  private readonly sleep: (ms: number) => Promise<void>
  private readonly now: () => number
  private readonly decodeFn: (raw: RawBlock, chainId: string) => DecodedBlock
  private readonly hooks: Registry['modules']

  private state: IndexerState = {
    chainAppliedHeight: 0,
    processedHeight: 0,
    processedTimeNs: null,
    historyComplete: false,
    vprId: null,
    partitionStep: null,
  }
  private segments: Segment[] = []
  private current: Segment | null = null
  private pending: Pending | null = null
  private aborted = false
  private attempt = 0
  private blocksApplied = 0
  private commits = 0
  // node latest height of the range being synced: blocks within one of it are at the tip
  private tipHeight = Number.POSITIVE_INFINITY
  // inside the sync pass of the cycle, where the loop reads the node only once per pass
  private syncing = false
  private reading = false
  private writingBeat = false
  // the start bootstrap has run: every block fetches at its triggers from then on
  private bootstrapped = false
  private materialStored = false
  private firstHeight: number | null = null

  constructor(private readonly opts: ApplierOptions) {
    this.db = opts.db
    this.registry = opts.registry
    this.log = opts.log ?? noLog
    this.items = new ActivityItemWriter({ corporationOf, ...opts.items })
    this.schedule = new TickSchedule(opts.registry.modules.flatMap((m) => m.ticks))
    this.commitBlocks = opts.commitBlocks ?? 500
    this.commitMs = opts.commitMs ?? 2000
    this.step = opts.partitionStep ?? 1_000_000
    this.follow = opts.follow ?? false
    this.blockIntervalMs = opts.blockIntervalMs ?? 1000
    this.sleep = opts.sleep ?? defaultSleep
    this.now = opts.now ?? Date.now
    let codecs: Codecs | null = opts.codecs ?? null
    this.decodeFn =
      opts.decode ??
      ((raw, chainId) => {
        codecs ??= createCodecs()
        return decodeBlock(raw, chainId, codecs)
      })
    this.hooks = topologicalOrder(opts.registry.modules).filter((m) => m.onRestart)
  }

  stop(): void {
    this.aborted = true
  }

  // Runs until the tip (follow = false), until stopped, or until a permanent error
  async run(): Promise<RunResult> {
    const startedAt = this.now()
    await markRunning(this.db, new Date(startedAt))
    const timer = setInterval(() => {
      this.heartbeat().catch(() => undefined)
    }, this.blockIntervalMs)
    timer.unref()
    try {
      return await this.loop(startedAt)
    } finally {
      clearInterval(timer)
    }
  }

  // During a sync pass the loop does not read the node, so the beat carries a fresh height; one read at a time
  private async heartbeat(): Promise<void> {
    if (this.syncing && !this.reading) {
      this.reading = true
      try {
        const latest = await this.opts.source.latestHeight()
        if (this.syncing) return await this.writeBeat(() => noteNodeHeight(this.db, latest, new Date(this.now())))
      } catch {
        // a failed read leaves the stored height to the loop
      } finally {
        this.reading = false
      }
    }
    await this.writeBeat(() => beat(this.db, new Date(this.now())))
  }

  // One at a time: a beat that waits for the row holds a connection
  private async writeBeat(write: () => Promise<void>): Promise<void> {
    if (this.writingBeat) return
    this.writingBeat = true
    try {
      await write()
    } finally {
      this.writingBeat = false
    }
  }

  private async loop(startedAt: number): Promise<RunResult> {
    const result = async (status: RunResult['status'], error: PublicError | null): Promise<RunResult> => {
      if (status === 'aborted') await markShutdown(this.db).catch(() => undefined)
      return {
        status,
        error,
        processedHeight: this.state.processedHeight,
        blocks: this.blocksApplied,
        commits: this.commits,
        elapsedMs: this.now() - startedAt,
      }
    }
    for (;;) {
      try {
        await this.cycle()
        return await result(this.aborted ? 'aborted' : 'done', null)
      } catch (error) {
        if (this.aborted) return await result('aborted', null)
        if (isTransient(error)) {
          const wait = backoffMs(this.attempt++)
          this.log.warn('node read failed, retrying', { wait_ms: wait, error: fullMessage(error) })
          await this.write(markNodeDown(this.db, error))
          await this.sleep(wait)
          continue
        }
        if (isStorageFailure(error)) {
          const wait = backoffMs(this.attempt++)
          this.log.warn('storage failed, retrying', { wait_ms: wait, error: fullMessage(error) })
          await this.write(markStopped(this.db, 'waiting for the database', error))
          await this.sleep(wait)
          continue
        }
        const reason = error instanceof ContinuityError ? 'genesis does not continue the indexed chain' : 'fail-stop'
        this.log.error('fail-stop', { error: fullMessage(error) })
        // a stop that is not recorded is tried again, it replays into the same stop
        if (!(await this.write(markStopped(this.db, reason, error)))) {
          await this.sleep(backoffMs(this.attempt++))
          continue
        }
        return await result('stopped', toPublicError(error))
      }
    }
  }

  // The database that a status write needs may be the one that failed: the loop goes on without it
  private async write(pending: Promise<void>): Promise<boolean> {
    try {
      await pending
      return true
    } catch (error) {
      this.log.warn('status write failed', { error: fullMessage(error) })
      return false
    }
  }

  private async cycle(): Promise<void> {
    await this.refresh()
    await this.recoverPhase2()
    if (await this.continues()) {
      this.pending = null
    } else {
      await this.plan(parseGenesis(await loadGenesis(this.opts.source, this.opts.genesisFile)))
    }
    if (this.opts.ecsWhitelist) await syncEcsWhitelist(this.db, this.opts.ecsWhitelist, this.nextHeight())
    for (;;) {
      if (this.aborted) return
      const next = this.nextHeight()
      const latest = await this.opts.source.latestHeight()
      await noteNodeHeight(this.db, latest, new Date(this.now()))
      if (next > latest) {
        if (!this.follow) return
        await this.sleep(this.blockIntervalMs)
        continue
      }
      this.tipHeight = latest
      this.syncing = true
      try {
        await this.syncRange(this.opts.source, next, latest)
      } finally {
        this.syncing = false
      }
      this.tipHeight = Number.POSITIVE_INFINITY
    }
  }

  // A source of blocks that follow the indexed chain (a recording with no genesis) continues the current segment
  private async continues(): Promise<boolean> {
    const continuation = (await this.opts.source.continuation?.()) ?? null
    if (continuation === null) return false
    if (this.current === null) throw new Error('a continuation needs an indexed prefix and the index is empty')
    if (continuation.chainId !== this.current.chainId) {
      throw new Error(`the continuation is of chain ${continuation.chainId}, the index follows ${this.current.chainId}`)
    }
    if (this.state.processedHeight < continuation.afterHeight) {
      throw new Error(
        `the continuation follows block ${continuation.afterHeight}, the index is at ${this.state.processedHeight}`
      )
    }
    return true
  }

  private async refresh(): Promise<void> {
    this.state = await readState(this.db)
    if (this.state.partitionStep !== null && this.state.partitionStep !== this.step) {
      throw new Error(
        `partition step ${this.step} differs from the ${this.state.partitionStep} the tables were laid out with`
      )
    }
    this.segments = await readSegments(this.db)
    this.current = this.segments[this.segments.length - 1] ?? null
  }

  private nextHeight(): number {
    const start = this.pending ? this.pending.genesis.initialHeight : (this.current?.initialHeight ?? 1)
    return Math.max(this.state.processedHeight + 1, start)
  }

  // A block whose phase 1 committed and whose phase 2 did not
  private async recoverPhase2(): Promise<void> {
    const { chainAppliedHeight: applied, processedHeight } = this.state
    if (applied <= processedHeight) return
    const time = await blockTime(this.db, applied)
    if (time === null) throw new Error(`block ${applied} is applied but has no stored time`)
    const started = await this.db('resolver_work')
      .where({ height: String(applied), kind: 'BOOTSTRAP' })
      .first('id')
    await this.finishPhase2(applied, time)
    if (started !== undefined) this.bootstrapped = true
  }

  private async finishPhase2(height: number, timeNs: bigint): Promise<void> {
    const phase2 = this.opts.phase2
    const prepared = phase2 ? await phase2.prepare(height) : undefined
    const trx = await this.begin()
    try {
      await trx.raw(NO_IDLE_LIMIT)
      await phase2?.commit(trx, height, prepared)
      await trx('indexer_state')
        .where('id', 1)
        .update({
          processed_height: String(height),
          processed_time_ns: timeNs.toString(),
          processed_at_ns: processedAt(this.now()),
        })
      await trx.commit()
      await trx.executionPromise
    } catch (error) {
      await trx.rollback().catch(() => undefined)
      throw error
    }
    this.state = { ...this.state, processedHeight: height, processedTimeNs: timeNs }
    this.announce(height)
  }

  private announce(height: number): void {
    try {
      this.opts.onProcessed?.(height)
    } catch (error) {
      this.log.warn('onProcessed failed', { error: error instanceof Error ? error.message : String(error) })
    }
  }

  // What the node's genesis means for the indexed chain: the first segment, a continuation, or a restart
  private async plan(genesis: ParsedGenesis): Promise<void> {
    this.pending = null
    const current = this.current
    if (current === null) {
      const vprId = resolveVprId(genesis.appState, genesis.chainId)
      this.pending = { genesis, vprId, previous: null }
      return
    }
    if (sameGenesis(current, genesis)) return
    if (this.segments.some((s) => sameGenesis(s, genesis))) {
      throw new ContinuityError(['the node serves the genesis of an earlier segment'])
    }
    // an export carries vpr_id: without it the genesis does not continue the indexed VPR
    const vprId = vprIdOfAppState(genesis.appState) ?? ''

    // the earlier chain is finished up to its last block, else the index is separate
    if (this.opts.previousSource && this.state.processedHeight < genesis.initialHeight - 1) {
      try {
        await this.syncRange(this.opts.previousSource, this.state.processedHeight + 1, genesis.initialHeight - 1)
      } catch (error) {
        if (!(error instanceof HeightNotFound)) throw error
        this.log.warn('the earlier chain cannot be finished', { height: error.height })
      }
    }
    const failed = continuityFailures({
      lastHeight: this.state.processedHeight,
      lastTimeNs: this.state.processedTimeNs,
      initialHeight: genesis.initialHeight,
      genesisTimeNs: genesis.genesisTimeNs,
      vprId,
      storedVprId: this.state.vprId,
    })
    if (failed.length > 0) throw new ContinuityError(failed)
    this.pending = { genesis, vprId, previous: current }
  }

  private async syncRange(source: BlockSource, from: number, to: number): Promise<void> {
    const startsSegment = this.pending !== null && from === this.pending.genesis.initialHeight
    const chainId = startsSegment ? (this.pending as Pending).genesis.chainId : (this.current as Segment).chainId
    const guard = new BlockGuard(chainId, from)
    const it = prefetchBlocks(source, from, to, { ...this.opts.prefetch, guard })[Symbol.asyncIterator]()
    let run: Run | null = null
    let waiting: Promise<IteratorResult<RawBlock>> | null = null
    try {
      for (;;) {
        if (this.aborted) break
        waiting ??= it.next()
        let result: IteratorResult<RawBlock>
        if (run !== null && run.blocks > 0) {
          const left = Math.max(0, this.commitMs - (this.now() - run.startedAt))
          let timer: ReturnType<typeof setTimeout> | undefined
          const timeout = new Promise<'timeout'>((resolve) => {
            timer = setTimeout(() => resolve('timeout'), left)
          })
          let raced: IteratorResult<RawBlock> | 'timeout'
          try {
            raced = await Promise.race([waiting, timeout])
          } catch (error) {
            clearTimeout(timer)
            waiting = null
            await this.commit(run)
            run = null
            throw error
          }
          clearTimeout(timer)
          if (raced === 'timeout') {
            await this.commit(run)
            run = null
            continue
          }
          result = raced
        } else {
          result = await waiting
        }
        waiting = null
        if (result.done) break

        run ??= await this.open()
        await this.applyBlock(run, result.value)
        if (run.resolverWork || run.blocks >= this.commitBlocks || this.now() - run.startedAt >= this.commitMs) {
          await this.commit(run)
          run = null
        }
      }
      if (run !== null) {
        await this.commit(run)
        run = null
      }
    } catch (error) {
      if (run !== null) {
        await this.rollback(run)
        if (error instanceof BlockError && !isTransient(error) && !isStorageFailure(error)) {
          await this.commitBefore(source, run)
        }
      }
      throw error
    } finally {
      await it.return?.(undefined)
    }
  }

  // The blocks of a run before the one that failed are applied again and committed; a failure here leaves the run rolled back
  private async commitBefore(source: BlockSource, failed: Run): Promise<void> {
    if (failed.blocks === 0) return
    this.blocksApplied -= failed.blocks
    let run: Run | null = null
    try {
      run = await this.open()
      for await (const raw of source.blocks(failed.lastHeight - failed.blocks + 1, failed.lastHeight)) {
        await this.applyBlock(run, raw)
      }
      await this.commit(run)
    } catch (error) {
      this.log.warn('the blocks before the failed one were not committed', { error: fullMessage(error) })
      if (run !== null) await this.rollback(run)
    }
  }

  // knex hands back a finished transaction when BEGIN fails, and reports a failed COMMIT on executionPromise only
  private async begin(): Promise<Trx> {
    const trx = await this.db.transaction()
    if (trx.isCompleted()) await trx.executionPromise
    return trx
  }

  private async open(): Promise<Run> {
    const trx = await this.begin()
    return {
      trx,
      startedAt: this.now(),
      blocks: 0,
      segment: this.current,
      newSegment: null,
      lastHeight: this.state.processedHeight,
      lastTimeNs: this.state.processedTimeNs,
      rows: new BlockRows(),
      skips: new SkipCounter(),
      scheduled: false,
      resolverWork: false,
      bootstrapped: false,
      streams: [],
    }
  }

  private async rollback(run: Run): Promise<void> {
    await run.trx.rollback().catch(() => undefined)
    this.store.reset()
    this.items.reset()
    this.metrics.reset()
    this.cache.clear()
    this.schedule.invalidate()
  }

  private async commit(run: Run): Promise<void> {
    const height = run.lastHeight
    const timeNs = run.lastTimeNs as bigint
    try {
      await run.rows.flush(run.trx, this.step)
      await run.skips.flush(run.trx)
      if (run.streams.length > 0) {
        await run.trx.raw(NO_IDLE_LIMIT)
        await this.opts.phase2?.recordStream?.(run.trx, run.streams)
      }
      const first = this.pending?.previous === null ? run.newSegment : null
      // after the genesis and the stream, so that the heartbeat does not wait for this row meanwhile
      await run
        .trx('indexer_state')
        .where('id', 1)
        .update({
          chain_applied_height: String(height),
          ...(run.resolverWork
            ? {}
            : {
                processed_height: String(height),
                processed_time_ns: timeNs.toString(),
                processed_at_ns: processedAt(this.now()),
              }),
          ...(first ? { vpr_id: first.vprId, history_complete: historyCompleteAt(first.kind) } : {}),
          heartbeat_at_ns: processedAt(this.now()),
          ...runningStatus,
        })
      await run.trx.commit()
      await run.trx.executionPromise
    } catch (error) {
      await this.rollback(run)
      throw error
    }
    this.commits++
    this.attempt = 0
    if (run.bootstrapped) this.bootstrapped = true
    const priorProcessed = this.state.processedHeight
    this.state = {
      ...this.state,
      chainAppliedHeight: height,
      ...(run.resolverWork ? {} : { processedHeight: height, processedTimeNs: timeNs }),
    }
    if (run.newSegment) {
      const created = run.newSegment
      if (this.pending?.previous) this.segments[this.segments.length - 1].lastHeight = priorProcessed
      this.segments.push(created)
      this.current = created
      if (this.pending?.previous === null) {
        this.state = { ...this.state, vprId: created.vprId, historyComplete: historyCompleteAt(created.kind) }
      }
      this.pending = null
    }
    if (run.resolverWork) await this.finishPhase2(height, timeNs)
    else this.announce(height)
  }

  private blockCtx(run: Run, block: DecodedBlock): BlockCtx {
    return {
      trx: run.trx,
      block,
      proposals: this.cache.lookup,
      store: this.store,
      items: this.items,
      metrics: this.metrics,
      log: this.log,
      scheduleAt: () => {
        run.scheduled = true
      },
    }
  }

  private async applyBlock(run: Run, raw: RawBlock): Promise<void> {
    const starts = this.pending !== null && run.newSegment === null && raw.height === this.pending.genesis.initialHeight
    const chainId = starts ? (this.pending as Pending).genesis.chainId : (run.segment as Segment).chainId
    try {
      const block = this.decodeFn(raw, chainId)
      const ctx = this.blockCtx(run, block)
      let afterNs = run.lastTimeNs
      let touched = false
      if (starts) {
        const pending = this.pending as Pending
        await this.startSegment(run, ctx, pending)
        afterNs = pending.previous === null ? pending.genesis.genesisTimeNs : run.lastTimeNs
        touched = true
      }
      if (afterNs === null) throw new Error('no previous block time for the trigger window')
      this.firstHeight ??= block.height
      if (block.timeNs < afterNs) throw new Error(`block time ${block.timeNs} is before the previous time ${afterNs}`)

      await this.cache.load(run.trx, block)
      const split = splitBlockWithProposals(block, this.cache.lookup)
      await this.cache.save(run.trx, block.height, split.proposals)

      const handled = await this.dispatch(run, ctx, split.batches)
      if (handled > 0) touched = true
      if (await this.tick(run, ctx, afterNs)) touched = true

      if (this.opts.resolverWork && (await this.classify(run, block))) run.resolverWork = true
      await this.items.flush(run.trx)
      await this.metrics.flush(run.trx, block.height, block.timeNs)
      run.rows.add(block, (run.segment as Segment).seq, this.step)
      run.lastHeight = block.height
      run.lastTimeNs = block.timeNs
      run.blocks++
      this.blocksApplied++
      if (touched && (await run.trx('resolver_work').where('done', false).first('id'))) run.resolverWork = true
    } catch (error) {
      throw error instanceof BlockError ? error : new BlockError(raw.height, error)
    }
  }

  // The resolver work of the block's events, written inside the block's transaction; true when phase 2 has work
  private async classify(run: Run, block: DecodedBlock): Promise<boolean> {
    const items = this.items.pending()
    const atTip = this.bootstrapped || run.bootstrapped || block.height >= this.tipHeight - 1
    const bootstrap = !this.bootstrapped && !run.bootstrapped && block.height >= this.tipHeight - 1
    if (items.length === 0 && !bootstrap) return false
    const replayed = this.firstHeight !== null && block.height > this.firstHeight
    const rows = await classifyBlock(run.trx, {
      height: block.height,
      items,
      fetch: atTip,
      bootstrap,
      replayed,
    })
    const source = hasStreamSource(items)
    if (rows.length === 0 && !source) return false
    // a replay with no stored material has nothing for phase 2 to do, but the envelopes of the block are still recorded
    const live = atTip || (await this.hasMaterial(run.trx))
    await writeWork(run.trx, rows, !live)
    if (bootstrap) run.bootstrapped = true
    if (live && rows.length > 0) return true
    if (source) {
      await writeWork(run.trx, [streamRow(block.height, atTip)], true)
      run.streams.push(block.height)
    }
    return false
  }

  private async hasMaterial(trx: Trx): Promise<boolean> {
    if (!this.materialStored) this.materialStored = (await trx('resolver_artifact').first('id')) !== undefined
    return this.materialStored
  }

  // Seeds a first genesis, or compares an exported one with the state after the last block of the earlier chain
  private async startSegment(run: Run, ctx: BlockCtx, pending: Pending): Promise<void> {
    const { genesis, previous } = pending
    const segment: Segment = {
      seq: (this.segments[this.segments.length - 1]?.seq ?? 0) + 1,
      chainId: genesis.chainId,
      kind: genesis.kind,
      initialHeight: genesis.initialHeight,
      genesisTimeNs: genesis.genesisTimeNs,
      genesisHash: genesis.hash,
      lastHeight: null,
      vprId: pending.vprId,
    }
    if (previous) await closeSegment(run.trx, previous.seq, this.state.processedHeight)
    await insertSegment(run.trx, segment)
    const env = {
      registry: this.registry,
      ctx,
      genesis: {
        chainId: genesis.chainId,
        initialHeight: genesis.initialHeight,
        genesisTimeNs: genesis.genesisTimeNs,
        kind: genesis.kind,
        vprId: pending.vprId,
      },
      appState: genesis.appState,
    }
    if (previous === null) await seedAll(env)
    else await compareAll(env)
    await storeGenesisProposals(run.trx, genesis.appState, genesis.initialHeight)
    if (previous !== null)
      for (const mod of this.hooks) await (mod.onRestart as NonNullable<typeof mod.onRestart>)(ctx, segment)
    run.segment = segment
    run.newSegment = segment
    this.schedule.invalidate()
  }

  // Handlers in batch order; events no module consumes are counted
  private async dispatch(
    run: Run,
    ctx: BlockCtx,
    batches: Awaited<ReturnType<typeof splitBlockWithProposals>>['batches']
  ): Promise<number> {
    const height = ctx.block.height
    let handled = 0
    for (const batch of batches) {
      for (const raw of batch.events) {
        const module = moduleOfEvent(raw)
        const key = `${module}/${raw.type}`
        const handler = this.registry.handler(key)
        if (handler) {
          handled++
          await handler({ ...ctx, batch, event: withModule(raw) })
        } else if (this.registry.skips.has(key)) {
          run.skips.add(module, raw.type, 'LISTED', height)
        } else if (VPR_MODULES.has(module)) {
          throw new Error(`unknown event ${key}`)
        } else {
          run.skips.add(module, raw.type, 'OTHER', height)
        }
      }
      handled += await this.hook(ctx, batch)
    }
    return handled
  }

  // The hook of the batch's message, for messages that emit no event
  private async hook(ctx: BlockCtx, batch: Batch): Promise<number> {
    if (batch.ante || batch.failed || !batch.msg) return 0
    const hook = this.registry.msgHooks.get(batch.msg.typeUrl)
    if (!hook) return 0
    await hook({ ...ctx, batch, msg: batch.msg, event: null })
    return 1
  }

  // Expiry sources first, then the others; a source runs when the block time reaches its next due time
  private async tick(run: Run, ctx: BlockCtx, afterNs: bigint): Promise<boolean> {
    if (this.schedule.size === 0) return false
    if (!this.schedule.isLoaded() || run.scheduled) {
      await this.schedule.reload(run.trx)
      run.scheduled = false
    }
    const due = this.schedule.dueAt(ctx.block.timeNs)
    if (due.length === 0) return false
    for (const source of due) await source.run(ctx, ctx.block.height, ctx.block.timeNs, afterNs)
    await this.schedule.reload(run.trx)
    run.scheduled = false
    return true
  }
}
