import { encodeTimeNs } from '../../core/encode'
import { type Db, type GenesisKind, type Segment, toNs, toRowNumber } from '../../core/types'
import { ApiError, shortText, toApiError, unavailable } from './errors'

export interface PublicLastError {
  message: string
  timestamp: string
  service: string
}

// The indexer_state row and the segments, read as one snapshot
export interface ApiState {
  isRunning: boolean
  isCrawling: boolean
  chainAppliedHeight: number
  processedHeight: number
  processedTimeNs: bigint | null
  // wall-clock commit time of the last processed block
  processedAtNs: bigint | null
  // last sign of life of the applier
  heartbeatAtNs: bigint | null
  // latest height the applier's node reported at its last read, null when that read failed
  nodeLatestHeight: number | null
  historyComplete: boolean
  vprId: string | null
  stoppedAtNs: bigint | null
  stoppedReason: string | null
  lastError: PublicLastError | null
  materialFromHeight: number | null
  // oldest first
  segments: Segment[]
}

type Row = Record<string, unknown>

const stateSql = (timeout: boolean): string => `
SELECT ${timeout ? "set_config('statement_timeout', ?, true), " : ''}i.chain_applied_height, i.processed_height, i.processed_time_ns, i.processed_at_ns, i.heartbeat_at_ns, i.node_latest_height, i.history_complete,
  i.vpr_id, i.is_running, i.is_crawling, i.stopped_at, i.stopped_reason, i.last_error, i.material_from_height,
  COALESCE((
    SELECT json_agg(json_build_object(
      'seq', s.seq, 'chain_id', s.chain_id, 'kind', s.kind, 'initial_height', s.initial_height::text,
      'genesis_time_ns', s.genesis_time_ns::text, 'genesis_hash', s.genesis_hash,
      'last_height', s.last_height::text, 'vpr_id', s.vpr_id) ORDER BY s.seq)
    FROM segments s), '[]'::json) AS segments
FROM indexer_state i WHERE i.id = 1`

const orNull = <T>(value: unknown, map: (v: never) => T): T | null =>
  value === null || value === undefined ? null : map(value as never)

const toSegment = (row: Row): Segment => ({
  seq: Number(row.seq),
  chainId: row.chain_id as string,
  kind: row.kind as GenesisKind,
  initialHeight: toRowNumber(row.initial_height as string),
  genesisTimeNs: toNs(row.genesis_time_ns as string),
  genesisHash: (row.genesis_hash as string | null) ?? null,
  lastHeight: orNull(row.last_height, toRowNumber),
  vprId: (row.vpr_id as string | null) ?? null,
})

// `timeoutMs` sets the statement timeout of the rest of the transaction in the same statement
export async function readApiState(db: Db, timeoutMs?: number): Promise<ApiState> {
  const { rows } = (await (timeoutMs === undefined
    ? db.raw(stateSql(false))
    : db.raw(stateSql(true), [String(timeoutMs)]))) as { rows: Row[] }
  const row = rows[0]
  if (!row) throw new Error('indexer_state has no row')
  return {
    isRunning: row.is_running as boolean,
    isCrawling: row.is_crawling as boolean,
    chainAppliedHeight: toRowNumber(row.chain_applied_height as string),
    processedHeight: toRowNumber(row.processed_height as string),
    processedTimeNs: orNull(row.processed_time_ns, toNs),
    processedAtNs: orNull(row.processed_at_ns, toNs),
    heartbeatAtNs: orNull(row.heartbeat_at_ns, toNs),
    nodeLatestHeight: orNull(row.node_latest_height, toRowNumber),
    historyComplete: row.history_complete as boolean,
    vprId: (row.vpr_id as string | null) ?? null,
    stoppedAtNs: orNull(row.stopped_at, toNs),
    stoppedReason: (row.stopped_reason as string | null) ?? null,
    lastError: (row.last_error as PublicLastError | null) ?? null,
    materialFromHeight: orNull(row.material_from_height, toRowNumber),
    segments: (row.segments as Row[]).map(toSegment),
  }
}

export const NO_HEARTBEAT = 'no heartbeat'
const MIN_HEARTBEAT_WAIT_MS = 30_000

// What the heartbeat is judged by
export interface HeartbeatCheck {
  nowMs: number
  blockIntervalMs: number
}

// A crawling applier that has not beaten for max(3 block intervals, 30 s) is not crawling: killed, or cut off
export function withHeartbeat(state: ApiState, check: HeartbeatCheck): ApiState {
  if (!state.isCrawling || state.heartbeatAtNs === null) return state
  const limitMs = Math.max(3 * check.blockIntervalMs, MIN_HEARTBEAT_WAIT_MS)
  const ageMs = check.nowMs - Number(state.heartbeatAtNs / BigInt(1_000_000))
  if (ageMs <= limitMs) return state
  return { ...state, isCrawling: false, stoppedAtNs: state.heartbeatAtNs, stoppedReason: NO_HEARTBEAT }
}

// Any failure to read the state means the storage cannot answer
export async function readApiStateGuarded(
  db: Db,
  retryAfterSeconds: number,
  check?: () => HeartbeatCheck,
  timeoutMs?: number
): Promise<ApiState> {
  try {
    const state = await readApiState(db, timeoutMs)
    return check ? withHeartbeat(state, check()) : state
  } catch (error) {
    if (error instanceof ApiError) throw error
    const mapped = toApiError(error, retryAfterSeconds)
    throw mapped.status === 500 ? unavailable('storage is unavailable', retryAfterSeconds) : mapped
  }
}

export async function readProcessedHeight(db: Db): Promise<number> {
  const row = (await db('indexer_state').where('id', 1).first('processed_height')) as Row | undefined
  return row ? toRowNumber(row.processed_height as string) : 0
}

export const hasProcessedInitial = (state: ApiState): boolean =>
  state.segments.length > 0 && state.processedHeight >= state.segments[0].initialHeight

export interface GateOptions {
  // answers while the indexer is not running
  whenStopped: boolean
  retryAfterSeconds: number
}

// The 503 rules: not running, initial height not processed yet
export function gate(state: ApiState, options: GateOptions): void {
  if (!state.isRunning && !options.whenStopped)
    throw unavailable('the indexer is not running', options.retryAfterSeconds)
  if (!hasProcessedInitial(state)) {
    throw unavailable('the indexer has not processed the initial height yet', options.retryAfterSeconds)
  }
}

// State at most `ttlMs` old; a notification clears it
export class StateCache {
  private entry: { at: number; promise: Promise<ApiState> } | null = null
  private generation = 0
  private last: ApiState | null = null

  constructor(
    private readonly db: Db,
    private readonly clock: () => Date,
    private readonly ttlMs: number,
    private readonly retryAfterSeconds: number,
    private readonly blockIntervalMs = 1000
  ) {}

  get(): Promise<ApiState> {
    const now = this.clock().getTime()
    if (this.entry && now - this.entry.at < this.ttlMs && now >= this.entry.at) return this.entry.promise
    const generation = this.generation
    const promise = readApiStateGuarded(this.db, this.retryAfterSeconds, () => ({
      nowMs: this.clock().getTime(),
      blockIntervalMs: this.blockIntervalMs,
    }))
    const entry = { at: now, promise }
    if (generation === this.generation) this.entry = entry
    promise.then(
      (state) => {
        this.last = state
      },
      () => undefined
    )
    promise.catch(() => {
      if (this.entry === entry) this.entry = null
    })
    return promise
  }

  // the latest state read, for code that cannot wait
  peek(): ApiState | null {
    return this.last
  }

  invalidate(): void {
    this.generation++
    this.entry = null
  }
}

// Header values are one line of printable ASCII
const headerValue = (text: string): string => shortText(text).replace(/[^ -~]/g, '?')

// Status headers of every /v5 response: the v4 names and values, the stop headers only while it is stopped
export function statusHeaders(state: ApiState): Record<string, string> {
  const headers: Record<string, string> = {
    'X-Indexer-Status': state.isRunning ? 'running' : 'stopped',
    'X-Crawling-Status': state.isCrawling ? 'active' : 'stopped',
  }
  if (state.stoppedReason) headers['X-Crawling-Reason'] = headerValue(state.stoppedReason)
  if (!state.isCrawling && state.lastError?.message) headers['X-Crawling-Error'] = headerValue(state.lastError.message)
  if (state.stoppedAtNs !== null) headers['X-Crawling-Stopped-At'] = encodeTimeNs(state.stoppedAtNs, 'sub')
  return headers
}
