import { buildCorsSettings, type CorsSettings } from '../services/api/cors_settings'

export interface ApiConfig {
  // expected block interval: announced to clients, who take twice it as the liveness timeout, and the base of the
  // heartbeat age limit
  blockIntervalMs: number
  // how often the API looks for a new block when no event tells it, and the wait of the subscription retries
  pollIntervalMs: number
  // per-request deadline: past it the answer is 503, never a partial page
  requestTimeoutMs: number
  retryAfterSeconds: number
  // longer query strings are 400
  maxQueryBytes: number
  // a POST body larger than this is 413
  maxBodyBytes: number
  // a GET carries no body; one larger than this is 413
  maxGetBodyBytes: number
  // age limit of the cached indexer state
  stateCacheMs: number
  // connections of the read pool
  readPoolMax: number
  // served as app_version; the package version when not set
  appVersion?: string
  cors: CorsSettings | undefined
  ws: WsConfig
}

export interface WsConfig {
  // a frame larger than this closes the connection with 1009
  maxMessageBytes: number
  // a socket whose send buffer stays above this for the window is closed with 1011
  maxBufferedBytes: number
  backpressureWindowMs: number
  // new peers over the limit are closed with 1013
  maxConnections: number
  pingIntervalMs: number
  // no accepted subscribe within it closes with 1008
  subscribeTimeoutMs: number
  // a close that the peer does not answer is cut after it
  closeGraceMs: number
}

// A request holds one connection for its whole transaction, so one per request in flight at 32 clients
export const DEFAULT_READ_POOL_MAX = 32

const int = (value: string | undefined, fallback: number): number => {
  const n = Number(value)
  return value !== undefined && value !== '' && Number.isInteger(n) && n > 0 ? n : fallback
}

export function apiConfig(env: NodeJS.ProcessEnv = process.env, over: Partial<ApiConfig> = {}): ApiConfig {
  return {
    blockIntervalMs: int(env.BLOCK_INTERVAL_MS, 6000),
    pollIntervalMs: int(env.NODE_POLL_INTERVAL_MS, 1000),
    requestTimeoutMs: int(env.API_REQUEST_TIMEOUT_MS, 10_000),
    retryAfterSeconds: int(env.API_RETRY_AFTER_SECONDS, 5),
    maxQueryBytes: 16 * 1024,
    maxBodyBytes: int(env.API_MAX_BODY_BYTES, 8 * 1024 * 1024),
    maxGetBodyBytes: 64 * 1024,
    stateCacheMs: 1000,
    readPoolMax: int(env.API_READ_POOL_MAX, DEFAULT_READ_POOL_MAX),
    cors: buildCorsSettings(env),
    ws: {
      maxMessageBytes: int(env.WS_MAX_MESSAGE_BYTES, 8 * 1024 * 1024),
      maxBufferedBytes: int(env.WS_MAX_BUFFERED_BYTES, 8 * 1024 * 1024),
      backpressureWindowMs: int(env.WS_BACKPRESSURE_WINDOW_MS, 10_000),
      maxConnections: int(env.WS_MAX_CONNECTIONS, 10_000),
      pingIntervalMs: 30_000,
      subscribeTimeoutMs: 30_000,
      closeGraceMs: 5000,
    },
    ...over,
  }
}
