import { isCancelledQuery, isStorageError } from '../../api/framework/errors'
import { cleanText, jsonText } from '../encode/sanitize'
import { HeightNotFound, RpcError, resultsPending } from '../fetch/errors'
import type { Db } from '../types'

export const SERVICE = 'apply'

export interface PublicError {
  message: string
  timestamp: string
  service: string
}

const MAX_MESSAGE = 240
const TRANSIENT_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EPIPE',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
])

const SQL_TEXT = /\b(?:insert\s+into|update\s+\S+\s+set|delete\s+from|select\s.+\sfrom|with\s+\S+\s+as\s*\()/i

// Postgres and knex errors carry SQL text and parameters; only the SQLSTATE is public
function databaseError(error: unknown): string | null {
  const e = error as { code?: unknown; severity?: unknown; routine?: unknown; message?: unknown } | null
  const sqlState = typeof e?.code === 'string' && /^[0-9A-Z]{5}$/.test(e.code) ? e.code : null
  const fromDriver = sqlState !== null && (e?.severity !== undefined || e?.routine !== undefined)
  const fromText = typeof e?.message === 'string' && SQL_TEXT.test(e.message)
  if (!fromDriver && !fromText) return null
  return fromDriver ? `database error (${sqlState})` : 'database error'
}

// Everything the error says, for the log only
export const fullMessage = (error: unknown): string => (error instanceof Error ? error.message : String(error))

// Short message: first line, no stack, addresses and URLs replaced; database errors reduced to their code
export function publicMessage(error: unknown): string {
  const db = databaseError(error)
  if (db) return db
  const raw = error instanceof Error ? error.message : String(error)
  const line = raw.split('\n')[0]
  const cleaned = line
    .replace(/\b[a-z][a-z0-9+.-]*:\/\/[^\s)]+/gi, '[address]')
    .replace(/\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b/g, '[address]')
    .replace(/\b(?:[a-z0-9-]+\.)+[a-z]{2,}(?::\d+)\b/gi, '[address]')
    .replace(/\[::1?\](?::\d+)?/g, '[address]')
    .replace(/\blocalhost(?::\d+)?\b/gi, '[address]')
  return cleaned.length > MAX_MESSAGE ? `${cleaned.slice(0, MAX_MESSAGE - 3)}...` : cleaned
}

export const toPublicError = (error: unknown, now: Date = new Date()): PublicError => ({
  message: publicMessage(error),
  timestamp: now.toISOString(),
  service: SERVICE,
})

const codeOf = (error: unknown): string | undefined => {
  const e = error as { code?: unknown; cause?: { code?: unknown } } | null
  const code = e?.code ?? e?.cause?.code
  return typeof code === 'string' ? code : undefined
}

// Network, 5xx and timeout failures of the node read; everything else is permanent
export function isTransient(error: unknown): boolean {
  if (error instanceof HeightNotFound) return error.reason === 'ahead' || resultsPending(error)
  if (error instanceof RpcError) return error.transient
  const code = codeOf(error)
  if (code && TRANSIENT_CODES.has(code)) return true
  if (error instanceof Error) {
    if (error.name === 'AbortError' || error.name === 'TimeoutError') return true
    if (error instanceof TypeError && /fetch failed/i.test(error.message)) return true
    if (/\bHTTP 5\d\d\b/.test(error.message)) return true
  }
  return false
}

// The database could not be reached or dropped the connection; a statement its own timeout cancelled is not that
export const isStorageFailure = (error: unknown): boolean => isStorageError(error) && !isCancelledQuery(error)

export const BACKOFF_START_MS = 10_000
export const BACKOFF_MAX_MS = 300_000
export const BACKOFF_FACTOR = 1.5

// 10 s, then x1.5 per attempt, at most 300 s
export const backoffMs = (attempt: number): number =>
  Math.min(BACKOFF_MAX_MS, Math.round(BACKOFF_START_MS * BACKOFF_FACTOR ** attempt))

const nowNs = (now: Date): string => (BigInt(now.getTime()) * BigInt(1_000_000)).toString()

// Status columns written in the commit of a run
export const runningStatus = {
  is_running: true,
  is_crawling: true,
  stopped_at: null,
  stopped_reason: null,
}

export async function markRunning(db: Db, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update({ ...runningStatus, heartbeat_at_ns: nowNs(now) })
}

// Sign of life, written between commits and while the applier waits for the node
export async function beat(db: Db, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update({ heartbeat_at_ns: nowNs(now) })
}

// The node's latest height as just read, with the sign of life
export async function noteNodeHeight(db: Db, height: number, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update({ node_latest_height: String(height), heartbeat_at_ns: nowNs(now) })
}

const stoppedColumns = (reason: string, error: unknown, now: Date) => ({
  is_running: true,
  is_crawling: false,
  stopped_at: nowNs(now),
  stopped_reason: cleanText(reason.length > MAX_MESSAGE ? reason.slice(0, MAX_MESSAGE) : reason),
  last_error: jsonText(toPublicError(error, now)),
})

// Crawling stopped, the process still answers
export async function markStopped(db: Db, reason: string, error: unknown, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update(stoppedColumns(reason, error, now))
}

// Crawling stopped because the node could not be read: its height is no longer known
export async function markNodeDown(db: Db, error: unknown, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update({ ...stoppedColumns('waiting for the node', error, now), node_latest_height: null })
}

export async function markShutdown(db: Db, now = new Date()): Promise<void> {
  await db('indexer_state')
    .where('id', 1)
    .update({ is_running: false, is_crawling: false, stopped_at: nowNs(now), stopped_reason: 'shutdown' })
}

// Wall-clock commit time of the last processed block, written with processed_height
export const processedAt = (nowMs: number): string => nowNs(new Date(nowMs))
