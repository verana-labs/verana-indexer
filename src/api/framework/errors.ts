import { STATUS_CODES } from 'node:http'

const MAX_DETAIL = 240

export interface Problem {
  type: 'about:blank'
  title: string
  status: number
  detail: string
}

// One line, no control characters, bounded
export function shortText(text: string, max = MAX_DETAIL): string {
  const flat = text.replace(/\p{Cc}+/gu, ' ').trim()
  return flat.length > max ? `${flat.slice(0, max - 3)}...` : flat
}

// A user value echoed in a message
export const quote = (value: string): string => JSON.stringify(shortText(value, 48))

export class ApiError extends Error {
  constructor(
    readonly status: number,
    detail: string,
    readonly retryAfterSeconds: number | null = null,
    readonly headers: Record<string, string> = {}
  ) {
    super(shortText(detail))
    this.name = 'ApiError'
  }

  get detail(): string {
    return this.message
  }
}

export const badRequest = (detail: string): ApiError => new ApiError(400, detail)
export const notFound = (detail: string): ApiError => new ApiError(404, detail)
export const unavailable = (detail: string, retryAfterSeconds: number): ApiError =>
  new ApiError(503, detail, retryAfterSeconds)
export const methodNotAllowed = (allow: string): ApiError =>
  new ApiError(405, 'method not allowed', null, { Allow: allow })
export const payloadTooLarge = (): ApiError =>
  new ApiError(413, 'request body is too large', null, { Connection: 'close' })

export const problemOf = (status: number, detail: string): Problem => ({
  type: 'about:blank',
  title: STATUS_CODES[status] ?? 'Error',
  status,
  detail: shortText(detail),
})

// Raised when a request runs past its deadline
export class DeadlineError extends ApiError {
  constructor(retryAfterSeconds: number) {
    super(503, 'the request did not finish in time', retryAfterSeconds)
    this.name = 'DeadlineError'
  }
}

const NETWORK_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EAI_AGAIN',
  'ECONNABORTED',
])
// connection, resources, operator intervention (incl. cancelled statement), system, rolled back, invalid transaction
const SQLSTATE_CLASSES = new Set(['08', '53', '57', '58', '40', '25'])
const STORAGE_MESSAGES =
  /Timeout acquiring a connection|Connection terminated|timeout exceeded when trying to connect|connection error|terminating connection|Pool is (?:destroyed|closed)/i
const QUERY_CANCELLED = '57014'

const codeOf = (error: unknown): string | undefined => {
  const e = error as { code?: unknown; cause?: { code?: unknown } } | null
  const code = e?.code ?? e?.cause?.code
  return typeof code === 'string' ? code : undefined
}

export function isStorageError(error: unknown): boolean {
  if (error instanceof ApiError) return false
  const code = codeOf(error)
  if (code !== undefined) {
    if (NETWORK_CODES.has(code)) return true
    if (/^[0-9A-Z]{5}$/.test(code) && SQLSTATE_CLASSES.has(code.slice(0, 2))) return true
  }
  return error instanceof Error && STORAGE_MESSAGES.test(error.message)
}

export const isCancelledQuery = (error: unknown): boolean => codeOf(error) === QUERY_CANCELLED

// Every failure of a request as an ApiError; nothing internal reaches the detail
export function toApiError(error: unknown, retryAfterSeconds: number): ApiError {
  if (error instanceof ApiError) return error
  if (isCancelledQuery(error)) return unavailable('the request did not finish in time', retryAfterSeconds)
  if (isStorageError(error)) return unavailable('storage is unavailable', retryAfterSeconds)
  return new ApiError(500, 'internal server error')
}
