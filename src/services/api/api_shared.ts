const LIST_LIMIT_DEFAULT = 64
const LIST_LIMIT_MAX = 1024

export function parseListLimit(
  raw: unknown,
  bounds: { max: number; fallback: number } = { max: LIST_LIMIT_MAX, fallback: LIST_LIMIT_DEFAULT }
): { ok: true; limit: number } | { ok: false; message: string } {
  if (raw === undefined || raw === null || raw === '') return { ok: true, limit: bounds.fallback }
  const parsed = Number(raw)
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > bounds.max) {
    return { ok: false, message: `"limit" must be an integer between 1 and ${bounds.max}` }
  }
  return { ok: true, limit: parsed }
}

export type LoggerLike = {
  info?: (...args: any[]) => void
  warn?: (...args: any[]) => void
  error?: (...args: any[]) => void
}

export function createLogger(logger?: LoggerLike) {
  const base = logger ?? console
  return {
    info: (...args: any[]) => (base.info ? base.info(...args) : console.log(...args)),
    warn: (...args: any[]) => (base.warn ? base.warn(...args) : console.warn(...args)),
    error: (...args: any[]) => (base.error ? base.error(...args) : console.error(...args)),
  }
}

export type AtBlockHeightResult =
  | { ok: true; height: number }
  | { ok: false; message: string; errorType: 'AT_BLOCK_HEIGHT_INVALID' | 'AT_BLOCK_HEIGHT_AHEAD' }

export function parseAtBlockHeightHeader(rawValue: string): AtBlockHeightResult {
  const height = Number(rawValue)
  if (!Number.isInteger(height) || height < 1) {
    return {
      ok: false,
      message: 'At-Block-Height must be a positive integer',
      errorType: 'AT_BLOCK_HEIGHT_INVALID',
    }
  }
  return { ok: true, height }
}

export function validateAtBlockHeightCeiling(height: number, indexedHeight: number): AtBlockHeightResult {
  if (height > indexedHeight) {
    return {
      ok: false,
      message: `Requested height ${height} exceeds indexed height ${indexedHeight}`,
      errorType: 'AT_BLOCK_HEIGHT_AHEAD',
    }
  }
  return { ok: true, height }
}

export function toIsoSeconds(value: Date | string | null | undefined = new Date()): string {
  const date = value instanceof Date ? value : new Date(value ?? Date.now())
  const safe = Number.isFinite(date.getTime()) ? date : new Date()
  return safe.toISOString().replace(/\.\d{3}Z$/, 'Z')
}
