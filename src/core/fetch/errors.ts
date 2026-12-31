export class ChainIdMismatch extends Error {
  constructor(
    readonly height: number,
    readonly expected: string,
    readonly actual: string
  ) {
    super(`chain id mismatch at height ${height}: expected ${expected}, got ${actual}`)
    this.name = 'ChainIdMismatch'
  }
}

export class HeightGap extends Error {
  constructor(
    readonly expected: number,
    readonly actual: number
  ) {
    super(`height gap: expected ${expected}, got ${actual}`)
    this.name = 'HeightGap'
  }
}

// ahead: not produced yet; pruned: below the node's lowest height; results: block present, results missing
export type NotFoundReason = 'ahead' | 'pruned' | 'results' | 'missing'

// Blocks behind the node's latest height within which missing results are still being written
export const TIP_WINDOW = 5

export class HeightNotFound extends Error {
  constructor(
    readonly height: number,
    readonly reason: NotFoundReason,
    readonly detail?: string,
    // the node's latest height when it was read, null when unknown
    readonly latest: number | null = null
  ) {
    super(`height ${height} not available (${reason})${detail ? `: ${detail}` : ''}`)
    this.name = 'HeightNotFound'
  }

  withLatest(latest: number | null): HeightNotFound {
    return new HeightNotFound(this.height, this.reason, this.detail, latest)
  }
}

// Results of a block the node has just stored are a wait; unknown latest height counts as near the tip
export const resultsPending = (e: HeightNotFound): boolean =>
  e.reason === 'results' && (e.latest === null || e.latest - e.height <= TIP_WINDOW)

export class RpcError extends Error {
  constructor(
    message: string,
    readonly code: number | null = null,
    readonly transient = false
  ) {
    super(message)
    this.name = 'RpcError'
  }
}

export class DecodeError extends Error {
  constructor(
    message: string,
    readonly height: number,
    readonly cause?: unknown
  ) {
    super(`decode error at height ${height}: ${message}`)
    this.name = 'DecodeError'
  }
}
