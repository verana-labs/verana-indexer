import type { BlockGuard } from './guard'
import type { BlockSource, RawBlock } from './source'

export interface PrefetchOptions {
  guard: BlockGuard
  // heights per source call
  windowSize?: number
  // windows fetched at the same time
  concurrency?: number
  // bytes in flight (estimated) plus bytes buffered (measured)
  maxBytes?: number
  // first guess of one block's size before any was measured
  initialBlockBytes?: number
}

interface Window {
  from: number
  to: number
  estimate: number
  bytes: number
  blocks: RawBlock[]
  error: unknown
  settled: boolean
}

export const sizeOf = (raw: RawBlock): number => JSON.stringify(raw).length

// Reads ahead and yields blocks in strict height order. A block is released only when every lower
// height was released; a failing window releases its good prefix, then the error is thrown.
export async function* prefetchBlocks(
  source: BlockSource,
  from: number,
  to: number,
  opts: PrefetchOptions
): AsyncGenerator<RawBlock> {
  const windowSize = opts.windowSize ?? 20
  const concurrency = opts.concurrency ?? 4
  const maxBytes = opts.maxBytes ?? 64 * 1024 * 1024
  let avg = opts.initialBlockBytes ?? 64 * 1024
  let measuredBlocks = 0
  let measuredBytes = 0
  const windows: Window[] = []
  let next = from
  let stopped = false
  let wake: (() => void) | null = null

  const committed = () => windows.reduce((sum, w) => sum + (w.settled ? w.bytes : w.estimate), 0)

  const launch = () => {
    while (!stopped && next <= to && windows.length < concurrency && (windows.length === 0 || committed() < maxBytes)) {
      const start = next
      const end = Math.min(to, start + windowSize - 1)
      next = end + 1
      const w: Window = {
        from: start,
        to: end,
        estimate: avg * (end - start + 1),
        bytes: 0,
        blocks: [],
        error: null,
        settled: false,
      }
      void (async () => {
        try {
          for await (const raw of source.blocks(start, end)) {
            const size = sizeOf(raw)
            w.blocks.push(raw)
            w.bytes += size
            measuredBlocks++
            measuredBytes += size
          }
        } catch (e) {
          w.error = e
        }
        w.settled = true
        if (measuredBlocks > 0) avg = Math.max(1, Math.round(measuredBytes / measuredBlocks))
        wake?.()
        launch()
      })()
      windows.push(w)
    }
  }

  try {
    launch()
    while (windows.length > 0) {
      const head = windows[0]
      while (!head.settled) await new Promise<void>((resolve) => (wake = resolve))
      wake = null
      windows.shift()
      launch()
      for (const raw of head.blocks) {
        opts.guard.check(raw)
        yield raw
      }
      if (head.error) throw head.error
      if (head.blocks.length < head.to - head.from + 1) {
        throw new Error(`source returned ${head.blocks.length} of ${head.to - head.from + 1} blocks from ${head.from}`)
      }
    }
  } finally {
    stopped = true
  }
}
