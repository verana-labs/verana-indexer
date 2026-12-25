import { describe, expect, test } from '@jest/globals'
import { ApiError } from '../../../src/api/framework/errors'
import { parseHeightHeader, resolveView } from '../../../src/api/framework/height'
import type { ApiState } from '../../../src/api/framework/state'
import type { Segment } from '../../../src/core/types'

const segment = (seq: number, initialHeight: number, lastHeight: number | null): Segment => ({
  seq,
  chainId: `c-${seq}`,
  kind: seq === 1 ? 'FIRST' : 'EXPORTED',
  initialHeight,
  genesisTimeNs: BigInt(0),
  genesisHash: null,
  lastHeight,
  vprId: null,
})

const state = (over: Partial<ApiState> = {}): ApiState => ({
  isRunning: true,
  isCrawling: true,
  chainAppliedHeight: 961,
  processedHeight: 961,
  processedTimeNs: BigInt(0),
  processedAtNs: BigInt(0),
  heartbeatAtNs: null,
  nodeLatestHeight: null,
  historyComplete: true,
  vprId: null,
  stoppedAtNs: null,
  stoppedReason: null,
  lastError: null,
  materialFromHeight: null,
  segments: [segment(1, 1, 340), segment(2, 919, null)],
  ...over,
})

const status = (fn: () => unknown): number => {
  try {
    fn()
  } catch (e) {
    return (e as ApiError).status
  }
  return 0
}

describe('At-Block-Height header', () => {
  test('A10 a positive integer, once, up to 2^63-1', () => {
    expect(parseHeightHeader(['5'])).toBe(BigInt(5))
    expect(parseHeightHeader(['9223372036854775807'])).toBe(BigInt('9223372036854775807'))
    for (const bad of ['0', '05', '+5', '-5', ' ', '', '5.0', '0x5', 'abc', '9223372036854775808', '1,2']) {
      expect(status(() => parseHeightHeader([bad]))).toBe(400)
    }
    expect(status(() => parseHeightHeader(['5', '6']))).toBe(400)
    expect(status(() => parseHeightHeader([]))).toBe(400)
  })
})

describe('view of a request', () => {
  test('B2 no header: the last processed block, tip of the current segment', () => {
    const view = resolveView(state(), undefined)
    expect(view).toMatchObject({ height: 961, processedHeight: 961, current: true })
    expect(view.segment.seq).toBe(2)
  })

  test('B3 a height inside either segment resolves to it', () => {
    expect(resolveView(state(), ['1']).segment.seq).toBe(1)
    expect(resolveView(state(), ['340']).segment.seq).toBe(1)
    expect(resolveView(state(), ['919']).segment.seq).toBe(2)
    expect(resolveView(state(), ['961'])).toMatchObject({ height: 961, current: true })
  })

  test('B3 below the earliest initial height, above processed, between segments: 400', () => {
    const s = state({ segments: [segment(1, 5, 340), segment(2, 919, null)] })
    expect(status(() => resolveView(s, ['4']))).toBe(400)
    expect(status(() => resolveView(state(), ['962']))).toBe(400)
    expect(status(() => resolveView(state(), ['341']))).toBe(400)
    expect(status(() => resolveView(state(), ['918']))).toBe(400)
    expect(status(() => resolveView(state(), ['99999999999999999999']))).toBe(400)
  })

  test('P16 current versions only at the processed block with nothing half applied', () => {
    expect(resolveView(state(), ['960']).current).toBe(false)
    expect(resolveView(state({ chainAppliedHeight: 962 }), undefined).current).toBe(false)
    expect(resolveView(state({ chainAppliedHeight: 962 }), ['961']).current).toBe(false)
  })

  test('a processed height inside a closed segment (restart not reached yet) still resolves', () => {
    const s = state({
      processedHeight: 340,
      chainAppliedHeight: 340,
      segments: [segment(1, 1, 340), segment(2, 919, null)],
    })
    expect(resolveView(s, undefined)).toMatchObject({ height: 340, current: true })
    expect(resolveView(s, undefined).segment.seq).toBe(1)
  })
})
