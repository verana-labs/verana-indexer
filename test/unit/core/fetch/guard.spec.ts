import { ChainIdMismatch, HeightGap } from '../../../../src/core/fetch/errors'
import { BlockGuard } from '../../../../src/core/fetch/guard'
import { raw } from './helpers'

describe('BlockGuard', () => {
  it('accepts consecutive heights of the segment chain', () => {
    const g = new BlockGuard('test-1')
    g.check(raw(10))
    g.check(raw(11))
    expect(() => g.check(raw(13))).toThrow(HeightGap)
  })

  it('throws ChainIdMismatch for a block of another chain id', () => {
    const g = new BlockGuard('test-1')
    expect(() => g.check(raw(10, 'test-2'))).toThrow(ChainIdMismatch)
  })

  it('throws HeightGap for a jump', () => {
    const g = new BlockGuard('test-1', 10)
    g.check(raw(10))
    expect(() => g.check(raw(12))).toThrow(HeightGap)
  })

  it('the first block must be the height the guard starts at', () => {
    const g = new BlockGuard('test-1', 10)
    expect(() => g.check(raw(12))).toThrow(HeightGap)
  })

  it('a segment that starts at a later height gets its own guard with its chain id', () => {
    new BlockGuard('test-1', 10).check(raw(10))
    const second = new BlockGuard('test-2', 1000)
    second.check(raw(1000, 'test-2'))
    second.check(raw(1001, 'test-2'))
    expect(() => second.check(raw(1002, 'test-1'))).toThrow(ChainIdMismatch)
  })

  it('throws when the header height differs from the requested one', () => {
    const g = new BlockGuard('test-1')
    const b = raw(10)
    ;(b.block as { block: { header: { height: string } } }).block.header.height = '11'
    expect(() => g.check(b)).toThrow(HeightGap)
  })
})
