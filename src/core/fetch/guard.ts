import { ChainIdMismatch, HeightGap } from './errors'
import { blockHeader, type RawBlock } from './source'

// Checks every block of one segment: its chain id, and height = previous + 1. A new segment gets a new guard.
export class BlockGuard {
  constructor(
    private readonly chainId: string,
    private next: number | null = null
  ) {}

  check(raw: RawBlock): void {
    const header = blockHeader(raw)
    if (this.next !== null && raw.height !== this.next) throw new HeightGap(this.next, raw.height)
    if (header.height !== raw.height) throw new HeightGap(raw.height, header.height)
    if (header.chainId !== this.chainId) throw new ChainIdMismatch(raw.height, this.chainId, header.chainId)
    this.next = raw.height + 1
  }
}
