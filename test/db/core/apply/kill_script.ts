import { blk, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../../fixtures/core/apply/blocks'

export const KILL_DOC = genesisDoc('test-1', 1, T0 - 5n * SEC, {})

// 12 blocks; block 6 has resolver work, so its phase 2 is the one that is left unfinished
export function killBlocks() {
  return Array.from({ length: 12 }, (_, i) => {
    const h = i + 1
    const txs = [tx([vev('fx_create', { id: String(h), name: `n${h}` })])]
    if (h === 6) txs.push(tx([vev('fx_work', { id: '6' })]))
    return blk(h, T0 + BigInt(i) * SEC, { txs })
  })
}

export const killSource = () => new MemorySource(KILL_DOC, killBlocks())
