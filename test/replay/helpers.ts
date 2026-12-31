import { expect } from '@jest/globals'
import { decodeBlock } from '../../src/core/decode/block'
import { createCodecs } from '../../src/core/decode/codecs'
import { RecordingSource } from '../../src/core/fetch/recording_source'
import type { DecodedBlock, DecodedMsg } from '../../src/core/types'

export interface Summary {
  blocks: number
  txs: number
  unknown: Set<string>
  seen: Map<string, number>
  innerSeen: Map<string, number>
  nullValueKnown: string[]
  buckets: { pre: number; begin: number; end: number }
}

function walk(msg: DecodedMsg, codecs: ReturnType<typeof createCodecs>, s: Summary, nested: boolean) {
  const map = nested ? s.innerSeen : s.seen
  map.set(msg.typeUrl, (map.get(msg.typeUrl) ?? 0) + 1)
  if (!codecs.has(msg.typeUrl)) s.unknown.add(msg.typeUrl)
  else if (msg.value === null) s.nullValueKnown.push(msg.typeUrl)
  for (const m of msg.inner ?? []) walk(m, codecs, s, true)
}

export async function replay(file: string): Promise<{ summary: Summary; blocks: DecodedBlock[]; ms: number }> {
  const source = new RecordingSource(file)
  const header = await source.header()
  const codecs = createCodecs()
  const summary: Summary = {
    blocks: 0,
    txs: 0,
    unknown: new Set(),
    seen: new Map(),
    innerSeen: new Map(),
    nullValueKnown: [],
    buckets: { pre: 0, begin: 0, end: 0 },
  }
  const raws = []
  for await (const raw of source.scan()) raws.push(raw)
  const decoded: DecodedBlock[] = []
  const t0 = performance.now()
  for (const raw of raws) decoded.push(decodeBlock(raw, header.chain_id, codecs))
  const ms = performance.now() - t0
  raws.forEach((raw, i) => {
    const results = raw.block_results as { txs_results: unknown[] | null }
    const b = decoded[i]
    expect(b.txs).toHaveLength((results.txs_results ?? []).length)
    summary.blocks++
    summary.txs += b.txs.length
    summary.buckets.pre += b.preBlock.length
    summary.buckets.begin += b.beginBlock.length
    summary.buckets.end += b.endBlock.length
    for (const tx of b.txs) {
      expect(tx.hash).toMatch(/^[0-9A-F]{64}$/)
      for (const m of tx.messages) walk(m, codecs, summary, false)
    }
  })
  return { summary, blocks: decoded, ms }
}

export const unknownAllowed = (url: string) => /^\/(ibc|interchain_accounts)\./.test(url)
