import { cleanRow, cleanText, jsonText } from '../encode/sanitize'
import { ensureBlockPartitions, partitionBounds } from '../store/partitions'
import type { DecodedBlock, Trx } from '../types'

const CHUNK = 500

// `blocks` and `txs` rows of a run, inserted once at the commit
export class BlockRows {
  private blocks: Record<string, unknown>[] = []
  private txs: Record<string, unknown>[] = []
  private starts = new Set<number>()

  get size(): number {
    return this.blocks.length
  }

  add(block: DecodedBlock, segment: number, step: number): void {
    this.blocks.push(
      cleanRow({
        height: String(block.height),
        time_ns: block.timeNs.toString(),
        hash: block.hash,
        tx_count: block.txs.length,
        segment,
      })
    )
    for (const tx of block.txs) {
      this.txs.push(
        cleanRow({
          height: String(block.height),
          idx: tx.index,
          hash: tx.hash,
          code: tx.code,
          codespace: tx.codespace,
          log: tx.log,
          gas_wanted: tx.gasWanted,
          gas_used: tx.gasUsed,
          fee: jsonText(tx.fee),
          fee_payer: tx.feePayer,
          declared_fee_payer: tx.declaredFeePayer,
          fee_granter: tx.feeGranter,
        })
      )
    }
    this.starts.add(partitionBounds(block.height, step).from)
  }

  async flush(trx: Trx, step: number): Promise<void> {
    for (const from of [...this.starts].sort((a, b) => a - b)) await ensureBlockPartitions(trx, from, step)
    for (let at = 0; at < this.blocks.length; at += CHUNK) await trx('blocks').insert(this.blocks.slice(at, at + CHUNK))
    for (let at = 0; at < this.txs.length; at += CHUNK) await trx('txs').insert(this.txs.slice(at, at + CHUNK))
    this.blocks = []
    this.txs = []
    this.starts.clear()
  }
}

export type SkipKind = 'LISTED' | 'OTHER'

interface Skip {
  module: string
  type: string
  kind: SkipKind
  count: number
  first: number
  last: number
}

// Events no handler consumed, per (module, type), for the closed-world audit
export class SkipCounter {
  private skips = new Map<string, Skip>()

  add(module: string, type: string, kind: SkipKind, height: number): void {
    const id = `${module}\u0000${type}\u0000${kind}`
    const hit = this.skips.get(id)
    if (hit) {
      hit.count++
      hit.last = height
    } else this.skips.set(id, { module, type, kind, count: 1, first: height, last: height })
  }

  async flush(trx: Trx): Promise<void> {
    const rows = [...this.skips.values()].sort(
      (a, b) => a.module.localeCompare(b.module) || a.type.localeCompare(b.type) || a.kind.localeCompare(b.kind)
    )
    this.skips.clear()
    for (const s of rows) {
      await trx.raw(
        `INSERT INTO event_skips (event_module, event_type, kind, count, first_height, last_height)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT (event_module, event_type, kind) DO UPDATE SET
           count = event_skips.count + EXCLUDED.count,
           first_height = LEAST(event_skips.first_height, EXCLUDED.first_height),
           last_height = GREATEST(event_skips.last_height, EXCLUDED.last_height)`,
        [cleanText(s.module), cleanText(s.type), s.kind, String(s.count), String(s.first), String(s.last)]
      )
    }
  }
}
