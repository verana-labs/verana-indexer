import { cleanRow } from '../encode/sanitize'
import { type Db, type GenesisKind, type Segment, type Trx, toNs, toRowNumber } from '../types'

export interface IndexerState {
  chainAppliedHeight: number
  processedHeight: number
  processedTimeNs: bigint | null
  historyComplete: boolean
  vprId: string | null
  partitionStep: number | null
}

type Row = Record<string, unknown>

export async function readState(db: Db): Promise<IndexerState> {
  const row = (await db('indexer_state').where('id', 1).first()) as Row
  return {
    chainAppliedHeight: toRowNumber(row.chain_applied_height as string),
    processedHeight: toRowNumber(row.processed_height as string),
    processedTimeNs: row.processed_time_ns === null ? null : toNs(row.processed_time_ns as string),
    historyComplete: row.history_complete as boolean,
    vprId: (row.vpr_id as string | null) ?? null,
    partitionStep: row.partition_step === null ? null : toRowNumber(row.partition_step as string),
  }
}

const toSegment = (row: Row): Segment => ({
  seq: row.seq as number,
  chainId: row.chain_id as string,
  kind: row.kind as GenesisKind,
  initialHeight: toRowNumber(row.initial_height as string),
  genesisTimeNs: toNs(row.genesis_time_ns as string),
  genesisHash: (row.genesis_hash as string | null) ?? null,
  lastHeight: row.last_height === null ? null : toRowNumber(row.last_height as string),
  vprId: (row.vpr_id as string | null) ?? null,
})

// Oldest first
export async function readSegments(db: Db): Promise<Segment[]> {
  const rows = (await db('segments').orderBy('seq')) as Row[]
  return rows.map(toSegment)
}

export async function insertSegment(trx: Trx, segment: Segment): Promise<void> {
  await trx('segments').insert(
    cleanRow({
      seq: segment.seq,
      chain_id: segment.chainId,
      kind: segment.kind,
      initial_height: String(segment.initialHeight),
      genesis_time_ns: segment.genesisTimeNs.toString(),
      genesis_hash: segment.genesisHash,
      last_height: segment.lastHeight === null ? null : String(segment.lastHeight),
      vpr_id: segment.vprId,
    })
  )
}

export async function closeSegment(trx: Trx, seq: number, lastHeight: number): Promise<void> {
  await trx('segments')
    .where('seq', seq)
    .update({ last_height: String(lastHeight) })
}

// Time of a processed block, null when the block is not stored
export async function blockTime(db: Db, height: number): Promise<bigint | null> {
  const row = (await db('blocks').where('height', String(height)).first('time_ns')) as Row | undefined
  return row ? toNs(row.time_ns as string) : null
}
