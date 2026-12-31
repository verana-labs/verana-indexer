import { createReadStream } from 'node:fs'
import { createInterface } from 'node:readline'
import { createGunzip } from 'node:zlib'

export interface EventAttribute {
  key: string
  value: string
  index?: boolean
}

export interface ChainEvent {
  type: string
  attributes: EventAttribute[]
}

export interface TxResult {
  code: number
  codespace: string
  gas_wanted: string
  gas_used: string
  events: ChainEvent[]
  [key: string]: unknown
}

export interface RecordingHeader {
  kind: 'header'
  chain_id: string
  initial_height: number
  genesis: Record<string, unknown>
  // set on fixtures cut from a longer recording: the first and last height kept
  cut?: { from: number; to: number }
}

export interface RecordedBlock {
  kind: 'block'
  height: number
  block: {
    block_id?: unknown
    block: {
      header: { chain_id: string; height: string; time: string; data_hash?: string; [key: string]: unknown }
      data: { txs: string[] | null }
      [key: string]: unknown
    }
  }
  block_results: {
    height: string
    txs_results: TxResult[] | null
    finalize_block_events: ChainEvent[] | null
    validator_updates?: unknown
    consensus_param_updates?: unknown
    app_hash?: string
  }
}

export type RecordingLine = RecordingHeader | RecordedBlock

// Streams a recording (gzip or plain JSONL by file extension): header first, then one line per block.
export async function* readLines(file: string): AsyncGenerator<RecordingLine> {
  const source = createReadStream(file)
  const input = file.endsWith('.gz') ? source.pipe(createGunzip()) : source
  const lines = createInterface({ input, crlfDelay: Number.POSITIVE_INFINITY })
  let n = 0
  for await (const text of lines) {
    n++
    if (text.trim() === '') continue
    let parsed: unknown
    try {
      parsed = JSON.parse(text)
    } catch (err) {
      throw new Error(`${file}: line ${n} is not JSON: ${(err as Error).message}`)
    }
    const line = parsed as { kind?: string; height?: unknown }
    if (n === 1) {
      if (line.kind !== 'header') throw new Error(`${file}: line 1 is not a header`)
    } else if (line.kind !== 'block') {
      throw new Error(`${file}: line ${n} is not a block`)
    }
    if (line.kind === 'block') {
      const block = parsed as RecordedBlock
      block.height = Number(block.height)
      if (!Number.isSafeInteger(block.height)) throw new Error(`${file}: line ${n} has no integer height`)
    } else {
      const header = parsed as RecordingHeader
      header.initial_height = Number(header.initial_height)
    }
    yield parsed as RecordingLine
  }
  if (n === 0) throw new Error(`${file}: empty recording`)
}

export async function readHeader(file: string): Promise<RecordingHeader> {
  for await (const line of readLines(file)) {
    return line as RecordingHeader
  }
  throw new Error(`${file}: empty recording`)
}

// Blocks only; the header is passed to `onHeader` when given.
export async function* readBlocks(
  file: string,
  onHeader?: (h: RecordingHeader) => void
): AsyncGenerator<RecordedBlock> {
  for await (const line of readLines(file)) {
    if (line.kind === 'header') onHeader?.(line)
    else yield line
  }
}
