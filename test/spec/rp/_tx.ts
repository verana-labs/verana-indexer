// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Independent reader of every transaction of a recording: hash, code, codespace, log and the EventExec results.
import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { gunzipSync } from 'node:zlib'
import { encodeTime } from '../m1b/_recording'

export interface RawTx {
  height: number
  index: number
  time: string
  hash: string
  code: number
  codespace: string
  log: string
  execs: { proposal_id: string; executor_result: string }[]
}

export const hashOf = (b64: string): string =>
  createHash('sha256').update(Buffer.from(b64, 'base64')).digest('hex').toUpperCase()

const attr = (e: any, key: string): string | undefined => e.attributes?.find((a: any) => a.key === key)?.value

export function readTxs(file: string): RawTx[] {
  const lines = gunzipSync(readFileSync(file)).toString('utf8').split('\n').filter(Boolean)
  const out: RawTx[] = []
  for (const line of lines.slice(1)) {
    const row = JSON.parse(line)
    const txs: string[] = row.block.block.data.txs ?? []
    const results: any[] = row.block_results.txs_results ?? []
    txs.forEach((b64, index) => {
      const r = results[index] ?? {}
      out.push({
        height: Number(row.height),
        index,
        time: encodeTime(row.block.block.header.time),
        hash: hashOf(b64),
        code: r.code ?? 0,
        codespace: r.codespace ?? '',
        log: r.log ?? '',
        execs: (r.events ?? [])
          .filter((e: any) => e.type === 'cosmos.group.v1.EventExec')
          .map((e: any) => ({
            proposal_id: JSON.parse(attr(e, 'proposal_id') ?? '""'),
            executor_result: JSON.parse(attr(e, 'result') ?? '""'),
          })),
      })
    })
  }
  return out
}

// The occurrence a hash resolves to at a response block: result code 0, else the last that is not (sdk, 32), else the last
export function resolve(all: RawTx[], hash: string, upTo: number): RawTx | null {
  const seen = all.filter((t) => t.hash === hash && t.height <= upTo)
  if (seen.length === 0) return null
  const ok = seen.find((t) => t.code === 0)
  if (ok) return ok
  const real = seen.filter((t) => !(t.codespace === 'sdk' && t.code === 32))
  return (real.length > 0 ? real : seen).at(-1) as RawTx
}
