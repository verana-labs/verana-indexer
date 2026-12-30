import { Buffer } from 'node:buffer'
import { AuthInfo, TxBody, TxRaw } from 'cosmjs-types/cosmos/tx/v1beta1/tx'
import { ChainIdMismatch, DecodeError } from '../fetch/errors'
import { blockHeader, type RawBlock } from '../fetch/source'
import type { ChainEvent, Coin, DecodedBlock, DecodedMsg, DecodedTx, Mode } from '../types'
import type { Codecs } from './codecs'
import { parseTimeNs } from './time'
import { txHash } from './tx_hash'

interface RpcAttribute {
  key: string
  value?: string | null
}

interface RpcEvent {
  type: string
  attributes?: RpcAttribute[] | null
}

interface TxResult {
  code?: number
  codespace?: string
  log?: string
  gas_wanted?: string
  gas_used?: string
  events?: RpcEvent[] | null
}

interface BlockResultsShape {
  height?: string
  txs_results?: TxResult[] | null
  finalize_block_events?: RpcEvent[] | null
}

interface BlockShape {
  block?: { data?: { txs?: string[] | null } }
}

const MODES = new Set<string>(['PreBlock', 'BeginBlock', 'EndBlock'])

export function toChainEvent(e: RpcEvent, seq: number, mode: Mode | null): ChainEvent {
  const attrs: Record<string, string> = {}
  for (const a of e.attributes ?? []) attrs[a.key] = a.value ?? ''
  const idx = attrs.msg_index
  return {
    type: e.type,
    attrs,
    msgIndex: idx !== undefined && /^\d+$/.test(idx) ? Number(idx) : null,
    mode,
    module: attrs.module ?? null,
    seq,
  }
}

function blockEvents(list: RpcEvent[] | null | undefined, height: number) {
  const buckets: Record<Mode, ChainEvent[]> = { PreBlock: [], BeginBlock: [], EndBlock: [] }
  for (const e of list ?? []) {
    // the SDK appends its marker, so the last one counts
    const mode = e.attributes?.filter((a) => a.key === 'mode').at(-1)?.value ?? 'PreBlock'
    if (!MODES.has(mode)) throw new DecodeError(`unknown event mode ${mode}`, height)
    const bucket = buckets[mode as Mode]
    bucket.push(toChainEvent(e, bucket.length, mode as Mode))
  }
  return buckets
}

// "10uvna,5uatom" as written by the SDK `tx` event; empty text is no coins
export function parseCoins(text: string): Coin[] {
  if (text === '') return []
  return text.split(',').map((part) => {
    const m = /^(\d+)(\D.*)$/.exec(part)
    if (!m) throw new Error(`bad coin "${part}"`)
    return { amount: m[1], denom: m[2] }
  })
}

function decodeTx(base64: string, index: number, result: TxResult, height: number, codecs: Codecs): DecodedTx {
  let messages: DecodedMsg[]
  let declaredFeePayer: string
  let feeGranter: string
  try {
    const raw = TxRaw.decode(Buffer.from(base64, 'base64'))
    const body = TxBody.decode(raw.bodyBytes)
    const auth = AuthInfo.decode(raw.authInfoBytes)
    messages = body.messages.map((m) => codecs.decode(m, height))
    declaredFeePayer = auth.fee?.payer ?? ''
    feeGranter = auth.fee?.granter ?? ''
  } catch (e) {
    // a transaction the node refused to decode is in the block with a failure code and no messages
    if (!(result.code ?? 0)) {
      if (e instanceof DecodeError) throw e
      throw new DecodeError(`tx ${index}: ${(e as Error).message}`, height, e)
    }
    messages = []
    declaredFeePayer = ''
    feeGranter = ''
  }
  const events = (result.events ?? []).map((e, seq) => toChainEvent(e, seq, null))
  const paid = events.find((e) => e.type === 'tx' && e.attrs.fee !== undefined)
  // an unset payer is the first signer, which the event names when no granter pays
  if (declaredFeePayer === '' && feeGranter === '') declaredFeePayer = paid?.attrs.fee_payer ?? ''
  return {
    index,
    hash: txHash(base64),
    code: result.code ?? 0,
    codespace: result.codespace ?? '',
    log: result.log ?? '',
    gasWanted: result.gas_wanted ?? '0',
    gasUsed: result.gas_used ?? '0',
    fee: parseCoins(paid?.attrs.fee ?? ''),
    feePayer: paid ? (paid.attrs.fee_payer ?? null) : null,
    declaredFeePayer,
    feeGranter,
    messages,
    events,
  }
}

export function decodeBlock(raw: RawBlock, chainId: string, codecs: Codecs): DecodedBlock {
  const header = blockHeader(raw)
  if (header.chainId !== chainId) throw new ChainIdMismatch(raw.height, chainId, header.chainId)
  if (header.height !== raw.height)
    throw new DecodeError(`header height ${header.height} differs from ${raw.height}`, raw.height)
  const results = raw.block_results as BlockResultsShape | null
  if (results?.height !== undefined && Number(results.height) !== raw.height) {
    throw new DecodeError(`block_results height ${results.height} differs from ${raw.height}`, raw.height)
  }
  const txs = (raw.block as BlockShape).block?.data?.txs ?? []
  const txResults = results?.txs_results ?? []
  if (txs.length !== txResults.length) {
    throw new DecodeError(`${txs.length} txs but ${txResults.length} tx results`, raw.height)
  }
  const buckets = blockEvents(results?.finalize_block_events, raw.height)
  return {
    chainId,
    height: raw.height,
    timeNs: parseTimeNs(header.time),
    hash: header.hash,
    txs: txs.map((t, i) => decodeTx(t, i, txResults[i], raw.height, codecs)),
    preBlock: buckets.PreBlock,
    beginBlock: buckets.BeginBlock,
    endBlock: buckets.EndBlock,
  }
}
