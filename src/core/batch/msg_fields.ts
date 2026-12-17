import { Buffer } from 'node:buffer'
import { fromBech32, toBech32 } from '@cosmjs/encoding'
import { MSG_SIGNERS } from '../../gen/msg_signers'
import { fieldOf } from '../encode/fields'
import type { ChainEvent, DecodedMsg } from '../types'

export const AUTHZ_EXEC = '/cosmos.authz.v1beta1.MsgExec'

// Strings, numbers, bigints, Long-like objects and bytes (base64) as text; null when unset
export function scalar(v: unknown): string | null {
  if (v === undefined || v === null) return null
  if (typeof v === 'string') return v
  if (typeof v === 'number' || typeof v === 'bigint' || typeof v === 'boolean') return String(v)
  if (v instanceof Uint8Array) return Buffer.from(v).toString('base64')
  if (typeof v === 'object') {
    const s = String(v)
    return s === '[object Object]' ? null : s
  }
  return null
}

export const msgField = (msg: DecodedMsg, name: string): string | null => scalar(fieldOf(msg.value, name))

// Attribute value; the typed events of the SDK (`cosmos.*`) carry JSON, so their strings arrive quoted
export function attrOf(ev: ChainEvent, name: string): string | null {
  const raw = ev.attrs[name]
  if (raw === undefined) return null
  if (!ev.type.startsWith('cosmos.')) return raw
  const text = raw.trim()
  return text.length >= 2 && text.startsWith('"') && text.endsWith('"') ? text.slice(1, -1) : text
}

const textsAt = (value: unknown, path: string[]): string[] => {
  if (Array.isArray(value)) return value.flatMap((v) => textsAt(v, path))
  if (path.length === 0) return typeof value === 'string' && value !== '' ? [value] : []
  return textsAt(fieldOf(value, path[0]), path.slice(1))
}

// A validator operator address names the account with the same bytes
function accountOf(address: string): string {
  try {
    const { prefix, data } = fromBech32(address)
    return prefix.endsWith('valoper') ? toBech32(prefix.slice(0, -'valoper'.length), data) : address
  } catch {
    return address
  }
}

// The accounts that sign a decoded message: the fields of its `cosmos.msg.v1.signer` option, empty when the type is
// unknown
export function signersOf(msg: DecodedMsg | null): string[] {
  if (!msg) return []
  const paths = MSG_SIGNERS[msg.typeUrl.slice(1)]
  return (paths ?? []).flatMap((p) => textsAt(msg.value, p.split('.')).map(accountOf))
}

export const signerOf = (msg: DecodedMsg | null): string | null => signersOf(msg)[0] ?? null

// The group policy a MsgSubmitProposal names
export const policyOf = (msg: DecodedMsg): string | null => msgField(msg, 'group_policy_address')

// Proposal execution requested by a MsgSubmitProposal or MsgVote
export function isExecTry(msg: DecodedMsg): boolean {
  const v = fieldOf(msg.value, 'exec')
  if (typeof v === 'number') return v === 1
  return typeof v === 'string' && (v === '1' || v.includes('TRY'))
}
