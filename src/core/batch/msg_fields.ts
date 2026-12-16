import { Buffer } from 'node:buffer'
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

const SIGNER_FIELDS = ['signer', 'authority', 'validator_address']

// The message's `signer`, `authority` or `validator_address` field
export function signerOf(msg: DecodedMsg | null): string | null {
  if (!msg) return null
  for (const name of SIGNER_FIELDS) {
    const v = msgField(msg, name)
    if (v) return v
  }
  return null
}

// The group policy a MsgSubmitProposal names
export const policyOf = (msg: DecodedMsg): string | null => msgField(msg, 'group_policy_address')

const GROUP_ACTOR_FIELDS = ['admin', 'voter', 'executor', 'address']

// The accounts that sign a decoded x/group message: its `cosmos.msg.v1.signer` fields
export function groupActorsOf(msg: DecodedMsg | null): string[] {
  if (!msg?.typeUrl.startsWith('/cosmos.group.v1.')) return []
  const out: string[] = []
  for (const name of GROUP_ACTOR_FIELDS) {
    const v = msgField(msg, name)
    if (v) out.push(v)
  }
  const proposers = fieldOf(msg.value, 'proposers')
  if (Array.isArray(proposers)) for (const p of proposers) if (typeof p === 'string' && p) out.push(p)
  return out
}

// Proposal execution requested by a MsgSubmitProposal or MsgVote
export function isExecTry(msg: DecodedMsg): boolean {
  const v = fieldOf(msg.value, 'exec')
  if (typeof v === 'number') return v === 1
  return typeof v === 'string' && (v === '1' || v.includes('TRY'))
}
