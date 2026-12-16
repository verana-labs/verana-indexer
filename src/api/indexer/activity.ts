import { encodeInt64, encodeTimeNs } from '../../core/encode'

// Columns of activity_items that the ActivityItem is built from; routing columns are not among them
export const ACTIVITY_COLUMNS = [
  'id',
  'origin',
  'height',
  'time_ns',
  'tx_hash',
  'msg_index',
  'proposal_id',
  'msg',
  'msg_type_url',
  'msg_type',
  'message',
  'signer',
  'corporation_id',
  'event_module',
  'event_type',
  'attributes',
  'entity_type',
  'entity_key',
  'changes',
  'previous',
] as const

type Json = Record<string, unknown>

export interface ActivityRow {
  id: string | number | bigint
  origin: string
  height: string | number | bigint
  time_ns: string | number | bigint
  tx_hash: string | null
  msg_index: number | null
  proposal_id: string | null
  msg: string | null
  msg_type_url: string | null
  msg_type: string | null
  message: unknown
  signer: string | null
  corporation_id: string | null
  event_module: string | null
  event_type: string | null
  attributes: Json | null
  entity_type: string
  entity_key: string
  changes: Json | null
  previous: Json | null
}

export interface ActivityItemJson {
  id: string
  origin: string
  height: string
  time: string
  tx_hash: string | null
  msg_index: number | null
  proposal_id: string | null
  msg: string | null
  msg_type_url: string | null
  msg_type: string | null
  message: unknown
  signer: string | null
  corporation_id: string | null
  event: { module: string; type: string } | null
  attributes: Json
  entity_type: string
  entity_key: string
  changes: Json
  previous: Json
}

const orNull = <T>(value: T | null | undefined): T | null => (value === undefined ? null : value)

// The stored item as the spec's ActivityItem; the stored changes and previous are already in the response encoding
export function renderActivityItem(row: ActivityRow): ActivityItemJson {
  const hasEvent = row.event_module !== null && row.event_type !== null
  return {
    id: encodeInt64(row.id),
    origin: row.origin,
    height: encodeInt64(row.height),
    time: encodeTimeNs(BigInt(row.time_ns), 'sub'),
    tx_hash: row.tx_hash === null ? null : row.tx_hash.toUpperCase(),
    msg_index: orNull(row.msg_index),
    proposal_id: orNull(row.proposal_id),
    msg: orNull(row.msg),
    msg_type_url: orNull(row.msg_type_url),
    // null for a message with no MsgType value
    msg_type: row.msg === null ? null : orNull(row.msg_type),
    message: row.message === undefined ? null : row.message,
    signer: orNull(row.signer),
    corporation_id: orNull(row.corporation_id),
    event: hasEvent ? { module: row.event_module as string, type: row.event_type as string } : null,
    attributes: row.attributes ?? {},
    entity_type: row.entity_type,
    entity_key: row.entity_key,
    changes: row.changes ?? {},
    previous: row.previous ?? {},
  }
}
