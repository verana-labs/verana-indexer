// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Which activity items are delegation items, and the key that pairs an item of a response with an item of the model
import type { Item } from './_model'

export const M4_TYPES = ['DELEGATE_AUTHORIZATION', 'FEE_GRANT', 'SPONSORSHIP', 'SPONSOR_FAILURE']
export const OTHER_EVENTS = [
  'set_sponsor',
  'revoke_sponsorship',
  'set_vs_account_authorization',
  'revoke_vs_account_authorization',
]
export const SLOT_EVENTS = ['set_feegrant', 'revoke_feegrant', 'update_feegrant', 'prune_feegrant']
export const uniq = (xs: string[]): string[] => [...new Set(xs)].sort()
export const numSort = (xs: string[]): string[] => [...new Set(xs)].sort((a, b) => Number(a) - Number(b))

// the delegation items: its four entity types, and the items it adds to the corporation and the entry
export const isM4Api = (i: any): boolean =>
  M4_TYPES.includes(i.entity_type) ||
  (['CORPORATION', 'VERIFIABLE_SERVICE'].includes(i.entity_type) && OTHER_EVENTS.includes(i.event?.type))
export const isM4Model = (i: Item): boolean =>
  M4_TYPES.includes(i.entity_type) ||
  (['CORPORATION', 'VERIFIABLE_SERVICE'].includes(i.entity_type) && OTHER_EVENTS.includes(i.type ?? ''))
// the end of a replaced row may or may not be an item of its own
export const replaced = (i: any): boolean => i.changes?.end_reason === 'REPLACED'

export const apiKey = (i: any): string =>
  [
    i.origin,
    i.height,
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.event ? `${i.event.module}/${i.event.type}` : '-',
  ].join('|')
export const modelKey = (i: Item): string =>
  [
    i.origin,
    String(i.height),
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.type ? `${i.module}/${i.type}` : '-',
  ].join('|')
