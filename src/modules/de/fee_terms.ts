import { eventCoins, fieldOf } from '../../core/encode'
import type { ChainEvent, Coin, DecodedMsg, Fields } from '../../core/types'
import { timeOf } from '../_values'
import type { FeeGrantKind } from './entities'
import { periodOf } from './values'

// The terms of one fee grant row as the table keeps them
export interface FeeTerms {
  kind: FeeGrantKind
  msgTypes: string[]
  spendLimit: Coin[]
  expiration: bigint | null
  period: bigint | null
}

// The kind of grant an event starts, from the closing de event after it in its batch
const CLOSING: Record<string, FeeGrantKind> = {
  grant_delegate_authorization: 'DELEGATE',
  set_vs_account_authorization: 'VS_ACCOUNT',
  revoke_vs_account_authorization: 'VS_ACCOUNT',
}

export interface Closing {
  kind: FeeGrantKind | null
  event: ChainEvent | null
}

// The first de event after `event` in its batch that tells the kind
export function closingOf(events: ChainEvent[], event: ChainEvent): Closing {
  const at = events.indexOf(event)
  for (const next of events.slice(at + 1)) {
    if (next.module !== 'de') continue
    const kind = CLOSING[next.type]
    if (kind) return { kind, event: next }
  }
  return { kind: null, event: null }
}

const NS_PER_SECOND = BigInt(1000000000)

// The terms of a `grant_fee_allowance`; the event keeps whole seconds
export function eventTerms(
  event: ChainEvent,
  kind: FeeGrantKind,
  timeNs: bigint,
  delegateMsg: DecodedMsg | null
): FeeTerms {
  const a = event.attrs
  const period = periodOf(a.period)
  let expiration = a.expiration === undefined ? null : timeOf(a.expiration)
  if (kind === 'DELEGATE' && delegateMsg) expiration = timeOf(fieldOf(delegateMsg.value, 'expiration'))
  if (kind === 'VS_ACCOUNT' && expiration !== null && period !== null) expiration = timeNs + period * NS_PER_SECOND
  return {
    kind,
    msgTypes: a.msg_types ? a.msg_types.split(',') : [],
    spendLimit: a.spend_limit === undefined ? [] : eventCoins(a.spend_limit),
    expiration,
    period,
  }
}

// The stored fields of a row
export function termsFields(grantor: number, grantee: string, t: FeeTerms): Fields {
  return {
    kind: t.kind,
    grantor_corporation_id: grantor,
    grantee,
    msg_types: t.msgTypes,
    spend_limit: t.spendLimit,
    expiration: t.expiration,
    period: t.period,
  }
}
