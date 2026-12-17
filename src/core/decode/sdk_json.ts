import { Buffer } from 'node:buffer'
import { MsgGrant } from 'cosmjs-types/cosmos/authz/v1beta1/tx'
import type { Coin } from 'cosmjs-types/cosmos/base/v1beta1/coin'
import { AllowedMsgAllowance, BasicAllowance, PeriodicAllowance } from 'cosmjs-types/cosmos/feegrant/v1beta1/feegrant'
import { MsgGrantAllowance } from 'cosmjs-types/cosmos/feegrant/v1beta1/tx'
import type { Any } from 'cosmjs-types/google/protobuf/any'
import type { Duration } from 'cosmjs-types/google/protobuf/duration'
import type { Timestamp } from 'cosmjs-types/google/protobuf/timestamp'
import { renderDuration, renderTimestamp } from './proto_json'

const MAX_DEPTH = 8

// cosmjs-types 0.9.0 renders a Timestamp through a JS Date (milliseconds); these render them in full
const time = (t: Timestamp) => renderTimestamp(t.seconds, t.nanos) ?? { seconds: String(t.seconds), nanos: t.nanos }
const duration = (d: Duration) => renderDuration(d.seconds, d.nanos) ?? { seconds: String(d.seconds), nanos: d.nanos }
const coins = (list: Coin[]) => list.map((c) => ({ denom: c.denom, amount: c.amount }))

const basic = (b: BasicAllowance) => ({
  spendLimit: coins(b.spendLimit),
  ...(b.expiration ? { expiration: time(b.expiration) } : {}),
})

// an allowance Any as proto3 JSON, with its fields unpacked
export function renderAllowance(any: Any, depth = 0): Record<string, unknown> {
  const at = { '@type': any.typeUrl }
  switch (depth < MAX_DEPTH ? any.typeUrl : '') {
    case '/cosmos.feegrant.v1beta1.BasicAllowance':
      return { ...at, ...basic(BasicAllowance.decode(any.value)) }
    case '/cosmos.feegrant.v1beta1.PeriodicAllowance': {
      const p = PeriodicAllowance.decode(any.value)
      return {
        ...at,
        ...(p.basic ? { basic: basic(p.basic) } : {}),
        ...(p.period ? { period: duration(p.period) } : {}),
        periodSpendLimit: coins(p.periodSpendLimit),
        periodCanSpend: coins(p.periodCanSpend),
        ...(p.periodReset ? { periodReset: time(p.periodReset) } : {}),
      }
    }
    case '/cosmos.feegrant.v1beta1.AllowedMsgAllowance': {
      const a = AllowedMsgAllowance.decode(any.value)
      return {
        ...at,
        ...(a.allowance ? { allowance: renderAllowance(a.allowance, depth + 1) } : {}),
        allowedMessages: a.allowedMessages,
      }
    }
    default:
      return { ...at, value: Buffer.from(any.value).toString('base64') }
  }
}

type Render = (message: never) => unknown

// SDK messages whose JSON would lose a time or hide its fields
export const SDK_RENDERERS: Record<string, Render> = {
  '/cosmos.authz.v1beta1.MsgGrant': ((m: MsgGrant) => {
    const json = MsgGrant.toJSON({ ...m, grant: { ...m.grant, expiration: undefined } as MsgGrant['grant'] }) as {
      grant: Record<string, unknown>
    }
    if (m.grant?.expiration) json.grant.expiration = time(m.grant.expiration)
    return json
  }) as Render,
  '/cosmos.feegrant.v1beta1.MsgGrantAllowance': ((m: MsgGrantAllowance) => ({
    granter: m.granter,
    grantee: m.grantee,
    ...(m.allowance ? { allowance: renderAllowance(m.allowance) } : {}),
  })) as Render,
}
