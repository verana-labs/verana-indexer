// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The answers the fake node gives for the chain-proxied fields, and the derived values the spec computes from them.
import { execFileSync } from 'node:child_process'
import type { World } from './_model'
import { type Coin, durationNs, NS, parseNs, renderNs } from './_recording'

const hashOf = (s: string): number => [...s].reduce((n, c) => (n * 31 + c.charCodeAt(0)) % 1_000_003, 7)
const amountOf = (c: Coin): bigint => BigInt(c.amount)

// A balance below the limit, moving with the height
function balance(limit: Coin[], h: number): Coin[] {
  return limit.map((c) => {
    const cut = BigInt(h % 7)
    const a = amountOf(c)
    return { denom: c.denom, amount: String(a > cut ? a - cut : a) }
  })
}

export interface Balance {
  remaining_spend: Coin[]
  expiration: string | null
}

export type Mode = 'ok' | 'error' | 'hang' | 'none'

// The proxied values of the node at a height, from the model: a function of the entry and the height only. The node
// holds the last chain alone: heights of an earlier chain have no node and answer null (L5491).
export class NodeAnswers {
  constructor(private readonly w: World) {}

  private served(h: number): boolean {
    return h >= (this.w.segStarts.at(-1) as number)
  }

  // the expiration a period-bearing entry shows: past, equal to the block time, or ahead (sub-second digits kept)
  private cycleEnd(key: string, h: number): string {
    const t = this.w.timeNs(h)
    const v = hashOf(key) % 3
    if (v === 0) return renderNs(t - 3600n * NS + 123_000_000n)
    if (v === 1) return renderNs(t)
    return renderNs(t + 86400n * NS + 456_789n)
  }

  da(corp: string, delegate: string, h: number): Balance | null {
    const row = this.w.liveDa(corp, delegate, h)
    if (!row || !this.served(h)) return null
    return {
      remaining_spend: balance(row.spend_limit, h),
      expiration: row.period === null ? row.expiration : this.cycleEnd(`da${corp}/${delegate}`, h),
    }
  }

  sp(sponsor: string, sponsored: string, h: number): Balance | null {
    const row = this.w.spOf(sponsor, sponsored, h)
    if (!row || !this.w.liveAt(row.del, h) || !this.served(h)) return null
    const t = row.terms.at(h) as { spend_limit: Coin[]; period: string | null; expiration: string | null }
    return {
      remaining_spend: balance(t.spend_limit, h),
      expiration: t.period === null ? t.expiration : this.cycleEnd(`sp${sponsor}/${sponsored}`, h),
    }
  }

  // The x/feegrant Grant of a slot, of one of nine shapes by the slot
  allowance(granter: string, grantee: string, h: number): any | null {
    const live = [...this.w.corps.values()].find((c) => c.policy === granter.toLowerCase())
    if (!live) return null
    const row = this.w.liveFg(live.id, grantee, h)
    if (!row || !this.served(h)) return null
    const t = this.w.timeNs(h)
    const uvna = (n: number): Coin[] => [{ denom: 'uvna', amount: String(n) }]
    const basic = (spend: Coin[], exp: string | null) => ({
      '@type': '/cosmos.feegrant.v1beta1.BasicAllowance',
      spend_limit: spend,
      expiration: exp,
    })
    const periodic = (b: { spend_limit: Coin[]; expiration: string | null }, can: Coin[], reset: string) => ({
      '@type': '/cosmos.feegrant.v1beta1.PeriodicAllowance',
      basic: b,
      period: '86400s',
      period_spend_limit: uvna(5_000_000),
      period_can_spend: can,
      period_reset: reset,
    })
    const future = renderNs(t + 3600n * NS + 5n)
    const past = renderNs(t - 3600n * NS)
    const v = hashOf(`fg${granter}|${grantee}`) % 10
    const inner = [
      basic(uvna(1_000_000 - (h % 100)), null),
      basic([], null),
      periodic({ spend_limit: [], expiration: null }, uvna(3_000_000), future),
      periodic({ spend_limit: [], expiration: null }, uvna(3_000_000), past),
      periodic({ spend_limit: uvna(2_000_000), expiration: null }, uvna(4_000_000), future),
      periodic({ spend_limit: uvna(1_000_000), expiration: null }, uvna(4_000_000), renderNs(t)),
      basic(uvna(700_000), renderNs(t - 1n)),
      periodic({ spend_limit: uvna(9_000_000), expiration: null }, uvna(4_000_000), past),
      periodic({ spend_limit: uvna(800_000), expiration: renderNs(t - 5n * NS) }, uvna(4_000_000), future),
      basic(uvna(650_000), renderNs(t + 90n * NS)),
    ][v]
    const wrapped =
      v % 2 === 0
        ? {
            '@type': '/cosmos.feegrant.v1beta1.AllowedMsgAllowance',
            allowance: inner,
            allowed_messages: ['/verana.co.v1.MsgUpdateCorporation'],
          }
        : inner
    return { granter, grantee, allowance: wrapped }
  }
}

// available_fee_spend (L3648-3659): read from the fee allowance of the Grant at T
export function availableFeeSpend(grant: any, t: bigint): Coin[] | null {
  const a = grant?.allowance
  if (!a) return null
  const type: string = a['@type']
  if (type.endsWith('AllowedMsgAllowance')) return availableFeeSpend({ allowance: a.allowance }, t)
  if (type.endsWith('BasicAllowance')) {
    if (a.spend_limit.length === 0) return null
    if (a.expiration && parseNs(a.expiration) < t) return null
    return a.spend_limit
  }
  if (type.endsWith('PeriodicAllowance')) {
    const b = a.basic
    if (b.expiration && parseNs(b.expiration) < t) return null
    let v: Coin[]
    if (parseNs(a.period_reset) <= t) {
      const covers = (a.period_spend_limit as Coin[]).every((p) =>
        (b.spend_limit as Coin[]).some((x) => x.denom === p.denom && amountOf(x) >= amountOf(p))
      )
      v = b.spend_limit.length > 0 && !covers ? b.spend_limit : a.period_spend_limit
    } else v = a.period_can_spend
    if (b.spend_limit.length > 0) {
      v = v
        .filter((c) => (b.spend_limit as Coin[]).some((x) => x.denom === c.denom))
        .map((c) => {
          const cap = amountOf((b.spend_limit as Coin[]).find((x) => x.denom === c.denom) as Coin)
          return { denom: c.denom, amount: String(amountOf(c) < cap ? amountOf(c) : cap) }
        })
    }
    return v
  }
  return null
}

// available_spend of a delegate authorization or a sponsorship (L3539, L3688)
export function availableSpend(
  spend: Coin[],
  period: string | null,
  remaining: Coin[] | null,
  expiration: string | null,
  t: bigint
): Coin[] | null {
  if (spend.length === 0) return null
  if (period !== null) {
    if (expiration === null) return null
    if (parseNs(expiration) <= t) return spend
  }
  return remaining
}

export const secondsOf = (period: string): number => Number(durationNs(period) / NS)

// The answers of a running node (live mode): the same three routes, asked at the height, for the last segment only;
// earlier segments have no node (L5491) and answer nothing
export class LiveNodeAnswers extends NodeAnswers {
  private readonly cache = new Map<string, any | null>()
  constructor(
    private readonly world: World,
    private readonly base: string
  ) {
    super(world)
  }

  private ask(path: string, h: number): any | null {
    const key = `${h}|${path}`
    if (this.cache.has(key)) return this.cache.get(key)
    let out: any | null = null
    if (h >= (this.world.segStarts.at(-1) as number)) {
      const raw = execFileSync(
        'curl',
        ['-s', '-m', '10', '-w', '\n%{http_code}', '-H', `x-cosmos-block-height: ${h}`, `${this.base}${path}`],
        { encoding: 'utf8', maxBuffer: 1 << 26 }
      )
      const nl = raw.lastIndexOf('\n')
      if (raw.slice(nl + 1) === '200') out = JSON.parse(raw.slice(0, nl))
    }
    this.cache.set(key, out)
    return out
  }

  override da(corp: string, delegate: string, h: number): Balance | null {
    if (!this.world.liveDa(corp, delegate, h)) return null
    const r = this.ask(`/de/v1/authz/get?corporation_id=${corp}&delegate=${delegate}`, h)?.delegate_authorization
    return r ? { remaining_spend: r.remaining_spend ?? [], expiration: r.expiration ?? null } : null
  }

  override sp(sponsor: string, sponsored: string, h: number): Balance | null {
    const row = this.world.spOf(sponsor, sponsored, h)
    if (!row || !this.world.liveAt(row.del, h)) return null
    const r = this.ask(
      `/de/v1/sponsorship/get?sponsor_corporation_id=${sponsor}&sponsored_corporation_id=${sponsored}`,
      h
    )?.sponsorship
    return r ? { remaining_spend: r.remaining_spend ?? [], expiration: r.expiration ?? null } : null
  }

  override allowance(granter: string, grantee: string, h: number): any | null {
    const live = [...this.world.corps.values()].find((c) => c.policy === granter.toLowerCase())
    if (!live || !this.world.liveFg(live.id, grantee, h)) return null
    const r = this.ask(`/cosmos/feegrant/v1beta1/allowance/${granter}/${grantee}`, h)?.allowance
    return r ?? null
  }
}
