// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The fake node of the RP suites: the beneficiaries and budget routes of the earlier fake nodes, plus the bank
// (paged spendable balances, by denom), the sponsorship and the fee grant allowance. Every answer is scripted by the
// test; every request is recorded with the x-cosmos-block-height it carried.
import { Buffer } from 'node:buffer'
import type { IncomingMessage, ServerResponse } from 'node:http'
import { BenNode } from '../m5b/_ben_node'

export type Answer = 'ok' | 'error' | 'hang' | 'notfound'

export interface Call {
  route: 'bank_all' | 'bank_denom' | 'sponsorship' | 'allowance'
  key: string
  height: string | undefined
}

export class CheckNode extends BenNode {
  // address -> denom -> amount
  balances = new Map<string, Map<string, string>>()
  // per address answer of the bank routes; the default applies to the others
  bankMode = new Map<string, Answer>()
  bankDefault: Answer = 'ok'
  pageSize = 2
  // `${sponsor}/${sponsored}` -> the Sponsorship object of the node
  sponsorships = new Map<string, any>()
  // `${granter}|${grantee}` -> the allowance object of x/feegrant
  allowances = new Map<string, any>()
  calls: Call[] = []
  delayMs = 0
  // the second and later pages of the all-denoms route fail
  failLaterPages = false
  // a request at a lower height is answered as a pruned node does
  lowest = 0
  inflight = 0
  peak = 0

  setBalance(address: string, coins: Record<string, string>): void {
    this.balances.set(address, new Map(Object.entries(coins)))
  }

  protected override handle(req: IncomingMessage, res: ServerResponse): void {
    const url = new URL(req.url ?? '/', 'http://x')
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'content-type': 'application/json' })
      res.end(JSON.stringify(body))
    }
    const hdr = req.headers['x-cosmos-block-height']
    const height = Array.isArray(hdr) ? hdr[0] : hdr
    const bankAll = /^\/cosmos\/bank\/v1beta1\/spendable_balances\/([^/]+)$/.exec(url.pathname)
    const bankDenom = /^\/cosmos\/bank\/v1beta1\/spendable_balances\/([^/]+)\/by_denom$/.exec(url.pathname)
    const allowance = /^\/cosmos\/feegrant\/v1beta1\/allowance\/([^/]+)\/([^/]+)$/.exec(url.pathname)
    if (bankAll || bankDenom) {
      const address = decodeURIComponent((bankAll ?? bankDenom)?.[1] ?? '')
      this.paths.push(url.pathname)
      this.calls.push({
        route: bankAll ? 'bank_all' : 'bank_denom',
        key: bankAll ? address : `${address}|${url.searchParams.get('denom')}`,
        height,
      })
      const mode = this.bankMode.get(address) ?? this.bankDefault
      this.inflight++
      this.peak = Math.max(this.peak, this.inflight)
      const done = () => {
        this.inflight--
      }
      res.on('close', done)
      const reply = () => {
        if (mode === 'hang') return
        if (this.lowest > 0 && height !== undefined && Number(height) < this.lowest)
          return json(500, {
            code: 2,
            message: `height ${height} is not available, lowest height is ${this.lowest}`,
            details: [],
          })
        if (this.failLaterPages && url.searchParams.get('pagination.key'))
          return json(500, { code: 13, message: 'internal error', details: [] })
        if (mode === 'error') return json(500, { code: 13, message: 'internal error', details: [] })
        if (mode === 'notfound') return json(404, { code: 5, message: 'not found', details: [] })
        const coins = [...(this.balances.get(address) ?? new Map<string, string>()).entries()].sort((a, b) =>
          a[0] < b[0] ? -1 : 1
        )
        if (bankDenom) {
          const denom = url.searchParams.get('denom') ?? ''
          return json(200, { balance: { denom, amount: this.balances.get(address)?.get(denom) ?? '0' } })
        }
        const from = Number(Buffer.from(url.searchParams.get('pagination.key') ?? '', 'base64').toString() || '0')
        const limit = Math.min(Number(url.searchParams.get('pagination.limit') || this.pageSize), this.pageSize)
        const page = coins.slice(from, from + limit).map(([denom, amount]) => ({ denom, amount }))
        const next = from + limit < coins.length ? Buffer.from(String(from + limit)).toString('base64') : null
        json(200, { balances: page, pagination: { next_key: next, total: String(coins.length) } })
      }
      if (this.delayMs > 0) setTimeout(reply, this.delayMs)
      else reply()
      return
    }
    if (url.pathname === '/de/v1/sponsorship/get') {
      const key = `${url.searchParams.get('sponsor_corporation_id')}/${url.searchParams.get('sponsored_corporation_id')}`
      this.paths.push(url.pathname)
      this.calls.push({ route: 'sponsorship', key, height })
      const s = this.sponsorships.get(key)
      if (s) json(200, { sponsorship: s })
      else json(404, { code: 5, message: 'not found', details: [] })
      return
    }
    if (allowance) {
      const key = `${allowance[1]}|${allowance[2]}`
      this.paths.push(url.pathname)
      this.calls.push({ route: 'allowance', key, height })
      const a = this.allowances.get(key)
      if (a) json(200, { allowance: a })
      else json(404, { code: 5, message: 'not found', details: [] })
      return
    }
    super.handle(req, res)
  }

  override reset(): void {
    super.reset()
    this.balances.clear()
    this.bankMode.clear()
    this.bankDefault = 'ok'
    this.sponsorships.clear()
    this.allowances.clear()
    this.calls = []
    this.delayMs = 0
    this.failLaterPages = false
    this.lowest = 0
    this.peak = 0
    this.budgets.clear()
    this.unknown.clear()
    this.vsMode = 'ok'
  }
}
