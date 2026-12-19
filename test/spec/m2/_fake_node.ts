// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The M1b fake node, extended with the two M2 routes the indexer proxies: /vs/v1/get (the budget of an entry) and
// /poa/v1/council (the two mismatch lists of the council). Both record the x-cosmos-block-height they received.
import { Buffer } from 'node:buffer'
import type { IncomingMessage, ServerResponse } from 'node:http'
import { FakeNode, type Mode } from '../m1b/_fake_node'

export interface Budget {
  vs_id: string
  spend_limit: { denom: string; amount: string }[]
  remaining_spend: { denom: string; amount: string }[]
  expiration: string | null
}

export interface CouncilAnswer {
  authority: string
  group_id: string
  members: string[]
  members_without_validator: string[]
  validators_without_seat: string[]
}

export class M2FakeNode extends FakeNode {
  // budget by entry id; an entry without a key is answered without a budget, an id in `unknown` is a NotFound
  budgets = new Map<string, Budget>()
  unknown = new Set<string>()
  vsMode: Mode = 'ok'
  vsRequests: { id: string | null; height: string | undefined }[] = []
  council: CouncilAnswer | null = null
  councilMode: Mode = 'ok'
  councilHeights: (string | undefined)[] = []
  // spendable balances by account, served `spendablePage` coins at a time; an account without a key is answered empty
  spendable = new Map<string, { denom: string; amount: string }[]>()
  spendablePage = 1000
  spendableMode: Mode = 'ok'
  spendableRequests: { address: string; key: string | null; height: string | undefined }[] = []
  spendableActive = 0
  spendablePeak = 0
  spendableDelayMs = 0

  protected override handle(req: IncomingMessage, res: ServerResponse): void {
    const url = new URL(req.url ?? '/', 'http://x')
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'content-type': 'application/json' })
      res.end(JSON.stringify(body))
    }
    const h = req.headers['x-cosmos-block-height']
    const height = Array.isArray(h) ? h[0] : h
    if (url.pathname === '/vs/v1/get') {
      this.paths.push(url.pathname)
      const id = url.searchParams.get('id')
      this.vsRequests.push({ id, height })
      if (this.vsMode === 'hang') return
      if (this.vsMode === 'error') {
        json(500, { code: 13, message: 'internal error', details: [] })
        return
      }
      if (id === null || this.unknown.has(id)) {
        json(404, { code: 5, message: 'verifiable service not found', details: [] })
        return
      }
      const budget = this.budgets.get(id)
      json(200, { verifiable_service: { id }, ...(budget ? { budget } : {}) })
      return
    }
    const bank = /^\/cosmos\/bank\/v1beta1\/spendable_balances\/([^/]+)$/.exec(url.pathname)
    if (bank) {
      this.paths.push('/cosmos/bank/v1beta1/spendable_balances')
      const key = url.searchParams.get('pagination.key')
      this.spendableRequests.push({ address: bank[1], key, height })
      if (this.spendableMode === 'hang') return
      if (this.spendableMode === 'error') {
        json(500, { code: 13, message: 'internal error', details: [] })
        return
      }
      const coins = this.spendable.get(bank[1]) ?? []
      const from = key === null ? 0 : Number(Buffer.from(key, 'base64').toString())
      const page = coins.slice(from, from + this.spendablePage)
      const next =
        from + this.spendablePage < coins.length
          ? Buffer.from(String(from + this.spendablePage)).toString('base64')
          : null
      this.spendableActive++
      this.spendablePeak = Math.max(this.spendablePeak, this.spendableActive)
      setTimeout(() => {
        this.spendableActive--
        json(200, { balances: page, pagination: { next_key: next, total: String(coins.length) } })
      }, this.spendableDelayMs)
      return
    }
    if (url.pathname === '/poa/v1/council') {
      this.paths.push(url.pathname)
      this.councilHeights.push(height)
      if (this.councilMode === 'hang') return
      if (this.councilMode === 'error' || this.council === null) {
        json(500, { code: 13, message: 'internal error', details: [] })
        return
      }
      json(200, this.council)
      return
    }
    super.handle(req, res)
  }
}
