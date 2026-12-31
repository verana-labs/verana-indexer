// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The base fake node, extended with the three routes the indexer proxies for delegation: the delegate authorization and
// the sponsorship of the de module, and the x/feegrant allowance. Each records the x-cosmos-block-height it received.
import type { IncomingMessage, ServerResponse } from 'node:http'
import { FakeNode } from '../m1b/_fake_node'
import type { Mode, NodeAnswers } from './_proxy'

export interface Call {
  route: 'authz' | 'sponsorship' | 'allowance'
  key: string
  height: string | undefined
}

export class DeFakeNode extends FakeNode {
  proxy: NodeAnswers | null = null
  // the answer of each route: a model answer, an error, a hang, or NotFound
  modes: Record<Call['route'], Mode> = { authz: 'ok', sponsorship: 'ok', allowance: 'ok' }
  calls: Call[] = []
  lastHeight = 0

  constructor(private readonly w: { lastHeight: number } | null = null) {
    super()
  }

  protected override handle(req: IncomingMessage, res: ServerResponse): void {
    const url = new URL(req.url ?? '/', 'http://x')
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'content-type': 'application/json' })
      res.end(JSON.stringify(body))
    }
    const hdr = req.headers['x-cosmos-block-height']
    const height = Array.isArray(hdr) ? hdr[0] : hdr
    const h = height === undefined ? (this.w?.lastHeight ?? this.lastHeight) : Number(height)
    const answer = (route: Call['route'], key: string, body: () => any | null): void => {
      this.paths.push(url.pathname)
      this.calls.push({ route, key, height })
      const mode = this.modes[route]
      if (mode === 'hang') return
      if (mode === 'error') {
        json(500, { code: 13, message: 'internal error', details: [] })
        return
      }
      const value = mode === 'none' || !this.proxy ? null : body()
      if (value === null) {
        json(404, { code: 5, message: 'not found', details: [] })
        return
      }
      json(200, value)
    }
    if (url.pathname === '/de/v1/authz/get') {
      const corp = url.searchParams.get('corporation_id') ?? ''
      const delegate = (url.searchParams.get('delegate') ?? '').toLowerCase()
      answer('authz', `${corp}/${delegate}`, () => {
        const b = this.proxy?.da(corp, delegate, h)
        if (!b) return null
        return {
          delegate_authorization: {
            corporation_id: corp,
            delegate,
            msg_types: [],
            spend_limit: [],
            remaining_spend: b.remaining_spend,
            expiration: b.expiration,
            period: null,
            accepted_cgf_version: 0,
          },
        }
      })
      return
    }
    if (url.pathname === '/de/v1/sponsorship/get') {
      const sponsor = url.searchParams.get('sponsor_corporation_id') ?? ''
      const sponsored = url.searchParams.get('sponsored_corporation_id') ?? ''
      answer('sponsorship', `${sponsor}/${sponsored}`, () => {
        const b = this.proxy?.sp(sponsor, sponsored, h)
        if (!b) return null
        return {
          sponsorship: {
            sponsor_corporation_id: sponsor,
            sponsored_corporation_id: sponsored,
            msg_types: [],
            spend_limit: [],
            remaining_spend: b.remaining_spend,
            expiration: b.expiration,
            period: null,
            covers_fees: false,
            fee_spend_limit: [],
            created: '2026-12-15T00:00:00Z',
          },
        }
      })
      return
    }
    const m = /^\/cosmos\/feegrant\/v1beta1\/allowance\/([^/]+)\/([^/]+)$/.exec(url.pathname)
    if (m) {
      answer('allowance', `${m[1]}|${m[2]}`, () => {
        const g = this.proxy?.allowance(m[1], m[2], h)
        return g ? { allowance: g } : null
      })
      return
    }
    super.handle(req, res)
  }

  reset(): void {
    this.calls = []
    this.modes = { authz: 'ok', sponsorship: 'ok', allowance: 'ok' }
  }
}
