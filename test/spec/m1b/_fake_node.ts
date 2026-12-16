// A fake node REST server: node_info, latest block and /td/v1/params with values the test sets.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo, Socket } from 'node:net'

export type Probe =
  | { kind: 'ok' }
  | { kind: 'lowest'; height: number }
  | { kind: 'error'; status?: number }
  | { kind: 'hang' }
export type Mode = 'ok' | 'error' | 'hang'

export interface NodeVersion {
  app_name: string
  version: string
  cosmos_sdk_version: string
}

export class FakeNode {
  url = ''
  chainId = 'vna-idx5-1'
  version: NodeVersion = { app_name: 'veranad', version: 'v0.11.0-spec.7', cosmos_sdk_version: 'v0.54.4' }
  latestHeight = 1000
  latestTime = '2026-12-15T20:00:00Z'
  nodeInfoMode: Mode = 'ok'
  latestMode: Mode = 'ok'
  probe: Probe = { kind: 'ok' }
  // x-cosmos-block-height of every /td/v1/params request, undefined when the header was absent
  probeHeights: (string | undefined)[] = []
  paths: string[] = []
  private server: Server | null = null
  private sockets = new Set<Socket>()

  async start(port = 0): Promise<this> {
    this.server = createServer((req, res) => this.handle(req, res))
    this.server.on('connection', (s) => {
      this.sockets.add(s)
      s.on('close', () => this.sockets.delete(s))
    })
    await new Promise<void>((resolve) => this.server?.listen(port, '127.0.0.1', resolve))
    this.url = `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`
    return this
  }

  // the port refuses connections afterwards
  async stop(): Promise<void> {
    const server = this.server
    this.server = null
    for (const s of this.sockets) s.destroy()
    if (server) await new Promise<void>((resolve) => server.close(() => resolve()))
  }

  protected handle(req: IncomingMessage, res: ServerResponse) {
    const path = (req.url ?? '').split('?')[0]
    this.paths.push(path)
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'content-type': 'application/json' })
      res.end(JSON.stringify(body))
    }
    if (path === '/cosmos/base/tendermint/v1beta1/node_info') {
      if (this.nodeInfoMode === 'hang') return
      if (this.nodeInfoMode === 'error') return json(500, { code: 13, message: 'internal error', details: [] })
      return json(200, {
        default_node_info: { network: this.chainId, moniker: 'fake', version: '1.0.0' },
        application_version: {
          name: 'verana',
          app_name: this.version.app_name,
          version: this.version.version,
          git_commit: '0000000',
          build_tags: '',
          go_version: 'go1.26.8',
          build_deps: [],
          cosmos_sdk_version: this.version.cosmos_sdk_version,
        },
      })
    }
    if (path === '/cosmos/base/tendermint/v1beta1/blocks/latest') {
      if (this.latestMode === 'hang') return
      if (this.latestMode === 'error') return json(500, { code: 13, message: 'internal error', details: [] })
      const header = { chain_id: this.chainId, height: String(this.latestHeight), time: this.latestTime }
      return json(200, { block_id: { hash: '' }, block: { header }, sdk_block: { header } })
    }
    if (path === '/td/v1/params') {
      const h = req.headers['x-cosmos-block-height']
      this.probeHeights.push(Array.isArray(h) ? h[0] : h)
      const p = this.probe
      if (p.kind === 'hang') return
      if (p.kind === 'lowest') {
        return json(500, {
          code: 2,
          message: `rpc error: code = Unknown desc = height ${h ?? ''} is not available, lowest height is ${p.height}`,
          details: [],
        })
      }
      if (p.kind === 'error') return json(p.status ?? 500, { code: 13, message: 'internal error', details: [] })
      return json(200, { params: {}, pending_tu_decay_rate: null })
    }
    return json(404, { code: 5, message: 'Not Found', details: [] })
  }
}
