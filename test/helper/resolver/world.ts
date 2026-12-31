// A did:web world on a local https server: documents served by path, with hit counts and in-flight tracking.

import type { IncomingMessage, ServerResponse } from 'node:http'
import type { Knex } from 'knex'
import { fetchResource } from '../../../src/resolver/fetch/transport'
import type { FetchFn } from '../../../src/resolver/material/fetcher'
import { publicNames, startServer, type TestServer } from '../../unit/resolver/fetch/helpers'

import type { Json } from './json'

export interface Doc {
  body: string | Json
  status?: number
  delayMs?: number
  headers?: Record<string, string>
  // never answer
  stall?: boolean
}

export class World {
  readonly docs = new Map<string, Doc>()
  readonly hits = new Map<string, number>()
  inFlight = 0
  maxInFlight = 0
  readonly perHost = new Map<string, { now: number; max: number }>()
  server!: TestServer

  static async start(): Promise<World> {
    const w = new World()
    w.server = await startServer((req, res) => w.handle(req, res))
    return w
  }

  get port(): number {
    return this.server.port
  }

  // did:web identifier of a host name (one of a.example ... e.example) on this server
  did(host: string, ...path: string[]): string {
    return `did:web:${host}%3A${this.port}${path.map((p) => `:${p}`).join('')}`
  }

  url(host: string, path: string): string {
    return `https://${host}:${this.port}${path}`
  }

  set(host: string, path: string, doc: Doc | Json | string): void {
    this.docs.set(
      `${host}${path}`,
      typeof doc === 'string' || !('body' in doc) ? { body: doc as string | Json } : (doc as Doc)
    )
  }

  setDid(host: string, document: Json, ...path: string[]): void {
    this.set(host, path.length === 0 ? '/.well-known/did.json' : `/${path.join('/')}/did.json`, document)
  }

  remove(host: string, path: string): void {
    this.docs.delete(`${host}${path}`)
  }

  hitsOf(host: string, path: string): number {
    return this.hits.get(`${host}${path}`) ?? 0
  }

  get totalHits(): number {
    return [...this.hits.values()].reduce((a, b) => a + b, 0)
  }

  private handle(req: IncomingMessage, res: ServerResponse): void {
    const host = (req.headers.host ?? '').replace(/:\d+$/, '')
    const key = `${host}${req.url}`
    this.hits.set(key, (this.hits.get(key) ?? 0) + 1)
    const doc = this.docs.get(key)
    this.inFlight++
    this.maxInFlight = Math.max(this.maxInFlight, this.inFlight)
    const h = this.perHost.get(host) ?? { now: 0, max: 0 }
    h.now++
    h.max = Math.max(h.max, h.now)
    this.perHost.set(host, h)
    const done = () => {
      this.inFlight--
      h.now--
    }
    res.on('close', done)
    if (!doc) {
      res.writeHead(404)
      res.end()
      return
    }
    if (doc.stall) return
    const send = () => {
      res.writeHead(doc.status ?? 200, { 'content-type': 'application/json', ...(doc.headers ?? {}) })
      res.end(typeof doc.body === 'string' ? doc.body : JSON.stringify(doc.body))
    }
    if (doc.delayMs) setTimeout(send, doc.delayMs)
    else send()
  }

  // The transport against this server: every name public, the socket local, the test CA
  fetchFn(timeoutMs?: number): FetchFn {
    const opts = publicNames({}, timeoutMs === undefined ? {} : { timeoutMs })
    return (url, limits) => fetchResource(url, { ...opts, ...limits })
  }
}

// The segment the blocks of a test database belong to, so that the state of a block can be read
export async function seedSegment(db: Knex): Promise<void> {
  await db('segments').insert({
    seq: 1,
    chain_id: 'vna-test',
    kind: 'FIRST',
    initial_height: '1',
    genesis_time_ns: '0',
    vpr_id: 'vna-test',
  })
}
