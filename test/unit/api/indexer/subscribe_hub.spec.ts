import { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import http from 'node:http'
import net from 'node:net'
import { afterEach, describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../../src/api/config'
import { attachSubscribe, type PeerSocket, type SubscribeHub } from '../../../../src/api/indexer/subscribe'

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms))

const upgradeRequest = (path: string): string =>
  `GET ${path} HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n`

const never = (): never => {
  throw new Error('db must not be used')
}

describe('upgrade refusal', () => {
  const uncaught: Error[] = []
  const listener = (error: Error): void => {
    uncaught.push(error)
  }
  let server: http.Server
  let hub: SubscribeHub

  afterEach(async () => {
    process.off('uncaughtException', listener)
    await hub.close()
    server.close()
  })

  const start = async (): Promise<number> => {
    uncaught.length = 0
    process.on('uncaughtException', listener)
    server = http.createServer((_req, res) => res.end('x'))
    hub = attachSubscribe({
      server,
      db: never as never,
      state: { get: never, peek: () => null } as never,
      config: apiConfig({}),
      onProcessed: () => () => undefined,
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    return (server.address() as net.AddressInfo).port
  }

  test('a peer that resets after an upgrade to another path does not raise an uncaught error', async () => {
    const port = await start()
    for (let i = 0; i < 10; i++) {
      await new Promise<void>((resolve) => {
        const c: net.Socket = net.connect(port, '127.0.0.1', () =>
          c.write(upgradeRequest('/nope'), () => {
            c.resetAndDestroy()
            resolve()
          })
        )
        c.on('error', () => undefined)
      })
    }
    await sleep(200)
    expect(uncaught.map((e) => e.message)).toEqual([])
  })

  test('the socket is released once the refusal is sent, also when the peer does not close', async () => {
    const port = await start()
    const peer: net.Socket = net.connect({ port, host: '127.0.0.1', allowHalfOpen: true }, () =>
      peer.write(upgradeRequest('/nope'))
    )
    let text = ''
    peer.on('data', (d: Buffer) => {
      text += d.toString()
    })
    peer.on('error', () => undefined)
    await sleep(300)
    const open = await new Promise<number>((resolve) => server.getConnections((_e, n) => resolve(n)))
    peer.destroy()
    expect(text.split('\r\n')[0]).toBe('HTTP/1.1 404 Not Found')
    expect(open).toBe(0)
  })
})

class Peer implements PeerSocket {
  readyState = 1
  bufferedAmount = 0
  readonly sent: Record<string, unknown>[] = []
  private readonly events = new EventEmitter()
  send(data: string): void {
    this.sent.push(JSON.parse(data))
  }
  close(): void {
    this.readyState = 3
  }
  terminate(): void {
    this.readyState = 3
  }
  ping(): void {}
  on(event: string, listener: (...args: never[]) => void): this {
    this.events.on(event, listener as never)
    return this
  }
  paused = false
  pauses = 0
  pause(): void {
    this.paused = true
    this.pauses++
  }
  resume(): void {
    this.paused = false
  }
  say(message: unknown): void {
    this.events.emit('message', Buffer.from(typeof message === 'string' ? message : JSON.stringify(message)))
  }
}

describe('control messages of one connection', () => {
  let reads = 0
  let hub: SubscribeHub

  const open = (readMs: number): Peer => {
    reads = 0
    const row = { processed_height: '100', processed_time_ns: '1700000000000000000' }
    const builder = {
      where: () => builder,
      first: () =>
        new Promise((resolve) => {
          reads++
          setTimeout(() => resolve(row), readMs)
        }),
    }
    hub = attachSubscribe({
      server: new EventEmitter() as unknown as http.Server,
      db: (() => builder) as never,
      state: {
        get: async () => ({ segments: [{ chainId: 'c' }], processedTimeNs: 1n, processedHeight: 100 }),
        peek: () => null,
      } as never,
      config: apiConfig({}),
      onProcessed: () => () => undefined,
      resolvers: () => [],
    })
    const peer = new Peer()
    hub.accept(peer)
    return peer
  }

  afterEach(async () => hub.close())

  const types = (peer: Peer): unknown[] => peer.sent.map((m) => m.type)

  test('subscribes sent while one is waiting run once and are all answered', async () => {
    const peer = open(2)
    await sleep(20)
    for (let i = 0; i < 500; i++) peer.say({ action: 'subscribe' })
    await sleep(300)
    expect(types(peer)).toEqual(['ready', ...Array(500).fill('subscribed')])
    expect(reads).toBeLessThanOrEqual(8)
  })

  test('the last subscribe sent is the one that stays active', async () => {
    const peer = open(2)
    await sleep(20)
    peer.say({ action: 'subscribe', vs_ids: ['1'] })
    peer.say({ action: 'subscribe', vs_ids: ['2'] })
    peer.say({ action: 'subscribe', vs_ids: ['3'] })
    await sleep(100)
    expect(types(peer)).toEqual(['ready', 'subscribed', 'subscribed', 'subscribed'])
    const clients = (hub as unknown as { clients: Set<{ sub: { filter: { vsIds: string[] } } | null }> }).clients
    expect([...clients][0].sub?.filter.vsIds).toEqual(['3'])
  })

  test('answers keep the order of the messages', async () => {
    const peer = open(2)
    await sleep(20)
    peer.say({ action: 'subscribe' })
    peer.say('not json')
    peer.say({ action: 'subscribe' })
    peer.say({ action: 'unsubscribe' })
    peer.say({ action: 'nope' })
    await sleep(100)
    expect(types(peer)).toEqual(['ready', 'subscribed', 'error', 'subscribed', 'error'])
  })

  test('a refused subscribe leaves the one waiting before it in place', async () => {
    const peer = open(2)
    await sleep(20)
    peer.say({ action: 'subscribe', vs_ids: ['7'] })
    peer.say({ action: 'subscribe', vs_ids: ['8'] })
    peer.say({ action: 'subscribe', bogus: true })
    await sleep(100)
    expect(types(peer)).toEqual(['ready', 'subscribed', 'subscribed', 'error'])
    const clients = (hub as unknown as { clients: Set<{ sub: { filter: { vsIds: string[] } } | null }> }).clients
    expect([...clients][0].sub?.filter.vsIds).toEqual(['8'])
  })

  test('a peer that sends faster than its messages are served is not read until the backlog is served', async () => {
    const peer = open(2)
    await sleep(20)
    for (let i = 0; i < 100; i++) {
      peer.say({ action: 'subscribe' })
      peer.say('not json')
    }
    expect(peer.paused).toBe(true)
    await sleep(600)
    expect(peer.paused).toBe(false)
    expect(types(peer)).toEqual(['ready', ...Array(100).fill(['subscribed', 'error']).flat()])
  })

  test('a peer whose messages are served at once is never paused', async () => {
    const peer = open(0)
    await sleep(20)
    for (let i = 0; i < 20; i++) {
      peer.say({ action: 'subscribe' })
      await sleep(10)
    }
    expect(peer.pauses).toBe(0)
  })
})
