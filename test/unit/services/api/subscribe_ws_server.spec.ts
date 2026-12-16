import { createServer, type Server } from 'http'
import type { AddressInfo } from 'net'
import { WebSocket } from 'ws'
import { BaseSubscribeServer, type ControlParseResult } from '../../../../src/services/api/subscribe_ws_server'

jest.setTimeout(15000)

type Control = { action: string }
type Message = { type: string } & Record<string, unknown>

class StubServer extends BaseSubscribeServer<Control, { subscribed: boolean }> {
  protected readonly path = '/stub'
  readyGate: Promise<void> = Promise.resolve()
  protected createInitialState() {
    return { subscribed: false }
  }
  protected parseControl(raw: string): ControlParseResult<Control> {
    if (raw === 'bad') return { ok: false, error: 'bad control' }
    return { ok: true, message: { action: raw } }
  }
  protected applyControl(state: { subscribed: boolean }, message: Control) {
    return { subscribed: message.action === 'subscribe' ? true : state.subscribed }
  }
  protected async readyMessage() {
    await this.readyGate
    return { type: 'ready' }
  }
  protected subscribedMessage(nextBlock: number, blockTime: string) {
    return { type: 'subscribed', nextBlock, blockTime }
  }
  // limits are private readonly: override before initialize()
  setLimits(limits: { maxClients?: number; pingMs?: number; maxControlBytes?: number }) {
    const self = this as unknown as { MAX_CLIENTS: number; PING_INTERVAL: number; MAX_CONTROL_MESSAGE_BYTES: number }
    if (limits.maxClients !== undefined) self.MAX_CLIENTS = limits.maxClients
    if (limits.pingMs !== undefined) self.PING_INTERVAL = limits.pingMs
    if (limits.maxControlBytes !== undefined) self.MAX_CONTROL_MESSAGE_BYTES = limits.maxControlBytes
  }
}

const quiet = { info: () => {}, warn: () => {}, error: () => {} }

const opened = (ws: WebSocket) =>
  new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve())
    ws.once('error', reject)
  })

const closed = (ws: WebSocket) =>
  new Promise<{ code: number; reason: string }>((resolve) => {
    ws.once('close', (code, reason) => resolve({ code, reason: reason.toString() }))
  })

const nextMessage = (ws: WebSocket) =>
  new Promise<Message>((resolve) => {
    ws.once('message', (data) => resolve(JSON.parse(data.toString()) as Message))
  })

const until = async (predicate: () => boolean, timeoutMs = 3000) => {
  const start = Date.now()
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error('Timed out waiting for condition')
    await new Promise((resolve) => setTimeout(resolve, 10))
  }
}

describe('BaseSubscribeServer', () => {
  let http: Server
  let url = ''
  let stub: StubServer
  const sockets: WebSocket[] = []

  const connect = (options?: ConstructorParameters<typeof WebSocket>[2]) => {
    const ws = new WebSocket(url, options)
    sockets.push(ws)
    return ws
  }

  const start = (limits: Parameters<StubServer['setLimits']>[0] = {}) => {
    stub.setLimits(limits)
    stub.initialize(http)
  }

  beforeEach(async () => {
    http = createServer()
    await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve))
    url = `ws://127.0.0.1:${(http.address() as AddressInfo).port}/stub`
    stub = new StubServer()
    stub.setLogger(quiet)
  })

  afterEach(async () => {
    for (const ws of sockets.splice(0)) ws.terminate()
    stub.close()
    await new Promise<void>((resolve) => http.close(() => resolve()))
  })

  it('sends ready on connect and acknowledges a subscribe with the next block', async () => {
    start()
    stub.noteBlockProcessed(41, '2026-01-01T00:00:00Z')
    const ws = connect()
    const ready = nextMessage(ws)
    await opened(ws)
    expect(await ready).toEqual({ type: 'ready' })

    const ack = nextMessage(ws)
    ws.send('subscribe')
    expect(await ack).toEqual({ type: 'subscribed', nextBlock: 42, blockTime: '2026-01-01T00:00:00Z' })
  })

  it('does not acknowledge a control message other than subscribe', async () => {
    start()
    const ws = connect()
    const messages: Message[] = []
    ws.on('message', (data) => messages.push(JSON.parse(data.toString()) as Message))
    await opened(ws)
    await until(() => messages.length === 1)

    ws.send('unsubscribe')
    ws.send('subscribe')
    await until(() => messages.length === 2)

    expect(messages.map((m) => m.type)).toEqual(['ready', 'subscribed'])
  })

  it('holds a control message sent before ready until ready has been sent', async () => {
    let release = () => {}
    stub.readyGate = new Promise<void>((resolve) => {
      release = resolve
    })
    start()
    const ws = connect()
    const messages: Message[] = []
    ws.on('message', (data) => messages.push(JSON.parse(data.toString()) as Message))
    await opened(ws)

    ws.send('subscribe')
    await new Promise((resolve) => setTimeout(resolve, 100))
    expect(messages).toEqual([])

    release()
    await until(() => messages.length === 2)
    expect(messages.map((m) => m.type)).toEqual(['ready', 'subscribed'])
  })

  it('closes with 1008 on an invalid control message', async () => {
    start()
    const ws = connect()
    await opened(ws)
    const close = closed(ws)

    ws.send('bad')

    expect(await close).toEqual({ code: 1008, reason: 'bad control' })
    await until(() => stub.getClientCount() === 0)
  })

  it('closes with 1009 on a control message above the payload limit', async () => {
    start({ maxControlBytes: 64 })
    const ws = connect()
    await opened(ws)
    const close = closed(ws)

    ws.send('x'.repeat(65))

    expect((await close).code).toBe(1009)
    await until(() => stub.getClientCount() === 0)
  })

  it('accepts a control message at the payload limit', async () => {
    start({ maxControlBytes: 64 })
    const ws = connect()
    const messages: Message[] = []
    ws.on('message', (data) => messages.push(JSON.parse(data.toString()) as Message))
    await opened(ws)
    await until(() => messages.length === 1)

    ws.send('x'.repeat(64))
    await new Promise((resolve) => setTimeout(resolve, 100))

    expect(stub.getClientCount()).toBe(1)
  })

  it('refuses a connection above the client limit and admits one after a slot frees', async () => {
    start({ maxClients: 1 })
    const first = connect()
    await opened(first)
    await until(() => stub.getClientCount() === 1)

    const second = connect()
    await expect(opened(second)).rejects.toBeDefined()
    expect(stub.getClientCount()).toBe(1)

    const firstClosed = closed(first)
    first.close()
    await firstClosed
    await until(() => stub.getClientCount() === 0)

    const third = connect()
    await opened(third)
    await until(() => stub.getClientCount() === 1)
  })

  describe('heartbeat', () => {
    it('pings clients and keeps those that answer', async () => {
      start({ pingMs: 40 })
      const ws = connect()
      let pings = 0
      ws.on('ping', () => {
        pings++
      })
      await opened(ws)

      await until(() => pings >= 3)

      expect(stub.getClientCount()).toBe(1)
      expect(ws.readyState).toBe(WebSocket.OPEN)
    })

    it('terminates a client that stops answering pings', async () => {
      start({ pingMs: 40 })
      const ws = connect({ autoPong: false })
      await opened(ws)
      await until(() => stub.getClientCount() === 1)
      const close = closed(ws)

      await close

      await until(() => stub.getClientCount() === 0)
    })
  })

  it('drops all clients on close', async () => {
    start()
    const ws = connect()
    await opened(ws)
    await until(() => stub.getClientCount() === 1)
    const close = closed(ws)

    stub.close()

    await close
    expect(stub.getClientCount()).toBe(0)
  })
})
