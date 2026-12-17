// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// WebSocket client: the Node 22+ global WebSocket, the `ws` package when the global is missing.
import { Buffer } from 'node:buffer'
import { request } from 'node:http'
import { sleep } from './_http'

export interface Closed {
  code: number
  reason: string
}

export const WS_IMPL: string = typeof (globalThis as any).WebSocket === 'function' ? 'global WebSocket' : 'ws package'

async function ctor(): Promise<new (url: string) => any> {
  const g = (globalThis as any).WebSocket
  if (typeof g === 'function') return g
  const mod: any = await import('ws')
  return mod.default ?? mod.WebSocket
}

export class WsClient {
  messages: any[] = []
  closed: Closed | null = null
  failed = false
  private socket: any
  private cursor = 0
  private listeners: (() => void)[] = []

  static async open(url: string): Promise<WsClient> {
    const c = new WsClient()
    const WS = await ctor()
    c.socket = new WS(url)
    c.socket.addEventListener('message', (ev: any) => {
      const raw = typeof ev.data === 'string' ? ev.data : Buffer.from(ev.data).toString('utf8')
      try {
        c.messages.push(JSON.parse(raw))
      } catch {
        c.messages.push({ unparsable: raw })
      }
      c.wake()
    })
    c.socket.addEventListener('close', (ev: any) => {
      c.closed = { code: ev.code, reason: ev.reason ?? '' }
      c.wake()
    })
    c.socket.addEventListener('error', () => {
      c.failed = true
      c.wake()
    })
    await new Promise<void>((resolve, reject) => {
      c.socket.addEventListener('open', () => resolve())
      c.socket.addEventListener('error', () => reject(new Error(`websocket ${url} failed to open`)))
      c.socket.addEventListener('close', () => reject(new Error(`websocket ${url} closed before open`)))
    })
    return c
  }

  private wake(): void {
    for (const l of this.listeners.splice(0)) l()
  }

  send(message: unknown): void {
    this.socket.send(typeof message === 'string' ? message : JSON.stringify(message))
  }

  // Next unread message, or throws after the timeout
  async next(timeoutMs = 5000): Promise<any> {
    const end = Date.now() + timeoutMs
    while (this.cursor >= this.messages.length) {
      if (this.closed) throw new Error(`socket closed (${this.closed.code}) while waiting for a message`)
      const left = end - Date.now()
      if (left <= 0) throw new Error('timed out waiting for a message')
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, left)
        this.listeners.push(() => {
          clearTimeout(t)
          resolve()
        })
      })
    }
    return this.messages[this.cursor++]
  }

  // Reads messages until one satisfies the predicate (the skipped ones stay in `messages`)
  async until(pred: (m: any) => boolean, timeoutMs = 10000): Promise<any> {
    const end = Date.now() + timeoutMs
    for (;;) {
      const m = await this.next(Math.max(1, end - Date.now()))
      if (pred(m)) return m
    }
  }

  // Reads `count` block messages
  async blocks(count: number, timeoutMs = 20000): Promise<any[]> {
    const out: any[] = []
    const end = Date.now() + timeoutMs
    while (out.length < count) {
      const m = await this.next(Math.max(1, end - Date.now()))
      if (m.type === 'block') out.push(m)
    }
    return out
  }

  // True when no unread message arrives within `ms`
  async quiet(ms = 400): Promise<boolean> {
    await sleep(ms)
    return this.cursor >= this.messages.length
  }

  unread(): any[] {
    return this.messages.slice(this.cursor)
  }

  async waitClosed(timeoutMs = 5000): Promise<Closed> {
    const end = Date.now() + timeoutMs
    while (!this.closed) {
      const left = end - Date.now()
      if (left <= 0) throw new Error('socket did not close')
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, left)
        this.listeners.push(() => {
          clearTimeout(t)
          resolve()
        })
      })
    }
    return this.closed
  }

  close(): void {
    try {
      this.socket.close()
    } catch {
      // already closed
    }
  }
}

// ready read and subscribed awaited
export async function connect(api: { wsUrl: string }): Promise<{ ws: WsClient; ready: any }> {
  const ws = await WsClient.open(`${api.wsUrl}/v5/indexer/subscribe`)
  const ready = await ws.next()
  return { ws, ready }
}

export async function subscribe(ws: WsClient, filter: Record<string, unknown> = {}): Promise<any> {
  ws.send({ action: 'subscribe', ...filter })
  return ws.until((m) => m.type === 'subscribed' || m.type === 'error')
}

// The HTTP status of a WebSocket upgrade request (the global client hides it)
export function upgradeStatus(api: { wsUrl: string }): Promise<number> {
  return new Promise((resolve, reject) => {
    const u = new URL(`${api.wsUrl}/v5/indexer/subscribe`.replace(/^ws/, 'http'))
    const req = request({
      host: u.hostname,
      port: u.port,
      path: u.pathname,
      headers: {
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': Buffer.from('0123456789abcdef').toString('base64'),
      },
    })
    req.on('response', (res) => {
      res.resume()
      resolve(res.statusCode ?? 0)
    })
    req.on('upgrade', (_res, socket) => {
      socket.destroy()
      resolve(101)
    })
    req.on('error', reject)
    req.end()
  })
}
