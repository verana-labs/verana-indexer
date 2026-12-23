import { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { Server } from 'node:http'
import { describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../../src/api/config'
import type { PeerSocket } from '../../../../src/api/indexer/subscribe'
import { attachVtSubscribe } from '../../../../src/api/verifiable-trust/subscribe'
import type { VtPorts } from '../../../../src/api/verifiable-trust/types'

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms))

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
  say(message: unknown): void {
    this.events.emit('message', Buffer.from(JSON.stringify(message)))
  }
}

describe('Subscribe Changes', () => {
  test('a client that subscribes while a block is delivered receives that block when subscribed names it', async () => {
    let head = 10
    let hold: Promise<void> = Promise.resolve()
    const ports = {
      head: async () => ({ height: head, timeNs: BigInt(head) * 1_000_000_000n }),
      firstHeight: async () => 1,
      timeOf: async (h: number) => BigInt(h) * 1_000_000_000n,
      ecsFromHeight: async () => 1,
      envelopesAt: async () => {
        await hold
        return []
      },
    } as unknown as VtPorts
    const listeners = new Set<(height: number | null) => void>()
    const hub = attachVtSubscribe({
      server: new EventEmitter() as unknown as Server,
      ports,
      config: apiConfig({}, { blockIntervalMs: 30 }),
      onProcessed: (l) => {
        listeners.add(l)
        return () => listeners.delete(l)
      },
    })
    try {
      const tell = (): void => {
        for (const l of listeners) l(head)
      }
      tell()
      await sleep(30)
      const early = new Peer()
      hub.accept(early)
      await sleep(30)
      early.say({ action: 'subscribe', channels: { trust: true } })
      await sleep(100)
      let release: () => void = () => undefined
      hold = new Promise((resolve) => {
        release = resolve
      })
      head = 11
      tell()
      await sleep(30)
      const late = new Peer()
      hub.accept(late)
      await sleep(30)
      late.say({ action: 'subscribe', channels: { trust: true } })
      await sleep(200)
      const ack = late.sent.find((m) => m.type === 'subscribed')
      release()
      await sleep(100)
      head = 12
      hold = Promise.resolve()
      tell()
      await sleep(100)
      const blocks = late.sent.filter((m) => m.type === 'block').map((m) => m.block)
      expect({ ack: ack?.block, first: blocks[0] }).toEqual({ ack: '11', first: '11' })
    } finally {
      await hub.close()
    }
  })
})
