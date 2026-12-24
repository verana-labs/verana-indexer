import { Buffer } from 'node:buffer'
import { EventEmitter } from 'node:events'
import type { Server } from 'node:http'
import { describe, expect, test } from '@jest/globals'
import { apiConfig } from '../../../../src/api/config'
import { ApiError } from '../../../../src/api/framework/errors'
import type { PeerSocket } from '../../../../src/api/indexer/subscribe'
import { attachVtSubscribe, parseSubscribe } from '../../../../src/api/verifiable-trust/subscribe'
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
    this.events.emit('close')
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

  test('a client that leaves while a block is read does not stop the delivery to the others', async () => {
    let head = 10
    let during: () => Promise<void> = async () => undefined
    const ports = {
      head: async () => ({ height: head, timeNs: BigInt(head) * 1_000_000_000n }),
      firstHeight: async () => 1,
      timeOf: async (h: number) => BigInt(h) * 1_000_000_000n,
      ecsFromHeight: async () => 1,
      envelopesAt: async () => {
        await during()
        return []
      },
    } as unknown as VtPorts
    const listeners = new Set<(height: number | null) => void>()
    const warnings: string[] = []
    const hub = attachVtSubscribe({
      server: new EventEmitter() as unknown as Server,
      ports,
      config: apiConfig({}, { blockIntervalMs: 30 }),
      onProcessed: (l) => {
        listeners.add(l)
        return () => listeners.delete(l)
      },
      log: { warn: (m) => warnings.push(m) },
    })
    try {
      const tell = (): void => {
        for (const l of listeners) l(head)
      }
      tell()
      await sleep(30)
      const stayer = new Peer()
      const leaver = new Peer()
      hub.accept(stayer)
      hub.accept(leaver)
      await sleep(30)
      stayer.say({ action: 'subscribe', channels: { trust: true } })
      leaver.say({ action: 'subscribe', channels: { trust: true } })
      await sleep(100)
      during = async () => {
        during = async () => undefined
        leaver.close()
        await sleep(10)
      }
      head = 11
      tell()
      await sleep(200)
      const blocks = stayer.sent.filter((m) => m.type === 'block').map((m) => m.block)
      expect({ warnings, blocks }).toEqual({ warnings: [], blocks: ['11'] })
    } finally {
      await hub.close()
    }
  })

  test('a client that subscribes again while a block is read receives that block under its new subscription', async () => {
    let head = 10
    let during: () => Promise<void> = async () => undefined
    const entry = { did: 'did:web:a.example', vsId: '1', bits: { identifiers: true }, triggers: [] }
    const view = { reads: { entriesOfCorporation: async () => [] }, sel: { childEntries: async () => [] } }
    const ports = {
      head: async () => ({ height: head, timeNs: BigInt(head) * 1_000_000_000n }),
      firstHeight: async () => 1,
      timeOf: async (h: number) => BigInt(h) * 1_000_000_000n,
      ecsFromHeight: async () => 1,
      envelopesAt: async () => [entry],
      viewAt: async () => {
        await during()
        return view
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
      const a = new Peer()
      const b = new Peer()
      hub.accept(a)
      hub.accept(b)
      await sleep(30)
      a.say({ action: 'subscribe', channels: { trust: true } })
      b.say({ action: 'subscribe', corporationId: '1', channels: { trust: true } })
      await sleep(100)
      during = async () => {
        during = async () => undefined
        a.say({ action: 'subscribe', channels: { trust: true, identifiers: true } })
        await sleep(100)
      }
      head = 11
      tell()
      await sleep(300)
      head = 12
      tell()
      await sleep(100)
      const blocks = a.sent.filter((m) => m.type === 'block').map((m) => m.block)
      expect({ ack: a.sent.filter((m) => m.type === 'subscribed').map((m) => m.block), blocks }).toEqual({
        ack: ['11', '11'],
        blocks: ['11', '12'],
      })
    } finally {
      await hub.close()
    }
  })
})

describe('Subscribe Changes message', () => {
  const subscribe = (dids: string[], trust: boolean | { includeDepositChanges: boolean } = true) =>
    parseSubscribe({ action: 'subscribe', dids, channels: { trust } })

  test('the key of a subscription has a fixed length and tells subscriptions apart', () => {
    const dids = Array.from({ length: 2000 }, (_, i) => `did:web:service-${i}.demos.testnet.verana.network`)
    const keys = [
      subscribe(dids.slice(0, 1)),
      subscribe(dids),
      subscribe(dids.slice(), true),
      subscribe(dids.slice(1)),
    ].map((m) => (m.action === 'subscribe' ? m.sub.key : ''))
    expect({
      lengths: new Set(keys.map((k) => k.length)).size,
      same: keys[1] === keys[2],
      distinct: new Set(keys).size,
    }).toEqual({
      lengths: 1,
      same: true,
      distinct: 3,
    })
    expect(keys[0].length).toBeLessThan(100)
  })

  const nested = (): unknown[] => {
    let out: unknown[] = []
    for (let i = 0; i < 20_000; i++) out = [out]
    return out
  }
  const refusal = (dids: unknown[]): unknown => {
    try {
      parseSubscribe({ action: 'subscribe', dids, channels: { trust: true } })
    } catch (error) {
      return error instanceof ApiError ? error.status : error
    }
    return null
  }

  test('one deep item is a 400', () => {
    expect(refusal(['did:web:a.test', nested()])).toBe(400)
  })

  test('two equal deep items are a 400', () => {
    expect(refusal([nested(), nested()])).toBe(400)
  })
})
