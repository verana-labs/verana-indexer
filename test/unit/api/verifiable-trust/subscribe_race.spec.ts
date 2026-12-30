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
  closedWith: number | null = null
  private readonly events = new EventEmitter()
  send(data: string): void {
    this.sent.push(JSON.parse(data))
  }
  close(code?: number): void {
    this.readyState = 3
    this.closedWith = code ?? null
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
      ecsFromHeights: async (heights: readonly number[]) => heights.map(() => 1),
      envelopesAt: async () => {
        await hold
        return []
      },
    } as unknown as VtPorts
    const listeners = new Set<(height: number | null) => void>()
    const hub = attachVtSubscribe({
      server: new EventEmitter() as unknown as Server,
      ports,
      config: apiConfig({}, { pollIntervalMs: 30 }),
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
      ecsFromHeights: async (heights: readonly number[]) => heights.map(() => 1),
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
      config: apiConfig({}, { pollIntervalMs: 30 }),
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
      ecsFromHeights: async (heights: readonly number[]) => heights.map(() => 1),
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
      config: apiConfig({}, { pollIntervalMs: 30 }),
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
      a.say({ action: 'subscribe', corporationId: '1', channels: { trust: true } })
      b.say({ action: 'subscribe', corporationId: '1', channels: { trust: true } })
      await sleep(100)
      during = async () => {
        during = async () => undefined
        a.say({ action: 'subscribe', corporationId: '1', channels: { trust: true, identifiers: true } })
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

describe('Subscribe Changes delivery', () => {
  const entry = { did: 'did:web:a.example', vsId: '1', bits: { identifiers: true }, triggers: [] }
  const storageError = (): Error => Object.assign(new Error('connection refused'), { code: 'ECONNREFUSED' })

  // Entries are read for the corporation ids; `reading` decides what each read does
  function start(reading: (corporationId: string) => Promise<string[]>) {
    let head = 10
    const view = {
      reads: { entriesOfCorporation: (id: string) => reading(id) },
      sel: { childEntries: async () => [] },
    }
    const ports = {
      head: async () => ({ height: head, timeNs: BigInt(head) * 1_000_000_000n }),
      firstHeight: async () => 1,
      timeOf: async (h: number) => BigInt(h) * 1_000_000_000n,
      ecsFromHeights: async (heights: readonly number[]) => heights.map(() => 1),
      envelopesAt: async () => [entry],
      viewAt: async () => view,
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
    const tell = (): void => {
      for (const l of listeners) l(head)
    }
    return {
      hub,
      warnings,
      ports,
      next: (): void => {
        head += 1
        tell()
      },
      tell,
      async join(message: Record<string, unknown>): Promise<Peer> {
        const peer = new Peer()
        hub.accept(peer)
        await sleep(30)
        peer.say({ action: 'subscribe', channels: { trust: true }, ...message })
        await until(() => peer.sent.some((m) => m.type === 'subscribed'))
        return peer
      },
    }
  }

  async function until(done: () => boolean, ms = 3000): Promise<void> {
    const end = Date.now() + ms
    while (!done() && Date.now() < end) await sleep(10)
  }
  const blocksOf = (peer: Peer): unknown[] => peer.sent.filter((m) => m.type === 'block').map((m) => m.block)

  test('a subscription whose read fails is closed and the other connections still receive every block in order', async () => {
    const w = start(async (id) => {
      if (id === '13') throw new Error('unexpected')
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const first = await w.join({ corporationId: '1' })
      const bad = await w.join({ corporationId: '13' })
      const open = await w.join({})
      for (let i = 0; i < 3; i++) {
        w.next()
        await sleep(60)
      }
      await until(() => blocksOf(first).length === 3 && blocksOf(open).length === 3)
      expect({
        first: blocksOf(first),
        open: blocksOf(open),
        bad: blocksOf(bad),
        closedWith: bad.closedWith,
      }).toEqual({
        first: ['11', '12', '13'],
        open: ['11', '12', '13'],
        bad: [],
        closedWith: 1011,
      })
    } finally {
      await w.hub.close()
    }
  })

  test('a storage error holds the block back for everyone and it is delivered once when the read works again', async () => {
    let failing = true
    const w = start(async () => {
      if (failing) throw storageError()
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const a = await w.join({ corporationId: '1' })
      const b = await w.join({ corporationId: '2' })
      failing = true
      w.next()
      await sleep(150)
      expect({ a: blocksOf(a), b: blocksOf(b) }).toEqual({ a: [], b: [] })
      failing = false
      await until(() => blocksOf(a).length === 1 && blocksOf(b).length === 1)
      w.next()
      await until(() => blocksOf(a).length === 2 && blocksOf(b).length === 2)
      await sleep(100)
      expect({ a: blocksOf(a), b: blocksOf(b), closed: [a.closedWith, b.closedWith] }).toEqual({
        a: ['11', '12'],
        b: ['11', '12'],
        closed: [null, null],
      })
    } finally {
      await w.hub.close()
    }
  })

  test('a block that failed for one connection after another was served is not sent again on the retry', async () => {
    let failOnce = true
    let release: () => void = () => undefined
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const w = start(async (id) => {
      if (id === '2') {
        await gate
        if (failOnce) {
          failOnce = false
          throw storageError()
        }
      }
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const quick = await w.join({ corporationId: '1' })
      const slow = await w.join({ corporationId: '2' })
      w.next()
      await until(() => blocksOf(quick).length === 1)
      release()
      await until(() => blocksOf(slow).length === 1)
      w.next()
      await until(() => blocksOf(quick).length === 2 && blocksOf(slow).length === 2)
      await sleep(100)
      expect({ quick: blocksOf(quick), slow: blocksOf(slow) }).toEqual({
        quick: ['11', '12'],
        slow: ['11', '12'],
      })
    } finally {
      await w.hub.close()
    }
  })

  const acks = (peer: Peer): unknown[] => peer.sent.filter((m) => m.type === 'subscribed').map((m) => m.block)

  test('a connection sent a block that subscribes again is acknowledged from the next block and receives each block once', async () => {
    let release: () => void = () => undefined
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const w = start(async (id) => {
      if (id === '2') await gate
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const again = await w.join({ channels: { identifiers: true } })
      const slow = await w.join({ corporationId: '2' })
      w.next()
      await until(() => blocksOf(again).length === 1)
      again.say({ action: 'subscribe', corporationId: '1', channels: { identifiers: true } })
      await until(() => acks(again).length === 2)
      const [sent] = again.sent.filter((m) => m.type === 'block')
      const second = again.sent.filter((m) => m.type === 'subscribed')[1]
      expect({ acks: acks(again), time: second.blockTime }).toEqual({ acks: ['11', '12'], time: sent.blockTime })
      release()
      await until(() => blocksOf(slow).length === 1)
      w.next()
      await until(() => blocksOf(again).length === 2)
      await sleep(50)
      const blocks = again.sent.filter((m) => m.type === 'block') as { block: string; changes: unknown[] }[]
      expect(blocks.map((m) => [m.block, m.changes.length > 0])).toEqual([
        ['11', true],
        ['12', false],
      ])
    } finally {
      release()
      await w.hub.close()
    }
  })

  test('a connection whose share is still being read when it subscribes again receives that block once, under the new subscription', async () => {
    let release: () => void = () => undefined
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const w = start(async (id) => {
      if (id === '2') await gate
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const again = await w.join({ corporationId: '2', channels: { identifiers: true } })
      w.next()
      await sleep(30)
      again.say({ action: 'subscribe', channels: { identifiers: true } })
      await until(() => acks(again).length === 2)
      release()
      await until(() => blocksOf(again).length === 1)
      w.next()
      await until(() => blocksOf(again).length === 2)
      await sleep(50)
      const blocks = again.sent.filter((m) => m.type === 'block') as { block: string; changes: unknown[] }[]
      expect({ acks: acks(again), blocks: blocks.map((m) => [m.block, m.changes.length > 0]) }).toEqual({
        acks: ['11', '11'],
        blocks: [
          ['11', true],
          ['12', true],
        ],
      })
    } finally {
      release()
      await w.hub.close()
    }
  })

  test('a share that is still being read does not delay the connection whose share is ready', async () => {
    let release: () => void = () => undefined
    const gate = new Promise<void>((resolve) => {
      release = resolve
    })
    const w = start(async (id) => {
      if (id === '2') await gate
      return []
    })
    try {
      w.tell()
      await sleep(30)
      const ready = await w.join({ corporationId: '1' })
      const slow = await w.join({ corporationId: '2' })
      w.next()
      await until(() => blocksOf(ready).length === 1)
      expect({ ready: blocksOf(ready), slow: blocksOf(slow) }).toEqual({ ready: ['11'], slow: [] })
      release()
      await until(() => blocksOf(slow).length === 1)
      expect(blocksOf(slow)).toEqual(['11'])
    } finally {
      release()
      await w.hub.close()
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

  test('an id beyond the stored range and a U+0000 stay accepted as names that match nothing', () => {
    const parsed = parseSubscribe({
      action: 'subscribe',
      corporationId: '9223372036854775808',
      schemaIds: ['18446744073709551616', '9'.repeat(100), '7', '9223372036854775807'],
      dids: ['did:x:\u0000'],
      channels: { trust: true },
    })
    expect(parsed).toMatchObject({
      sub: {
        selector: {
          corporationId: '9223372036854775807',
          schemaIds: ['9223372036854775807', '9223372036854775807', '7', '9223372036854775807'],
          dids: ['did:x:\ufffd'],
        },
      },
    })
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
