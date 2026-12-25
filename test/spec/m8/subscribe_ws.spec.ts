// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-SUB-1 Subscribe Changes over WebSocket, List Changes content, and the bootstrap and resume recipes as an oracle
import type { Api } from '../m1b/_harness'
import { WsClient } from '../m1b/_ws'
import { startWorldApi } from './_contract'
import { conforms } from './_expect'
import { CHANGES, get, SUBSCRIBE } from './_http'
import {
  BASE_HEIGHT,
  Chain,
  chainAfter,
  EVT,
  Follower,
  playRest,
  QUERY_CHANNELS,
  SELECTOR,
  STEPS,
  timelineUpTo,
} from './_scenario'
import { DID, ev, sameInstant, svc, T } from './_world'

jest.setTimeout(180_000)

const open = (api: Api) => WsClient.open(`${api.wsUrl}${SUBSCRIBE}`)
const sub = async (ws: WsClient, body: Record<string, unknown>): Promise<any> => {
  ws.send({ action: 'subscribe', ...body })
  return ws.until((m) => m.type === 'subscribed' || m.type === 'error')
}
const msgOk = (m: any): void => conforms('changes', undefined, m)

describe('protocol', () => {
  let api: Api
  let chain: Chain
  const sockets: WsClient[] = []
  beforeAll(async () => {
    api = await startWorldApi(timelineUpTo(0), 'sub_protocol')
    chain = chainAfter(api, 0)
  })
  afterAll(async () => {
    for (const s of sockets) s.close()
    await api?.close()
  })
  const connect = async (): Promise<{ ws: WsClient; ready: any }> => {
    const ws = await open(api)
    sockets.push(ws)
    return { ws, ready: await ws.next() }
  }

  it('sends ready first: next block, the time of the last processed block, blockIntervalMs', async () => {
    const { ws, ready } = await connect()
    msgOk(ready)
    expect(ready).toMatchObject({ type: 'ready', block: String(chain.height + 1) })
    expect(sameInstant(ready.blockTime, T(chain.height))).toBe(true)
    expect(Number.isInteger(ready.blockIntervalMs) && ready.blockIntervalMs > 0).toBe(true)
    ws.close()
  })

  it('subscribed names the first block delivered and the time of the block before it; block messages follow, one per block, empty when nothing changed', async () => {
    const { ws } = await connect()
    const s = await sub(ws, { dids: [DID.c], channels: { trust: true } })
    msgOk(s)
    expect(s).toMatchObject({ type: 'subscribed', block: String(chain.height + 1) })
    expect(sameInstant(s.blockTime, T(chain.height))).toBe(true)
    const h1 = await chain.step()
    const h2 = await chain.step()
    const [a, b] = await ws.blocks(2)
    msgOk(a)
    msgOk(b)
    expect([a.block, b.block]).toEqual([String(h1), String(h2)])
    expect(a.changes).toEqual([])
    expect(sameInstant(a.blockTime, T(h1))).toBe(true)
    // every block message names the first block of the WL-ECS version in force (L6898)
    expect([a.ecsWhitelistFromHeight, b.ecsWhitelistFromHeight]).toEqual(['1', '1'])
    ws.close()
  })

  it('a change of a subscribed pair arrives in the block message with its envelope', async () => {
    const { ws } = await connect()
    await sub(ws, { dids: [DID.a], channels: { trust: true, credentials: true } })
    const h = await chain.step(
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = false
      },
      {
        events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 5)],
        fetches: [DID.a],
      }
    )
    const [m] = await ws.blocks(1)
    msgOk(m)
    expect(m.block).toBe(String(h))
    expect(m.changes).toHaveLength(1)
    expect(m.changes[0]).toMatchObject({ did: DID.a, vsId: '2', credentials: true })
    expect(m.changes[0].trust).toMatchObject({ trusted: false, evaluatedAtBlock: String(h) })
    expect(m.changes[0].triggers.map((t: any) => t.kind)).toEqual(['EVENT', 'FETCH'])
    ws.close()
    await chain.step(
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = true
      },
      { fetches: [DID.a] }
    )
  })

  it('a pair outside the subscribed set produces a heartbeat only', async () => {
    const { ws } = await connect()
    await sub(ws, { dids: [DID.c], channels: { trust: true } })
    await chain.step(
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = false
      },
      { fetches: [DID.a] }
    )
    const [m] = await ws.blocks(1)
    expect(m.changes).toEqual([])
    ws.close()
    await chain.step(
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = true
      },
      { fetches: [DID.a] }
    )
  })

  it('a later subscribe replaces the active one; unsubscribe stops the messages and is not acknowledged', async () => {
    const { ws } = await connect()
    await sub(ws, { dids: [DID.a], channels: { services: true } })
    const again = await sub(ws, { dids: [DID.b], channels: { trust: true } })
    expect(again.type).toBe('subscribed')
    await chain.step()
    const [m] = await ws.blocks(1)
    expect(m.type).toBe('block')
    ws.send({ action: 'unsubscribe' })
    expect(await ws.quiet(300)).toBe(true)
    await chain.step()
    expect(await ws.quiet(500)).toBe(true)
    const re = await sub(ws, { channels: { trust: true } })
    expect(re.type).toBe('subscribed')
    ws.close()
  })

  it.each([
    ['not JSON', 'nope'],
    ['not an object', '[]'],
    ['an unknown action', JSON.stringify({ action: 'ping' })],
    ['no channels', JSON.stringify({ action: 'subscribe' })],
    ['empty channels', JSON.stringify({ action: 'subscribe', channels: {} })],
    ['an unknown channel', JSON.stringify({ action: 'subscribe', channels: { nope: true } })],
    ['an unknown field', JSON.stringify({ action: 'subscribe', channels: { trust: true }, other: 1 })],
    ['a malformed did', JSON.stringify({ action: 'subscribe', dids: ['nodid'], channels: { trust: true } })],
    ['a repeated did', JSON.stringify({ action: 'subscribe', dids: [DID.a, DID.a], channels: { trust: true } })],
    ['a malformed account', JSON.stringify({ action: 'subscribe', vsAccounts: ['nobech'], channels: { trust: true } })],
    [
      'a non-numeric corporationId',
      JSON.stringify({ action: 'subscribe', corporationId: 'x', channels: { trust: true } }),
    ],
    ['a non-numeric schema id', JSON.stringify({ action: 'subscribe', schemaIds: ['x'], channels: { trust: true } })],
    [
      'includeIssuers not a boolean',
      JSON.stringify({ action: 'subscribe', includeIssuers: 'yes', channels: { trust: true } }),
    ],
    [
      'a deposit option on a channel without it',
      JSON.stringify({ action: 'subscribe', channels: { trust: { includeDepositChanges: true } } }),
    ],
    ['a false channel value', JSON.stringify({ action: 'subscribe', channels: { trust: true, statistics: false } })],
    ['an unknown deposit option', JSON.stringify({ action: 'subscribe', channels: { corporation: { other: true } } })],
    [
      '101 schemaIds',
      JSON.stringify({
        action: 'subscribe',
        schemaIds: Array.from({ length: 101 }, (_, i) => String(i + 1)),
        channels: { trust: true },
      }),
    ],
    [
      '10,001 dids',
      JSON.stringify({
        action: 'subscribe',
        dids: Array.from({ length: 10001 }, (_, i) => `did:web:h${i}.test`),
        channels: { trust: true },
      }),
    ],
  ])('refuses %s with error 400 and no subscribed; the socket stays open and the active subscription stays', async (_n, text) => {
    const { ws } = await connect()
    await sub(ws, { dids: [DID.c], channels: { trust: true } })
    ws.send(text)
    const e = await ws.until((m) => m.type === 'error' || m.type === 'subscribed')
    msgOk(e)
    expect(e).toMatchObject({ type: 'error', code: 400 })
    expect(typeof e.message).toBe('string')
    expect(ws.closed).toBeNull()
    await chain.step()
    const [b] = await ws.blocks(1)
    expect(b.type).toBe('block')
    ws.close()
  })

  it('accepts the limits themselves: 10,000 dids, 100 schemaIds, and corporation options', async () => {
    const { ws } = await connect()
    const many = await sub(ws, {
      dids: Array.from({ length: 10000 }, (_, i) => `did:web:h${i}.test`),
      channels: { trust: true },
    })
    expect(many.type).toBe('subscribed')
    const ids = await sub(ws, {
      schemaIds: Array.from({ length: 100 }, (_, i) => String(i + 1)),
      channels: { trust: true },
    })
    expect(ids.type).toBe('subscribed')
    const dep = await sub(ws, {
      channels: { corporation: { includeDepositChanges: true }, accreditations: { includeDepositChanges: false } },
    })
    expect(dep.type).toBe('subscribed')
    ws.close()
  })

  it('block messages are in increasing order and none is skipped', async () => {
    const { ws } = await connect()
    const s = await sub(ws, { channels: { trust: true } })
    const first = Number(s.block)
    for (let i = 0; i < 3; i++) await chain.step()
    const blocks = await ws.blocks(3)
    expect(blocks.map((b) => Number(b.block))).toEqual([first, first + 1, first + 2])
    ws.close()
  })

  it('envelopes in a block message are ordered by vsId then did', async () => {
    const { ws } = await connect()
    await sub(ws, { channels: { statistics: true } })
    await chain.step(
      (s) => {
        svc(s, '4').issued += 1
        svc(s, '2').issued += 1
        svc(s, '3').issued += 1
      },
      {
        events: [
          EVT('ac', 'credential_issuance', { vs_id: '4' }, 21),
          EVT('ac', 'credential_issuance', { vs_id: '2' }, 22),
          EVT('ac', 'credential_issuance', { vs_id: '3' }, 23),
        ],
      }
    )
    const [m] = await ws.blocks(1)
    expect(m.changes.map((c: any) => c.vsId)).toEqual(['2', '3', '4'])
    ws.close()
  })
})

describe('an id or a DID that no entry holds', () => {
  let api: Api
  let chain: Chain
  const sockets: WsClient[] = []
  beforeAll(async () => {
    api = await startWorldApi(timelineUpTo(0), 'sub_nothing')
    chain = chainAfter(api, 0)
  })
  afterAll(async () => {
    for (const s of sockets) s.close()
    await api?.close()
  })
  const connect = async (): Promise<WsClient> => {
    const ws = await open(api)
    sockets.push(ws)
    await ws.next()
    return ws
  }
  const change = (n: number): Promise<number> =>
    chain.step(
      (s) => {
        const { proof } = ev(s, DID.a).credentials[0]
        proof.ok = !proof.ok
      },
      { events: [EVT('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, n)], fetches: [DID.a] }
    )

  it.each([
    ['a corporationId of 2^63', { corporationId: '9223372036854775808' }],
    ['a corporationId of 100 digits', { corporationId: '9'.repeat(100) }],
    ['a schema id of 2^64', { schemaIds: ['18446744073709551616'] }],
    ['a DID with U+0000 that includes issuers', { dids: ['did:x:\u0000'], includeIssuers: true }],
  ])('%s is accepted, selects nothing and the other connections still receive the block', async (_n, selector) => {
    const victim = await connect()
    await sub(victim, { channels: { trust: true } })
    const attacker = await connect()
    expect((await sub(attacker, { ...selector, channels: { trust: true } })).type).toBe('subscribed')
    const h = await change(51)
    const [seen] = await victim.blocks(1, 5000)
    const [none] = await attacker.blocks(1, 5000)
    expect({ victim: [seen.block, seen.changes.length > 0], attacker: [none.block, none.changes] }).toEqual({
      victim: [String(h), true],
      attacker: [String(h), []],
    })
    attacker.close()
    victim.close()
  })

  it('the largest stored id is an ordinary id', async () => {
    const victim = await connect()
    await sub(victim, { channels: { trust: true } })
    const other = await connect()
    expect((await sub(other, { corporationId: '9223372036854775807', channels: { trust: true } })).type).toBe(
      'subscribed'
    )
    const h = await change(52)
    const [seen] = await victim.blocks(1, 5000)
    const [none] = await other.blocks(1, 5000)
    expect([seen.block, none.block, none.changes]).toEqual([String(h), String(h), []])
    other.close()
    victim.close()
  })
})

describe('List Changes returns what the stream delivered', () => {
  let api: Api
  let chain: Chain
  beforeAll(async () => {
    api = await startWorldApi(timelineUpTo(0), 'sub_changes')
    chain = chainAfter(api, 0)
    await playRest(chain, 0)
  })
  afterAll(async () => {
    await api?.close()
  })

  it('the pages hold the blocks with a matching change, increasing, each with at least one envelope', async () => {
    const res = await get(api, `${CHANGES}?fromBlock=${BASE_HEIGHT + 1}&dids=${DID.a}&channels=trust`)
    expect(res.status).toBe(200)
    conforms('changes', 'ListChangesResponse', res.json)
    const heights = res.json.blocks.map((b: any) => Number(b.block))
    expect(heights).toEqual([...heights].sort((a, b) => a - b))
    expect(res.json.blocks.every((b: any) => b.changes.length >= 1)).toBe(true)
    expect(res.json.currentBlock).toBe(String(BASE_HEIGHT + STEPS.length))
    expect(heights).toEqual([91, 93, 96])
  })

  it('limit counts blocks; nextFromBlock is the next block known to hold a matching change, null at the end', async () => {
    const first = await get(api, `${CHANGES}?fromBlock=${BASE_HEIGHT + 1}&dids=${DID.a}&channels=trust&limit=2`)
    expect(first.json.blocks.map((b: any) => b.block)).toEqual(['91', '93'])
    expect(first.json.nextFromBlock).toBe('96')
    const second = await get(
      api,
      `${CHANGES}?fromBlock=${first.json.nextFromBlock}&dids=${DID.a}&channels=trust&limit=2`
    )
    expect(second.json.blocks.map((b: any) => b.block)).toEqual(['96'])
    expect(second.json.nextFromBlock).toBeNull()
  })

  it('an empty page after fromBlock names the next block with a matching change', async () => {
    const res = await get(api, `${CHANGES}?fromBlock=92&dids=${DID.a}&channels=trust&limit=1`)
    expect(res.json.blocks.map((b: any) => b.block)).toEqual(['93'])
  })

  it('all channels when omitted; an envelope names only the requested channels', async () => {
    const some = await get(api, `${CHANGES}?fromBlock=91&dids=${DID.a}&channels=identifiers`)
    expect(some.json.blocks).toEqual([])
    const all = await get(api, `${CHANGES}?fromBlock=91&dids=${DID.a}`)
    const env = all.json.blocks[0].changes[0]
    for (const k of [
      'trust',
      'identifiers',
      'credentials',
      'corporation',
      'accreditations',
      'ecosystems',
      'presentations',
      'services',
      'statistics',
      'service',
    ])
      expect(env).toHaveProperty(k)
  })

  it('the envelope of a past block is the one the stream would have delivered', async () => {
    const live = await startWorldApi(timelineUpTo(0), 'sub_changes_live')
    try {
      const c = chainAfter(live, 0)
      const ws = await open(live)
      await ws.next()
      await sub(ws, { dids: [DID.a], channels: { trust: true, credentials: true } })
      await playRest(c, 0)
      const delivered = (await ws.blocks(STEPS.length)).filter((m) => m.changes.length > 0)
      ws.close()
      const res = await get(live, `${CHANGES}?fromBlock=91&dids=${DID.a}&channels=trust,credentials`)
      expect(res.json.blocks).toEqual(
        delivered.map(({ block, blockTime, ecsWhitelistFromHeight, changes }) => ({
          block,
          blockTime,
          ecsWhitelistFromHeight,
          changes,
        }))
      )
    } finally {
      await live.close()
    }
  })

  it('a block where only dates passed gives an empty page and nextFromBlock null', async () => {
    const res = await get(api, `${CHANGES}?fromBlock=${BASE_HEIGHT + STEPS.length}&dids=${DID.c}&channels=trust`)
    expect(res.json).toMatchObject({ blocks: [], nextFromBlock: null })
  })

  it('each block names the version of the WL-ECS list in force there; a new version gives no envelope of its own (L6930)', async () => {
    const page = (from: number, did: string) => get(api, `${CHANGES}?fromBlock=${from}&dids=${did}&channels=trust`)
    const before = await page(BASE_HEIGHT + 1, DID.a)
    expect(before.json.blocks.map((b: any) => b.ecsWhitelistFromHeight)).toEqual(before.json.blocks.map(() => '1'))
    // the version starts at a block with no change for C, then C changes two blocks later
    const h = chain.height + 1
    await chain.step((s) => {
      s.ecsWhitelistFromHeight = h
    })
    expect((await page(h, DID.c)).json).toMatchObject({ blocks: [], nextFromBlock: null })
    const h2 = await chain.step(
      (s) => {
        const { proof } = ev(s, DID.c).credentials[0]
        proof.ok = !proof.ok
      },
      { events: [EVT('ac', 'trigger_resolver', { vs_id: '4', vid: DID.c }, 31)], fetches: [DID.c] }
    )
    const after = await page(h, DID.c)
    conforms('changes', 'ListChangesResponse', after.json)
    expect(after.json.blocks.map((b: any) => [b.block, b.ecsWhitelistFromHeight])).toEqual([[String(h2), String(h)]])
    expect((await page(BASE_HEIGHT + 1, DID.a)).json.blocks[0].ecsWhitelistFromHeight).toBe('1')
  })
})

describe('bootstrap and resume recipes as an oracle (non-normative follower)', () => {
  const same = (mirror: Map<string, any>, tip: Map<string, any>): void => {
    expect([...mirror.keys()].sort()).toEqual([...tip.keys()].sort())
    for (const [k, v] of tip) expect([k, mirror.get(k)]).toEqual([k, v])
  }

  it('bootstrap: subscribe, buffer, List Indexed DIDs and Resolve at B-1, apply the buffer: equals Resolve at the tip', async () => {
    const api = await startWorldApi(timelineUpTo(2), 'sub_bootstrap')
    try {
      const chain = chainAfter(api, 2)
      const ws = await open(api)
      await ws.next()
      const s = await sub(ws, { ...SELECTOR, channels: Object.fromEntries(QUERY_CHANNELS.map((c) => [c, true])) })
      const B = Number(s.block)
      expect(B).toBe(BASE_HEIGHT + 3)
      await playRest(chain, 2)
      const buffered = await ws.blocks(STEPS.length - 2)
      const f = new Follower(api)
      await f.bootstrap(B - 1)
      for (const m of buffered) await f.apply(m)
      ws.close()
      same(f.mirror, await f.tip(chain.height))
    } finally {
      await api.close()
    }
  })

  it('resume: subscribe again, List Changes catch-up loop, apply: equals Resolve at the tip', async () => {
    const api = await startWorldApi(timelineUpTo(2), 'sub_resume')
    try {
      const chain = chainAfter(api, 2)
      const f = new Follower(api)
      await f.bootstrap(chain.height)
      await playRest(chain, 2)
      const last = await f.catchUp(BASE_HEIGHT + 3, 2)
      expect(last).toBeLessThanOrEqual(chain.height)
      same(f.mirror, await f.tip(chain.height))
    } finally {
      await api.close()
    }
  })

  it('resume over the socket waits for subscribed, then applies the buffer: equals Resolve at the tip', async () => {
    const api = await startWorldApi(timelineUpTo(2), 'sub_resume_ws')
    try {
      const chain = chainAfter(api, 2)
      const f = new Follower(api)
      await f.bootstrap(chain.height)
      const lastSeen = chain.height
      const ws = await open(api)
      await ws.next()
      await f.resume(
        ws,
        { ...SELECTOR, channels: Object.fromEntries(QUERY_CHANNELS.map((c) => [c, true])) },
        lastSeen,
        () => playRest(chain, 2),
        STEPS.length - 2
      )
      ws.close()
      same(f.mirror, await f.tip(chain.height))
    } finally {
      await api.close()
    }
  })
})
