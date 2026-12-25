// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-SUB-1 Subscribe Indexer Events (spec L5471-5524): the vs_accounts field.
import { makeAccount } from '../m1b/_expect'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from '../m1b/_harness'
import { allEvents, at } from '../m1b/_http'
import { SEG1 } from '../m1b/_recording'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { lc, model, select } from './_accounts'

jest.setTimeout(300_000)

const m = model()
const X = lc(m.vsAt('16', 105)?.vs_account ?? '')
const Y = lc(m.vsAt('16', 109)?.vs_account ?? '')
const DB = dbName('rp_sub')
let api: Api
const sockets: WsClient[] = []

const advance = async (to: number) => {
  await syncRecording(DB, SEG1, { to })
  await notifyProcessed(DB)
}
const open = async () => {
  const c = await connect(api)
  sockets.push(c.ws)
  return c
}
const blockEvents = (h: number, filter: string) =>
  allEvents(api, [filter, `after_block_height=${h - 1}`].filter(Boolean).join('&'), at(h))

beforeAll(async () => {
  await syncRecording(DB, SEG1, { to: 100 })
  api = await startApi(DB)
}, 600_000)

afterAll(async () => {
  for (const s of sockets) s.close()
  await api?.close()
})

describe('L5502 the field', () => {
  it('a subscribe with vs_accounts is acknowledged', async () => {
    const { ws } = await open()
    const sub = await subscribe(ws, { vs_accounts: [X] })
    expect(sub.type).toBe('subscribed')
  })

  it.each([
    ['an empty list', []],
    ['an unused account', [makeAccount(77)]],
    ['an upper-case account', [X.toUpperCase()]],
    ['both accounts and a duplicate', [X, Y, X]],
  ])('accepts %s', async (_n, accounts) => {
    const { ws } = await open()
    expect((await subscribe(ws, { vs_accounts: accounts })).type).toBe('subscribed')
  })

  it('accepts 10,000 accounts (a frame of about half a megabyte)', async () => {
    const { ws } = await open()
    const accounts = Array.from({ length: 10_000 }, (_, i) => makeAccount(i + 1))
    expect((await subscribe(ws, { vs_accounts: accounts })).type).toBe('subscribed')
  })

  it.each([
    ['more than 10,000 accounts', { vs_accounts: Array.from({ length: 10_001 }, (_, i) => makeAccount(i + 1)) }],
    ['a string instead of a list', { vs_accounts: X }],
    ['an element that is not a string', { vs_accounts: [5] }],
    ['an account that is not bech32', { vs_accounts: ['nope'] }],
    ['a mixed-case account', { vs_accounts: [`${X.slice(0, 12)}${X.slice(12).toUpperCase()}`] }],
    ['an account of another prefix', { vs_accounts: [makeAccount(3, 'cosmos')] }],
    ['null', { vs_accounts: null }],
  ])('refuses %s with error 400 and keeps the connection', async (_n, bad) => {
    const { ws } = await open()
    expect((await subscribe(ws, { vs_accounts: [X] })).type).toBe('subscribed')
    ws.send({ action: 'subscribe', ...bad })
    const reply = await ws.next()
    expect(reply.type).toBe('error')
    expect(reply.code).toBe(400)
    expect(ws.closed).toBeNull()
    expect((await subscribe(ws, {})).type).toBe('subscribed')
  })
})

describe('L5483 delivery: the events List Indexer Events gives for the block, at the block or the block before', () => {
  it('blocks 101-112 hold the account change of entry 16 at 109: the old account gets 105..109 events, the new one 109..112', async () => {
    const a = await open()
    const b = await open()
    const none = await open()
    const unfiltered = await open()
    expect((await subscribe(a.ws, { vs_accounts: [X] })).block).toBe('101')
    expect((await subscribe(b.ws, { vs_accounts: [Y] })).block).toBe('101')
    expect((await subscribe(none.ws, { vs_accounts: [] })).block).toBe('101')
    await subscribe(unfiltered.ws, {})
    await advance(112)
    const blocksA = await a.ws.blocks(12)
    const blocksB = await b.ws.blocks(12)
    const blocksN = await none.ws.blocks(12)
    const expected = Array.from({ length: 12 }, (_, i) => String(101 + i))
    expect(blocksA.map((x) => x.block)).toEqual(expected)
    expect(blocksB.map((x) => x.block)).toEqual(expected)
    for (const blk of blocksA)
      expect({ h: blk.block, events: blk.events }).toEqual({
        h: blk.block,
        events: await blockEvents(Number(blk.block), `vs_accounts=${X}`),
      })
    for (const blk of blocksB)
      expect({ h: blk.block, events: blk.events }).toEqual({
        h: blk.block,
        events: await blockEvents(Number(blk.block), `vs_accounts=${Y}`),
      })
    for (const blk of blocksN) expect(blk.events).toEqual([])
    const at109 = (list: any[]) =>
      list.find((x) => x.block === '109').events.filter((e: any) => e.vs_ids.includes('16'))
    expect(at109(blocksA).length).toBeGreaterThan(0)
    expect(at109(blocksB).length).toBeGreaterThan(0)
    const at110 = (list: any[]) =>
      list.find((x) => x.block === '110').events.filter((e: any) => e.vs_ids.includes('16'))
    expect(at110(blocksA)).toEqual([])
    expect(at110(blocksB).length).toBeGreaterThan(0)
    const all = await allEvents(api, '', at(112))
    const want = select(m, all, [X]).filter((e) => Number(e.height) > 100)
    expect(blocksA.flatMap((x) => x.events)).toEqual(want)
  })

  it('a replacing subscribe changes the delivery from the block after its acknowledgement', async () => {
    const { ws } = await open()
    await syncRecording(DB, SEG1, { to: 112 })
    await notifyProcessed(DB)
    const sub = await subscribe(ws, { vs_accounts: [makeAccount(77)] })
    expect(sub.block).toBe('113')
    const again = await subscribe(ws, { vs_accounts: [Y] })
    expect(again.block).toBe('113')
    await advance(116)
    const blocks = await ws.blocks(4)
    for (const blk of blocks) expect(blk.events).toEqual(await blockEvents(Number(blk.block), `vs_accounts=${Y}`))
    expect(blocks.some((x) => x.events.length > 0)).toBe(true)
  })
})
