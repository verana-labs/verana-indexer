// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Corporation.spendable_balance (spec L1432, L1945): proxied from the node on every Get and List row, every page,
// null when the node cannot answer for the response block.
import { startApi } from '../m1b/_harness'
import { close, expectOk, type Fx, fresh, get, getAt, open, pages } from './_fixture'

jest.setTimeout(300_000)

const CO = '/v5/corporation'
let fx: Fx
let corps: any[] = []

const COINS = { ibc1: '5', uatom: '30', uvna: '1000000', ucoin: '7', zdenom: '9' }
const WANT = Object.entries(COINS)
  .sort((a, b) => (a[0] < b[0] ? -1 : 1))
  .map(([denom, amount]) => ({ denom, amount }))

beforeAll(async () => {
  fx = await open('spendable')
  corps = await pages(fx, `${CO}/list`, 'corporations')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

beforeEach(async () => {
  fx.node.reset()
  await fresh(fx)
})

const policy = (id: string): string => corps.find((c) => c.id === id).policy_address

describe('L1945 Get', () => {
  it('serves every denom of the balance, joining the pages of the node, sorted by denom', async () => {
    fx.node.setBalance(policy('4'), COINS)
    const c = expectOk(await getAt(fx, `${CO}/get/4`)).corporation
    expect(c.spendable_balance).toEqual(WANT)
    expect(fx.node.calls.filter((x) => x.route === 'bank_all' && x.key === policy('4')).length).toBeGreaterThanOrEqual(
      3
    )
  })

  it('follows next_key to the end: 45 denoms are 23 pages, more than any fixed bound', async () => {
    const many = Object.fromEntries(
      Array.from({ length: 45 }, (_, i) => [`d${String(i).padStart(2, '0')}`, String(i + 1)])
    )
    fx.node.setBalance(policy('4'), many)
    const c = expectOk(await getAt(fx, `${CO}/get/4`)).corporation
    expect(c.spendable_balance).toEqual(Object.entries(many).map(([denom, amount]) => ({ denom, amount })))
    expect(fx.node.calls.filter((x) => x.route === 'bank_all' && x.key === policy('4')).length).toBe(23)
  })

  it('a denom the node lists with a zero amount is left out, unlike the funding account of Check VS Account Message', async () => {
    fx.node.setBalance(policy('4'), { uvna: '0', uatom: '5' })
    const c = expectOk(await getAt(fx, `${CO}/get/4`)).corporation
    expect(c.spendable_balance).toEqual([{ denom: 'uatom', amount: '5' }])
  })

  it('an account the node knows with no balance is [], not null', async () => {
    const c = expectOk(await getAt(fx, `${CO}/get/5`)).corporation
    expect(c.spendable_balance).toEqual([])
  })

  it('the node is asked at the response block (x-cosmos-block-height)', async () => {
    fx.node.setBalance(policy('4'), COINS)
    expectOk(await getAt(fx, `${CO}/get/4`, 500))
    const heights = fx.node.calls.filter((x) => x.route === 'bank_all' && x.key === policy('4')).map((x) => x.height)
    expect(heights.length).toBeGreaterThan(0)
    expect(new Set(heights)).toEqual(new Set(['500']))
  })

  it('a different block asks the node again and serves its answer', async () => {
    fx.node.setBalance(policy('4'), { uvna: '1' })
    expect(expectOk(await getAt(fx, `${CO}/get/4`, 400)).corporation.spendable_balance).toEqual([
      { denom: 'uvna', amount: '1' },
    ])
    fx.node.setBalance(policy('4'), { uvna: '2' })
    expect(expectOk(await getAt(fx, `${CO}/get/4`, 401)).corporation.spendable_balance).toEqual([
      { denom: 'uvna', amount: '2' },
    ])
  })

  it.each(['error', 'notfound'] as const)('the node answers %s: null with HTTP 200', async (mode) => {
    fx.node.setBalance(policy('4'), COINS)
    fx.node.bankMode.set(policy('4'), mode)
    const body = expectOk(await getAt(fx, `${CO}/get/4`))
    expect(body.corporation.spendable_balance).toBeNull()
    expect(body.corporation.id).toBe('4')
  })

  it('a page that fails after the first leaves null, never a partial list', async () => {
    fx.node.setBalance(policy('4'), COINS)
    fx.node.failLaterPages = true
    expect(expectOk(await getAt(fx, `${CO}/get/4`)).corporation.spendable_balance).toBeNull()
  })

  it('a pruned block is null, a block the node holds is served', async () => {
    fx.node.setBalance(policy('4'), COINS)
    fx.node.lowest = 600
    expect(expectOk(await getAt(fx, `${CO}/get/4`, 500)).corporation.spendable_balance).toBeNull()
    expect(expectOk(await getAt(fx, `${CO}/get/4`, 700)).corporation.spendable_balance).toEqual(WANT)
  })

  it('a node that does not answer in time leaves null with HTTP 200', async () => {
    fx.node.bankMode.set(policy('4'), 'hang')
    const t = Date.now()
    expect(expectOk(await getAt(fx, `${CO}/get/4`)).corporation.spendable_balance).toBeNull()
    expect(Date.now() - t).toBeLessThan(15_000)
  })

  it('with no node configured the field is null', async () => {
    const bare = await startApi(fx.db)
    try {
      expect(expectOk(await get(bare, `${CO}/get/4`)).corporation.spendable_balance).toBeNull()
    } finally {
      await bare.close()
    }
  })
})

describe('L1945 List: the object of Get on every row', () => {
  it('every row carries the balance of its own policy account', async () => {
    for (const [i, c] of corps.entries())
      fx.node.setBalance(c.policy_address, { uvna: String(1000 + i), uatom: String(i + 1) })
    const rows = await pages(fx, `${CO}/list`, 'corporations')
    expect(rows.length).toBe(56)
    for (const r of rows) {
      const i = corps.findIndex((c) => c.id === r.id)
      expect({ id: r.id, b: r.spendable_balance }).toEqual({
        id: r.id,
        b: [
          { denom: 'uatom', amount: String(i + 1) },
          { denom: 'uvna', amount: String(1000 + i) },
        ],
      })
    }
  })

  it('a row the node cannot answer is null and the others are served', async () => {
    for (const c of corps) fx.node.setBalance(c.policy_address, { uvna: '5' })
    fx.node.bankMode.set(policy('9'), 'error')
    const rows = await pages(fx, `${CO}/list`, 'corporations')
    for (const r of rows)
      expect({ id: r.id, b: r.spendable_balance }).toEqual({
        id: r.id,
        b: r.id === '9' ? null : [{ denom: 'uvna', amount: '5' }],
      })
  })

  it('a row whose node call hangs is null and the page still answers within the deadline', async () => {
    for (const c of corps) fx.node.setBalance(c.policy_address, { uvna: '5' })
    fx.node.bankMode.set(policy('9'), 'hang')
    const t = Date.now()
    const rows = await pages(fx, `${CO}/list`, 'corporations')
    expect(Date.now() - t).toBeLessThan(25_000)
    expect(rows.find((r) => r.id === '9').spendable_balance).toBeNull()
    expect(rows.filter((r) => r.id !== '9').every((r) => Array.isArray(r.spendable_balance))).toBe(true)
  })

  it('a page of 56 rows with a slow node is served whole: no row is null for want of time', async () => {
    for (const c of corps) fx.node.setBalance(c.policy_address, COINS)
    fx.node.delayMs = 40
    const rows = await pages(fx, `${CO}/list`, 'corporations')
    expect(rows.filter((r) => r.spendable_balance === null)).toEqual([])
    expect(rows.every((r) => r.spendable_balance.length === 5)).toBe(true)
  })

  it('the node is asked once per row and block, at the response block of the list', async () => {
    for (const c of corps) fx.node.setBalance(c.policy_address, { uvna: '5' })
    const listed = expectOk(await getAt(fx, `${CO}/list?limit=1024`, 800)).corporations
    const asked = fx.node.calls.filter((x) => x.route === 'bank_all')
    expect(listed.length).toBe(49)
    expect(new Set(asked.map((x) => x.key))).toEqual(new Set(listed.map((r: any) => r.policy_address)))
    expect(asked.length).toBe(listed.length)
    expect(new Set(asked.map((x) => x.height))).toEqual(new Set(['800']))
  })
})

describe('L1945 the proxied value is never indexed', () => {
  it('Get Corporation History carries no spendable_balance in changes or previous', async () => {
    fx.node.setBalance(policy('4'), COINS)
    const hist = expectOk(await getAt(fx, `${CO}/history/4?limit=1024`)).activity
    expect(hist.length).toBeGreaterThan(0)
    for (const i of hist) {
      expect(Object.hasOwn(i.changes, 'spendable_balance')).toBe(false)
      expect(Object.hasOwn(i.previous, 'spendable_balance')).toBe(false)
    }
  })
})
