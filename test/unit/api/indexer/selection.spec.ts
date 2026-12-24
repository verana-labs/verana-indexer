import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import {
  type Filter,
  FilterError,
  filterCondition,
  filterOfParams,
  filterParams,
  isEmptyFilter,
  matches,
  NO_RESOLUTION,
  parseFilter,
  type Resolution,
  type RoutedItem,
} from '../../../../src/api/indexer/selection'

const account = (n: number, length = 20): string => toBech32('verana', new Uint8Array(length).fill(n))
const accounts = (count: number): string[] => Array.from({ length: count }, (_, i) => account(i + 1))

const fails = (fn: () => unknown, text?: string) => {
  expect(fn).toThrow(FilterError)
  if (text) expect(fn).toThrow(text)
}

const query = (input: Record<string, string>) => parseFilter(input, 'query')
const subscribe = (input: Record<string, unknown>) => parseFilter(input, 'subscribe')

describe('B40 B42 query strings', () => {
  test('no parameter is no filter, network=false is no network', () => {
    expect(isEmptyFilter(query({}))).toBe(true)
    expect(isEmptyFilter(query({ network: 'false' }))).toBe(true)
    expect(isEmptyFilter(query({ network: 'true' }))).toBe(false)
  })

  test('B42 an empty list is a given filter, not an error', () => {
    for (const name of ['vs_ids', 'vids', 'corporation_ids', 'exchange_ids', 'accounts']) {
      const f = query({ [name]: '' })
      expect(Object.values(f)).toEqual([[]])
      expect(isEmptyFilter(f)).toBe(false)
    }
  })

  test('lists are comma separated, duplicates drop, ids are canonical decimals', () => {
    expect(query({ vs_ids: '3,1,3', corporation_ids: '2,9' })).toEqual({
      vsIds: ['3', '1'],
      corporationIds: ['2', '9'],
    })
    expect(query({ corporation_id: '9223372036854775807' }).corporationId).toBe('9223372036854775807')
  })

  test('an id above 2^63-1 is valid and names nothing, in every entry point', () => {
    const big = '9223372036854775808'
    const max = '18446744073709551615'
    expect(query({ vs_ids: `1,${big},${max}` }).vsIds).toEqual(['1'])
    expect(query({ vs_ids: big }).vsIds).toEqual([])
    expect(query({ corporation_ids: `${big},2` }).corporationIds).toEqual(['2'])
    expect(query({ corporation_id: max })).toEqual({ corporationIds: [] })
    expect(query({ corporation_id: max, corporation_ids: '2' })).toEqual({ corporationIds: ['2'] })
    expect(subscribe({ vs_ids: [big], corporation_ids: [max] })).toEqual({ vsIds: [], corporationIds: [] })
    expect(subscribe({ corporation_id: big })).toEqual({ corporationIds: [] })
    expect(filterOfParams({ vs_ids: [big], corporation_id: max })).toEqual({ vsIds: [], corporationIds: [] })
    expect(isEmptyFilter(query({ corporation_id: big }))).toBe(false)
    fails(() => query({ vs_ids: '18446744073709551616' }), 'vs_ids')
  })

  test('B42 a malformed list is 400: empty entry, zero, leading zero, sign, word, too big', () => {
    for (const bad of ['1,,2', ',1', '1,', '0', '01', '-1', 'x', '1,x', '18446744073709551616']) {
      fails(() => query({ vs_ids: bad }), 'vs_ids')
      fails(() => query({ corporation_ids: bad }), 'corporation_ids')
    }
    for (const bad of ['', '0', '01', 'a']) fails(() => query({ corporation_id: bad }), 'corporation_id')
    fails(() => query({ vids: 'did:web:a,,did:web:b' }), 'vids')
  })

  test('A4 corporation_ids and accounts hold at most 64 entries, the other lists have no cap', () => {
    const ids = (n: number) => Array.from({ length: n }, (_, i) => String(i + 1)).join(',')
    expect(query({ corporation_ids: ids(64) }).corporationIds).toHaveLength(64)
    fails(() => query({ corporation_ids: ids(65) }), 'at most 64')
    expect(query({ accounts: accounts(64).join(',') }).accounts).toHaveLength(64)
    fails(() => query({ accounts: accounts(65).join(',') }), 'at most 64')
    expect(query({ vs_ids: ids(100) }).vsIds).toHaveLength(100)
    expect(query({ exchange_ids: ids(100) }).exchangeIds).toHaveLength(100)
  })

  test('exchange ids are lower case, accounts are lower case bech32 of 20 or 32 bytes', () => {
    expect(query({ exchange_ids: 'AbC,abc,X' }).exchangeIds).toEqual(['abc', 'x'])
    expect(query({ accounts: account(1).toUpperCase() }).accounts).toEqual([account(1)])
    expect(query({ accounts: account(2, 32) }).accounts).toEqual([account(2, 32)])
    for (const bad of ['verana1abc', account(1, 19), toBech32('cosmos', new Uint8Array(20)), 'x', `${account(1)},`]) {
      fails(() => query({ accounts: bad }), 'accounts')
    }
  })

  test('accounts parsed before are served again, and a bad one still fails every time', () => {
    const list = accounts(50).join(',')
    const first = query({ vs_accounts: list }).vsAccounts
    expect(query({ vs_accounts: list }).vsAccounts).toEqual(first)
    expect(query({ vs_accounts: account(3).toUpperCase() }).vsAccounts).toEqual([account(3)])
    for (let i = 0; i < 2; i++) fails(() => query({ vs_accounts: 'verana1abc' }), 'vs_accounts')
  })

  test('network is true or false only', () => {
    for (const bad of ['1', 'True', 'yes', '']) fails(() => query({ network: bad }), 'network')
  })

  test('an unknown parameter is refused, paging parameters pass', () => {
    fails(() => query({ foo: '1' }), 'foo')
    expect(query({ after_id: '4', limit: '3', after_block_height: '9' })).toEqual({})
  })

  test('the route parameters parse the same way and rebuild the filter', () => {
    const defs = filterParams()
    expect(defs.map((d) => d.name)).toEqual([
      'vs_ids',
      'vids',
      'vs_accounts',
      'corporation_id',
      'corporation_ids',
      'exchange_ids',
      'accounts',
      'network',
    ])
    const values = Object.fromEntries(defs.map((d) => [d.name, undefined as unknown]))
    values.vs_ids = defs[0].parse('1,2')
    values.network = defs[7].parse('true')
    expect(filterOfParams(values)).toEqual({ vsIds: ['1', '2'], network: true })
  })
})

describe('A6 W4 W6 subscribe messages', () => {
  test('every field is optional, action is not a filter field', () => {
    expect(subscribe({ action: 'subscribe' })).toEqual({})
    expect(isEmptyFilter(subscribe({ action: 'subscribe', network: false }))).toBe(true)
  })

  test('arrays of strings parse like the query lists', () => {
    expect(
      subscribe({
        action: 'subscribe',
        vs_ids: ['7', '8', '7'],
        vids: ['did:web:a'],
        corporation_id: '4',
        corporation_ids: ['5'],
        exchange_ids: ['AB'],
        accounts: [account(1).toUpperCase()],
        network: true,
      })
    ).toEqual({
      vsIds: ['7', '8'],
      vids: ['did:web:a'],
      corporationId: '4',
      corporationIds: ['5'],
      exchangeIds: ['ab'],
      accounts: [account(1)],
      network: true,
    })
  })

  test('B42 an empty array is a given filter', () => {
    expect(subscribe({ vs_ids: [], accounts: [] })).toEqual({ vsIds: [], accounts: [] })
  })

  test('types are strict: a number, null, a string for a list, a comma string, a string for network', () => {
    fails(() => subscribe({ vs_ids: [1] }), 'entry 1 must be a string')
    fails(() => subscribe({ vs_ids: [null] }), 'vs_ids')
    fails(() => subscribe({ vs_ids: '1' }), 'must be an array')
    fails(() => subscribe({ vs_ids: '1,2' }), 'must be an array')
    fails(() => subscribe({ vs_ids: null }), 'vs_ids')
    fails(() => subscribe({ corporation_id: 4 }), 'corporation_id')
    fails(() => subscribe({ corporation_id: ['4'] }), 'corporation_id')
    fails(() => subscribe({ corporation_ids: [4] }), 'corporation_ids')
    fails(() => subscribe({ network: 'true' }), 'network')
    fails(() => subscribe({ network: null }), 'network')
    fails(() => subscribe({ network: 1 }), 'network')
    fails(() => subscribe({ accounts: [account(1), 5] }), 'entry 2')
  })

  test('malformed values and unknown fields are refused', () => {
    fails(() => subscribe({ vs_ids: ['0'] }), 'vs_ids')
    fails(() => subscribe({ vs_ids: ['1', ''] }), 'entry 2')
    fails(() => subscribe({ accounts: ['verana1x'] }), 'accounts')
    fails(() => subscribe({ foo: 1 }), '"foo"')
    fails(() => subscribe({ limit: '3' }), '"limit"')
    fails(() => parseFilter(null as never, 'subscribe'))
    fails(() => parseFilter([] as never, 'subscribe'))
  })

  test('A4 more than 64 corporation_ids or accounts is refused, 64 is not', () => {
    const ids = (n: number) => Array.from({ length: n }, (_, i) => String(i + 1))
    expect(subscribe({ corporation_ids: ids(64) }).corporationIds).toHaveLength(64)
    fails(() => subscribe({ corporation_ids: ids(65) }), 'at most 64')
    fails(() => subscribe({ accounts: accounts(65) }), 'at most 64')
    expect(subscribe({ vs_ids: ids(200) }).vsIds).toHaveLength(200)
  })
})

const item = (over: Partial<RoutedItem> = {}): RoutedItem => ({
  id: '1',
  height: 10,
  signer: null,
  corporationId: null,
  vsIds: [],
  corporationIds: [],
  corpAll: false,
  vidRefs: [],
  accounts: [],
  exchangeId: null,
  network: false,
  ...over,
})

describe('B40 selection rules in memory', () => {
  test('rule 3 no filter selects every event', () => {
    expect(matches(item(), {})).toBe(true)
    expect(matches(item({ network: true }), { network: false })).toBe(true)
  })

  test('vs_ids selects events linked to one of them', () => {
    const f: Filter = { vsIds: ['7', '9'] }
    expect(matches(item({ vsIds: ['9'] }), f)).toBe(true)
    expect(matches(item({ vsIds: ['8'] }), f)).toBe(false)
    expect(matches(item(), f)).toBe(false)
  })

  test('rule 4 an empty list matches nothing, also next to other filters of its branch', () => {
    expect(matches(item({ vsIds: ['7'] }), { vsIds: [] })).toBe(false)
    expect(matches(item({ network: true }), { vsIds: [] })).toBe(false)
    expect(matches(item({ vsIds: ['7'] }), { vsIds: [], vids: [] })).toBe(false)
    expect(matches(item({ corporationId: '4' }), { corporationIds: [] })).toBe(false)
  })

  test('rule 4 an empty list in one branch empties the intersection', () => {
    const i = item({ vsIds: ['7'], corporationIds: ['4'] })
    expect(matches(i, { vsIds: ['7'], corporationIds: [] })).toBe(false)
    expect(matches(i, { vsIds: [], corporationId: '4' })).toBe(false)
  })

  test('rule 4 an empty exchange_ids or accounts adds nothing and does not empty the rest', () => {
    const i = item({ vsIds: ['7'], exchangeId: 'AB', accounts: [account(1)] })
    expect(matches(i, { vsIds: ['7'], exchangeIds: [], accounts: [] })).toBe(true)
    expect(matches(i, { exchangeIds: [] })).toBe(false)
    expect(matches(i, { accounts: [] })).toBe(false)
  })

  test('rule 1 both branches must match', () => {
    const f: Filter = { vsIds: ['7'], corporationId: '4' }
    expect(matches(item({ vsIds: ['7'], corporationIds: ['4'] }), f)).toBe(true)
    expect(matches(item({ vsIds: ['7'], corporationIds: ['5'] }), f)).toBe(false)
    expect(matches(item({ vsIds: ['8'], corporationIds: ['4'] }), f)).toBe(false)
  })

  test('the corporation branch is the union of corporation_id and corporation_ids, acting corporation included', () => {
    const f: Filter = { corporationId: '4', corporationIds: ['5', '6'] }
    expect(matches(item({ corporationId: '4' }), f)).toBe(true)
    expect(matches(item({ corporationIds: ['6'] }), f)).toBe(true)
    expect(matches(item({ corporationId: '7', corporationIds: ['8'] }), f)).toBe(false)
  })

  test('rule 2 exchange_ids compare in lower case and add their events', () => {
    const f: Filter = { vsIds: ['7'], exchangeIds: ['ab'] }
    expect(matches(item({ exchangeId: 'AB' }), f)).toBe(true)
    expect(matches(item({ exchangeId: 'cd' }), f)).toBe(false)
    expect(matches(item({ vsIds: ['7'] }), f)).toBe(true)
  })

  test('rule 2 accounts match the stored accounts only', () => {
    const f: Filter = { accounts: [account(1)] }
    expect(matches(item({ accounts: [account(2), account(1)] }), f)).toBe(true)
    expect(matches(item({ signer: account(1) }), f)).toBe(false)
    expect(matches(item({ signer: account(3), accounts: [account(2)] }), f)).toBe(false)
  })

  test('rule 2 network=true alone selects only network events, and adds them to a branch', () => {
    expect(matches(item({ network: true }), { network: true })).toBe(true)
    expect(matches(item({ vsIds: ['7'] }), { network: true })).toBe(false)
    expect(matches(item({ network: true }), { vsIds: ['7'], network: true })).toBe(true)
    expect(matches(item({ vsIds: ['7'] }), { vsIds: ['7'], network: true })).toBe(true)
    expect(matches(item({ network: true }), { vsIds: ['7'], network: false })).toBe(false)
  })
})

describe('B40 read-time expansion through a resolution', () => {
  const resolution: Resolution = {
    vsOwners: [{ entry: '7', corporation: '4', from: 5 }],
    vidRows: [
      { ref: '1', entry: '7', vid: 'did:a', from: 5, to: 20, owner: { corporation: '4', from: 5 } },
      { ref: '2', entry: '8', vid: 'did:a', from: 30, to: null, owner: { corporation: '6', from: 30 } },
    ],
    accountRows: [],
    corporationEntries: ['7', '9'],
  }

  test('a corporation matches events linked to an entry it owns', () => {
    expect(matches(item({ vsIds: ['9'] }), { corporationId: '4' }, resolution)).toBe(true)
    expect(matches(item({ vsIds: ['10'] }), { corporationId: '4' }, resolution)).toBe(false)
    expect(matches(item({ vsIds: ['9'] }), { corporationId: '4' }, NO_RESOLUTION)).toBe(false)
  })

  test('a corp_all event is linked to the entries the corporation owns from their creation block', () => {
    const all = item({ corpAll: true, corporationIds: ['4'], height: 10 })
    expect(matches(all, { vsIds: ['7'] }, resolution)).toBe(true)
    expect(matches({ ...all, height: 4 }, { vsIds: ['7'] }, resolution)).toBe(false)
    expect(matches(all, { vsIds: ['8'] }, { ...resolution, vsOwners: [], vidRows: [] })).toBe(false)
    expect(matches({ ...all, corpAll: false }, { vsIds: ['7'] }, resolution)).toBe(false)
  })

  test('a vid matches events linked to an entry that held it at the event block, window ends included', () => {
    const f: Filter = { vids: ['did:a'] }
    expect(matches(item({ vsIds: ['7'], height: 5 }), f, resolution)).toBe(true)
    expect(matches(item({ vsIds: ['7'], height: 20 }), f, resolution)).toBe(true)
    expect(matches(item({ vsIds: ['7'], height: 21 }), f, resolution)).toBe(false)
    expect(matches(item({ vsIds: ['7'], height: 4 }), f, resolution)).toBe(false)
    expect(matches(item({ vsIds: ['8'], height: 29 }), f, resolution)).toBe(false)
    expect(matches(item({ vsIds: ['8'], height: 1000 }), f, resolution)).toBe(true)
  })

  test('a vid matches the events that reference its history row', () => {
    expect(matches(item({ vidRefs: ['2'], height: 1 }), { vids: ['did:a'] }, resolution)).toBe(true)
    expect(matches(item({ vidRefs: ['3'], height: 1 }), { vids: ['did:a'] }, resolution)).toBe(false)
  })

  test('L5352 vs_accounts matches events of an entry that held the account at the event block or the block before', () => {
    const held: Resolution = {
      ...NO_RESOLUTION,
      accountRows: [{ entry: '7', account: 'verana1x', from: 10, until: 19, owner: { corporation: '4', from: 5 } }],
    }
    const f: Filter = { vsAccounts: ['verana1x'] }
    expect(matches(item({ vsIds: ['7'], height: 9 }), f, held)).toBe(false)
    expect(matches(item({ vsIds: ['7'], height: 10 }), f, held)).toBe(true)
    expect(matches(item({ vsIds: ['7'], height: 20 }), f, held)).toBe(true)
    expect(matches(item({ vsIds: ['7'], height: 21 }), f, held)).toBe(false)
    expect(matches(item({ vsIds: ['8'], height: 15 }), f, held)).toBe(false)
    expect(matches(item({ corpAll: true, corporationIds: ['4'], height: 15 }), f, held)).toBe(true)
    expect(matches(item({ corpAll: true, corporationIds: ['4'], height: 21 }), f, held)).toBe(false)
    expect(matches(item({ vsIds: ['7'], height: 15 }), f, NO_RESOLUTION)).toBe(false)
  })

  test('an empty vs_accounts is a given entry filter that matches nothing', () => {
    expect(matches(item({ vsIds: ['7'] }), { vsAccounts: [] }, NO_RESOLUTION)).toBe(false)
    expect(matches(item({ vsIds: ['7'] }), { vsAccounts: [], vsIds: ['7'] }, NO_RESOLUTION)).toBe(true)
    expect(filterCondition({ vsAccounts: [] })?.sql).toContain('false')
  })

  test('without a resolver only direct columns match', () => {
    expect(matches(item({ vsIds: ['7'] }), { vids: ['did:a'] }, NO_RESOLUTION)).toBe(false)
    expect(matches(item({ vsIds: ['7'] }), { vsIds: ['7'] }, NO_RESOLUTION)).toBe(true)
  })
})

describe('vs_accounts parameter', () => {
  test('L5352 up to 10,000 accounts, the 64 cap stays on accounts', () => {
    expect(query({ vs_accounts: accounts(200).join(',') }).vsAccounts).toHaveLength(200)
    const many = (count: number): string[] =>
      Array.from({ length: count }, (_, i) =>
        toBech32(
          'verana',
          new Uint8Array(20).fill(0).map((_v, j) => (j === 0 ? i % 256 : j === 1 ? i >> 8 : 7))
        )
      )
    expect(subscribe({ vs_accounts: many(10_000) }).vsAccounts).toHaveLength(10_000)
    fails(() => subscribe({ vs_accounts: many(10_001) }), 'at most 10000')
    fails(() => subscribe({ accounts: accounts(65) }), 'at most 64')
    expect(query({ vs_accounts: '' }).vsAccounts).toEqual([])
    fails(() => query({ vs_accounts: 'nope' }), 'vs_accounts')
  })
})

describe('SQL condition', () => {
  test('no filter has no condition, an empty list is false', () => {
    expect(filterCondition({})).toBeNull()
    expect(filterCondition({ network: false })).toBeNull()
    expect(filterCondition({ vsIds: [] })?.sql).toContain('false')
  })

  test('values travel as bindings, never in the text', () => {
    const c = filterCondition({ exchangeIds: ["x'); drop table activity_items;--"] })
    expect(c?.sql).not.toContain('drop')
    expect(c?.bindings).toHaveLength(1)
  })
})

describe('selection in memory over many filters and events', () => {
  let seed = 7
  const next = (n: number): number => {
    seed = (seed * 1103515245 + 12345) % 2147483648
    return seed % n
  }
  const pick = (pool: string[]): string[] => pool.filter(() => next(3) === 0)
  const maybe = <T>(value: () => T): T | undefined => (next(2) === 0 ? value() : undefined)

  const ids = ['1', '2', '3', '4', '5']
  const exchanges = ['ab', 'cd', 'ef']
  const people = [account(1), account(2), account(3)]
  const resolution: Resolution = { ...NO_RESOLUTION, corporationEntries: ['2', '5'] }

  const reference = (it: RoutedItem, f: Filter, res: Resolution): boolean => {
    const entryGiven = f.vsIds !== undefined
    const corporationGiven = f.corporationId !== undefined || f.corporationIds !== undefined
    if (!entryGiven && !corporationGiven && !f.exchangeIds && !f.accounts && f.network !== true) return true
    const wanted = [...(f.corporationId === undefined ? [] : [f.corporationId]), ...(f.corporationIds ?? [])]
    const entry = entryGiven && it.vsIds.some((v) => (f.vsIds ?? []).includes(v))
    const corporation =
      corporationGiven &&
      ((it.corporationId !== null && wanted.includes(it.corporationId)) ||
        it.corporationIds.some((v) => wanted.includes(v)) ||
        it.vsIds.some((v) => res.corporationEntries.includes(v)))
    if ((entryGiven || corporationGiven) && (!entryGiven || entry) && (!corporationGiven || corporation)) return true
    if (f.exchangeIds && it.exchangeId !== null && f.exchangeIds.includes(it.exchangeId.toLowerCase())) return true
    if (f.accounts?.some((a) => it.accounts.includes(a))) return true
    return f.network === true && it.vsIds.length === 0 && !it.corpAll
  }

  test('every branch picks the events it picked before the sets were built once per filter', () => {
    const items: RoutedItem[] = Array.from({ length: 300 }, () =>
      item({
        vsIds: pick(ids),
        corporationId: maybe(() => ids[next(ids.length)]) ?? null,
        corporationIds: pick(ids),
        corpAll: next(4) === 0,
        exchangeId: maybe(() => exchanges[next(3)].toUpperCase()) ?? null,
        accounts: pick(people),
        network: next(3) === 0,
      })
    )
    let picked = 0
    for (let n = 0; n < 200; n++) {
      const f: Filter = {
        vsIds: maybe(() => pick(ids)),
        corporationId: maybe(() => ids[next(ids.length)]),
        corporationIds: maybe(() => pick(ids)),
        exchangeIds: maybe(() => pick(exchanges)),
        accounts: maybe(() => pick(people)),
        network: maybe(() => next(2) === 0),
      }
      for (const key of Object.keys(f) as (keyof Filter)[]) if (f[key] === undefined) delete f[key]
      for (const it of items) {
        const expected = reference(it, f, resolution)
        if (expected) picked++
        expect(matches(it, f, resolution)).toBe(expected)
      }
    }
    expect(picked).toBeGreaterThan(1000)
  })

  test('a filter with many entries answers each event without rebuilding its lists', () => {
    const many = Array.from({ length: 200_000 }, (_, i) => String(i + 1))
    const f: Filter = { vsIds: many, exchangeIds: many.map((v) => `x${v}`), accounts: many.map((v) => `a${v}`) }
    const it = item({ vsIds: ['5000000'], exchangeId: 'none', accounts: ['b'] })
    matches(it, f)
    const start = process.hrtime.bigint()
    for (let i = 0; i < 1000; i++) matches(it, f)
    expect(Number(process.hrtime.bigint() - start) / 1e6).toBeLessThan(200)
  })
})
