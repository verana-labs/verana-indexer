// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-TRUST-1 the cache: a value is reused only for the block it was derived at, at the head and at a pinned block
import { overrideOpenResolver } from '../../helper/trust_open'
import type { Api } from '../m1b/_harness'
import { advance, startWorldApi } from './_contract'
import { at, get } from './_http'
import { HEAD, listWorld, snapshot, timeline } from './_world'

jest.setTimeout(120_000)

const LIST = '/v5/verifiable-service/list?trusted=true'
let api: Api
let calls: { trusted: string[]; names: string[] }

beforeAll(async () => {
  const s = listWorld()
  api = await startWorldApi(
    timeline([snapshot(HEAD - 1, s), snapshot(HEAD, s)], { firstHeight: HEAD - 1, head: HEAD }),
    'trust_cache'
  )
  overrideOpenResolver(async () => {
    const entry = async (id: string) => ({ currentVid: `did:web:${id}.test` })
    return {
      cx: { entry },
      trustedOf: async (id: string) => {
        calls.trusted.push(id)
        return Number(id) % 2 === 0
      },
      namesOf: async (id: string) => {
        calls.names.push(id)
        return null
      },
    } as any
  })
})
afterAll(async () => {
  overrideOpenResolver(null)
  await api?.close()
})
beforeEach(() => {
  calls = { trusted: [], names: [] }
})

describe('head cache', () => {
  it('a second read at the head evaluates no entry again', async () => {
    const first = await get(api, LIST)
    const evaluated = calls.trusted.length
    expect(evaluated).toBeGreaterThan(0)
    const second = await get(api, LIST)
    expect(calls.trusted.length).toBe(evaluated)
    expect(second.json.verifiable_services).toEqual(first.json.verifiable_services)
  })

  it('requests at one pinned block behind the head evaluate each candidate once, answer as evaluated directly, and leave the head values alone', async () => {
    const VS = '/v5/verifiable-service/list'
    const ids = (res: Awaited<ReturnType<typeof get>>): string[] =>
      res.json.verifiable_services.map((r: any) => String(r.id))
    const pinned = at(HEAD - 1)
    await get(api, LIST)
    calls = { trusted: [], names: [] }
    const all = ids(await get(api, VS, pinned))
    const even = all.filter((id) => Number(id) % 2 === 0)
    expect(even.length).toBeGreaterThan(0)
    expect(ids(await get(api, LIST, pinned))).toEqual(even)
    expect(ids(await get(api, LIST, pinned))).toEqual(even)
    expect(ids(await get(api, `${VS}?trusted=false`, pinned))).toEqual(all.filter((id) => !even.includes(id)))
    expect(ids(await get(api, `${VS}?q=did:web:4`, pinned))).toEqual(all.filter((id) => id === '4'))
    expect(calls.trusted.length).toBeGreaterThan(0)
    expect(new Set(calls.trusted).size).toBe(calls.trusted.length)
    calls = { trusted: [], names: [] }
    await get(api, LIST)
    expect(calls.trusted).toEqual([])
  })

  it('a new block gives new values: nothing of the earlier block is reused', async () => {
    await get(api, LIST)
    calls = { trusted: [], names: [] }
    await advance(api, snapshot(HEAD + 1, listWorld()))
    await get(api, LIST)
    expect(calls.trusted.length).toBeGreaterThan(0)
  })
})
