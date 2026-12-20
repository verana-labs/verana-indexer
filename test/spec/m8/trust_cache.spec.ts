// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-TRUST-1 the head cache: a value is reused only for the block it was derived at; a past block evaluates directly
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

  it('a past block is evaluated directly each time and leaves the head values alone', async () => {
    await get(api, LIST)
    calls = { trusted: [], names: [] }
    await get(api, LIST, at(HEAD - 1))
    const once = calls.trusted.length
    expect(once).toBeGreaterThan(0)
    await get(api, LIST, at(HEAD - 1))
    expect(calls.trusted.length).toBe(2 * once)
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
