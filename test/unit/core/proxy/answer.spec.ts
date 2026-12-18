import { ProxyClient } from '../../../../src/core/proxy/client'
import { BASE, fakeTransport, json, never, segmentFor } from './helpers'

const make = (handler: Parameters<typeof fakeTransport>[0], extra: Record<string, unknown> = {}) => {
  const f = fakeTransport(handler)
  const client = new ProxyClient({
    segmentFor,
    urls: { c1: BASE },
    processedHeight: () => 1000,
    transport: f.transport,
    ...extra,
  })
  return { client, calls: f.calls }
}

describe('ProxyClient answer', () => {
  it('X4 a 2xx answer is the body', async () => {
    const { client } = make(() => json({ accreditations: [] }))
    expect(await client.answer('/ac/v1/beneficiaries?schema_id=1', 5)).toEqual({
      kind: 'ok',
      body: { accreditations: [] },
    })
  })

  it('X4 HTTP 400 and gRPC code 3 are a refusal with the node message', async () => {
    const a = make(() => json({ code: 3, message: 'verifier accreditation 14 is not active' }, 400))
    expect(await a.client.answer('/x', 5)).toEqual({
      kind: 'invalid',
      message: 'verifier accreditation 14 is not active',
    })
    const b = make(() => json({ code: 3, message: 'bad' }, 500))
    expect(await b.client.answer('/x', 5)).toEqual({ kind: 'invalid', message: 'bad' })
  })

  it('X4 HTTP 404 and gRPC code 5 are a not found with the node message', async () => {
    const { client } = make(() => json({ code: 5, message: 'credential schema 99 not found' }, 404))
    expect(await client.answer('/x', 5)).toEqual({ kind: 'notFound', message: 'credential schema 99 not found' })
  })

  it('X5 a pruned or future height is unavailable even when the node words it as an invalid argument', async () => {
    for (const message of [
      'height 3 is not available, lowest height is 10',
      'invalid height: cannot query with height in the future',
      'failed to load state at height 3; version does not exist',
      'height 99 must be less than or equal to the current blockchain height 50',
    ]) {
      const { client } = make(() => json({ code: 3, message }, 400))
      expect(await client.answer('/x', 5)).toEqual({ kind: 'unavailable' })
    }
  })

  it('X5 a failing, slow, unreachable or unparsable node is unavailable', async () => {
    expect(await make(() => json({ code: 13, message: 'internal' }, 500)).client.answer('/x', 5)).toEqual({
      kind: 'unavailable',
    })
    expect(await make(() => never(), { timeoutMs: 20 }).client.answer('/x', 5)).toEqual({ kind: 'unavailable' })
    expect(
      await make(() => {
        throw new Error('ECONNREFUSED')
      }).client.answer('/x', 5)
    ).toEqual({ kind: 'unavailable' })
    expect(await make(() => ({ status: 200, body: '<html>' })).client.answer('/x', 5)).toEqual({ kind: 'unavailable' })
  })

  it('X5 a refusal of the request does not open the breaker', async () => {
    const { client, calls } = make(() => json({ code: 3, message: 'no issuer' }, 400), { breakerThreshold: 2 })
    for (let i = 0; i < 6; i++) await client.answer(`/x?i=${i}`, 5)
    expect(calls.length).toBe(6)
  })

  it('X5 get still answers null for a refusal', async () => {
    const { client } = make(() => json({ code: 3, message: 'no issuer' }, 400))
    expect(await client.get('/x', 5)).toBeNull()
  })

  it('X5 a non-JSON 2xx answer is unavailable for answer, get and getOrNotFound', async () => {
    const { client } = make(() => ({ status: 200, body: '<html>' }))
    expect(await client.answer('/x', 5)).toEqual({ kind: 'unavailable' })
    expect(await client.get('/x', 5)).toBeNull()
    expect(await client.getOrNotFound('/x', 5)).toBeNull()
  })

  it('X5 a node that keeps answering 400 stays healthy and its breaker stays closed', async () => {
    const { client, calls } = make(() => json({ code: 3, message: 'no issuer' }, 400), { breakerThreshold: 1 })
    for (let i = 0; i < 4; i++)
      expect(await client.answer(`/x?i=${i}`, 5)).toEqual({ kind: 'invalid', message: 'no issuer' })
    expect(calls.length).toBe(4)
  })
})
