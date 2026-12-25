import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import type { ApiFixture } from '../harness'
import { openVsFixture } from './fixture'

jest.setTimeout(120000)

let fx: ApiFixture

beforeAll(async () => {
  fx = await openVsFixture()
})
afterAll(async () => {
  await fx?.close()
})

describe('two entries holding one vid', () => {
  test('get by vid serves the entry with the lowest id, whichever acquired it first', async () => {
    const open = (await fx.t
      .db('vid_history')
      .whereNull('replaced_at')
      .orderBy('vs_id')
      .select('id', 'vs_id', 'vid', 'acquired_height')) as {
      id: string
      vs_id: string
      vid: string
      acquired_height: string
    }[]
    const [low, high] = open
    expect(Number(low.vs_id)).toBeLessThan(Number(high.vs_id))
    await fx.t
      .db('vid_history')
      .where('id', low.id)
      .update({ vid: high.vid, acquired_height: String(Number(high.acquired_height) + 1) })
    const reply = await fx.get(`/v5/verifiable-service/get?vid=${encodeURIComponent(high.vid)}`)
    expect(reply.status).toBe(200)
    expect(reply.json.verifiable_service.id).toBe(low.vs_id)
  })
})
