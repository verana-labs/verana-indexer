// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// List Changes with a selector that matches none of 120 blocks that each hold an envelope: the catch-up of a client
// that was away costs the blocks it skips
import { startWorldApi } from './_contract'
import { CHANGES, get } from './_http'
import { BASE_HEIGHT, Chain, EVT, timelineUpTo } from './_scenario'
import { baseline, DID, ev } from './_world'

jest.setTimeout(600_000)

it('a selective selector over 120 blocks of other DIDs answers within 400 ms', async () => {
  const api = await startWorldApi(timelineUpTo(0), 'rv_speed_changes')
  try {
    const chain = new Chain(api, baseline(), BASE_HEIGHT)
    for (let i = 0; i < 120; i++) {
      await chain.step(
        (s) => {
          ev(s, DID.c).credentials[0].proof.ok = i % 2 === 1
        },
        { events: [EVT('ac', 'trigger_resolver', { vs_id: '4', vid: DID.c }, 100 + i)], fetches: [DID.c] }
      )
    }
    const t = Date.now()
    const res = await get(api, `${CHANGES}?fromBlock=${BASE_HEIGHT + 1}&dids=${DID.a}&channels=trust`)
    const ms = Date.now() - t
    expect({ status: res.status, blocks: res.json.blocks.length }).toEqual({ status: 200, blocks: 0 })
    expect(ms).toBeLessThan(400)
  } finally {
    await api.close()
  }
})
