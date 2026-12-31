// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-TRQP-QRY-1/-2 evaluated time and block: context.time, At-Block-Height, the 400 cases
import type { Api } from '../m1b/_harness'
import { startWorldApi } from '../m8/_contract'
import { at, expectProblem, get } from '../m8/_http'
import { after, clone, sameInstant, snapshot, T, timeline, VPR } from '../m8/_world'
import { authorization, body, matrixWorld, recognition, resource } from './_kit'
import { authorize } from './_oracle'

jest.setTimeout(120_000)

const FIRST = 60
const CHANGE = 80
const LAST = 100
const GENESIS = T(5)

const m = matrixWorld()
const before = m.state
const okEntry = m.variants[0]
// the DID of the ok entry is held from the first block, so the CURRENT-only match holds at every height
for (const v of before.services.find((x) => x.id === okEntry.entryId)?.vids ?? [])
  if (v.vid === okEntry.did) v.acquiredHeight = FIRST
const later = clone(before)
const okCorp = later.corporations.find((c) => c.vsId === okEntry.entryId)
if (okCorp?.deposit) okCorp.deposit.excluded = true
// an excluded deposit bars every accreditation of the corporation
for (const a of later.accreditations.filter((x) => x.vsId === okEntry.entryId)) {
  a.accreditationState = 'BARRED'
  a.recognized = false
}
const stateAt = (h: number) => (h >= CHANGE ? later : before)

let api: Api
beforeAll(async () => {
  api = await startWorldApi(
    timeline([snapshot(FIRST, before), snapshot(CHANGE, later), snapshot(LAST, later)], {
      head: LAST,
      firstHeight: FIRST,
      genesisTime: GENESIS,
    }),
    'trqp_time'
  )
})
afterAll(async () => {
  await api?.close()
})

const ask = (over: Record<string, unknown> = {}, headers: Record<string, string> = {}) =>
  authorization(
    api,
    body({ entity_id: okEntry.did, action: 'grant_issue', resource: resource(m.schemaIds[0]), ...over }),
    headers
  )
const expected = (h: number) =>
  authorize(
    stateAt(h),
    VPR,
    h,
    body({ entity_id: okEntry.did, action: 'grant_issue', resource: resource(m.schemaIds[0]) }) as any,
    {}
  )
const withTime = (time: unknown) => ask({ context: { time } })

describe('the answer is the state of the evaluated block, judged at its time', () => {
  it('without time and header: the last processed block', async () => {
    const res = await ask()
    expect(res.json.verana.evaluated_block).toBe(String(LAST))
    expect(sameInstant(res.json.time_evaluated, T(LAST))).toBe(true)
    expect(res.json).not.toHaveProperty('time_requested')
    expect(res.json.authorized).toBe(expected(LAST).authorized)
  })

  it('context.time: the last block at or before it, whatever the sub-second part', async () => {
    const t = T(CHANGE - 1)
    for (const [time, h] of [
      [t, CHANGE - 1],
      [T(CHANGE), CHANGE],
      [T(CHANGE).replace('Z', '.000Z'), CHANGE],
    ] as const) {
      const res = await withTime(time)
      expect(res.status).toBe(200)
      expect(res.json.verana.evaluated_block).toBe(String(h))
      expect(res.json.authorized).toBe(expected(h).authorized)
    }
  })

  it('a time between two blocks takes the earlier block; time_evaluated is its time, time_requested the text sent', async () => {
    const t = after(CHANGE, 3)
    const res = await withTime(t)
    expect(res.json.verana.evaluated_block).toBe(String(CHANGE))
    expect(sameInstant(res.json.time_evaluated, T(CHANGE))).toBe(true)
    expect(res.json.time_requested).toBe(t)
  })

  it('the state changes between the two blocks: the earlier one answers as before, the later as after', async () => {
    const a = await withTime(T(CHANGE - 1))
    const b = await withTime(T(CHANGE))
    expect(a.json.verana.corporation_barred).toBe(false)
    expect(b.json.verana.corporation_barred).toBe(true)
  })

  it('a time after the last block takes the last block; time_requested is the text sent', async () => {
    const t = '2099-01-01T00:00:00Z'
    const res = await withTime(t)
    expect(res.json.verana.evaluated_block).toBe(String(LAST))
    expect(res.json.time_requested).toBe(t)
    expect(sameInstant(res.json.time_evaluated, T(LAST))).toBe(true)
  })

  it('time_requested echoes fractional seconds verbatim', async () => {
    const t = '2026-03-01T00:08:20.123456789Z'
    const res = await withTime(t)
    expect(res.json.time_requested).toBe(t)
    expect(res.json.verana.evaluated_block).toBe('83')
  })

  it('a window that opens or closes between the block time and the requested time is judged at the block time', async () => {
    const res = await withTime(T(LAST).replace(/Z$/, '.900Z'))
    expect(res.json.verana.evaluated_block).toBe(String(LAST))
    expect(sameInstant(res.json.time_evaluated, T(LAST))).toBe(true)
  })

  it('the same rule on Recognition', async () => {
    const a = await recognition(api, {
      authority_id: DID_C2,
      entity_id: DID_C,
      action: 'issue',
      resource: resource(40),
      context: { time: T(CHANGE - 1) },
    })
    expect(a.json.verana.evaluated_block).toBe(String(CHANGE - 1))
    expect(sameInstant(a.json.time_evaluated, T(CHANGE - 1))).toBe(true)
  })
})

const DID_C = 'did:web:c.test'
const DID_C2 = 'did:web:c2.test'

describe('a time before the first indexed block', () => {
  it('at or after the genesis time: the first block answers, time_evaluated is its time, time_requested the text sent', async () => {
    const t = T(20)
    const res = await withTime(t)
    expect(res.status).toBe(200)
    expect(res.json.verana.evaluated_block).toBe(String(FIRST))
    expect(sameInstant(res.json.time_evaluated, T(FIRST))).toBe(true)
    expect(res.json.time_requested).toBe(t)
  })

  it('exactly at the genesis time: the first block', async () => {
    expect((await withTime(GENESIS)).json.verana.evaluated_block).toBe(String(FIRST))
  })

  it('strictly before the genesis time: 400', async () => {
    expectProblem(await withTime(T(2)), 400)
  })
})

describe('At-Block-Height', () => {
  it('selects the block exactly, time_requested absent', async () => {
    const res = await ask({}, at(CHANGE - 1))
    expect(res.json.verana.evaluated_block).toBe(String(CHANGE - 1))
    expect(sameInstant(res.json.time_evaluated, T(CHANGE - 1))).toBe(true)
    expect(res.json).not.toHaveProperty('time_requested')
    expect(res.json.verana.corporation_barred).toBe(false)
  })

  it('the first and last blocks are accepted', async () => {
    expect((await ask({}, at(FIRST))).status).toBe(200)
    expect((await ask({}, at(LAST))).status).toBe(200)
  })

  it.each([
    ['below the first indexed block', String(FIRST - 1)],
    ['above the last block', String(LAST + 1)],
    ['zero', '0'],
    ['negative', '-1'],
    ['a decimal', '1.5'],
    ['text', 'abc'],
    ['empty', ''],
  ])('%s is 400', async (_n, v) => {
    expectProblem(await ask({}, { 'At-Block-Height': v }), 400)
  })

  it('header and context.time together: 400, also when the header is invalid', async () => {
    expectProblem(await ask({ context: { time: T(70) } }, at(70)), 400)
    expectProblem(await ask({ context: { time: T(70) } }, { 'At-Block-Height': 'abc' }), 400)
  })

  it('the header applies when context carries other keys but no time', async () => {
    const res = await ask({ context: { locator: 'x' } }, at(CHANGE - 1))
    expect(res.json.verana.evaluated_block).toBe(String(CHANGE - 1))
  })

  it('Recognition takes the header too', async () => {
    const r = await recognition(
      api,
      { authority_id: DID_C2, entity_id: DID_C, action: 'issue', resource: resource(40) },
      at(FIRST + 1)
    )
    expect(r.json.verana.evaluated_block).toBe(String(FIRST + 1))
  })

  it('the Profile ignores it, an invalid value included', async () => {
    expect((await get(api, '/v5/trqp/v2/profile', { 'At-Block-Height': 'abc' })).status).toBe(200)
    expect((await get(api, '/v5/trqp/v2/profile', at(1))).status).toBe(200)
  })
})

describe('context.time must be an RFC 3339 UTC date-time with Z', () => {
  it.each([
    ['an offset', '2026-03-01T00:08:00+00:00'],
    ['a negative offset', '2026-03-01T00:08:00-02:00'],
    ['a lower-case z', '2026-03-01T00:08:00z'],
    ['no designator', '2026-03-01T00:08:00'],
    ['a date only', '2026-03-01'],
    ['a space for T', '2026-03-01 00:08:00Z'],
    ['an impossible date', '2026-02-30T00:08:00Z'],
    ['an hour of 24', '2026-03-01T24:00:00Z'],
    ['ten fractional digits', '2026-03-01T00:08:00.1234567890Z'],
    ['an empty string', ''],
    ['text', 'now'],
    ['null', null],
    ['a number', 1772323680],
    ['an object', {}],
  ])('%s is 400', async (_n, time) => {
    expectProblem(await withTime(time), 400)
    expectProblem(
      await recognition(api, {
        authority_id: DID_C2,
        entity_id: DID_C,
        action: 'issue',
        resource: resource(40),
        context: { time },
      }),
      400
    )
  })

  it('one to nine fractional digits are accepted', async () => {
    for (const f of ['.1', '.12', '.123', '.123456', '.123456789'])
      expect((await withTime(`2026-03-01T00:08:00${f}Z`)).status).toBe(200)
  })

  it('a time one nanosecond before a block time belongs to the block before', async () => {
    const res = await withTime('2026-03-01T00:07:59.999999999Z')
    expect(res.json.verana.evaluated_block).toBe(String(CHANGE - 1))
  })
})

describe('the body must be a JSON object valid against the upstream request schema', () => {
  const raw = async (text: string, type = 'application/json') =>
    (await import('./_kit')).postRaw(api, '/v5/trqp/v2/authorization', text, { 'Content-Type': type })
  it.each([
    ['not JSON', 'nope'],
    ['empty', ''],
    ['an array', '[]'],
    ['a string', '"x"'],
    ['null', 'null'],
    ['a missing authority_id', JSON.stringify({ entity_id: 'a', action: 'issue', resource: 'r' })],
    ['a missing entity_id', JSON.stringify({ authority_id: 'a', action: 'issue', resource: 'r' })],
    ['a missing action', JSON.stringify({ authority_id: 'a', entity_id: 'a', resource: 'r' })],
    ['a missing resource', JSON.stringify({ authority_id: 'a', entity_id: 'a', action: 'issue' })],
    ['a numeric field', JSON.stringify({ authority_id: 1, entity_id: 'a', action: 'issue', resource: 'r' })],
    [
      'context not an object',
      JSON.stringify({ authority_id: 'a', entity_id: 'a', action: 'issue', resource: 'r', context: 'x' }),
    ],
    [
      'context null',
      JSON.stringify({ authority_id: 'a', entity_id: 'a', action: 'issue', resource: 'r', context: null }),
    ],
    [
      'a non-string context property',
      JSON.stringify({ authority_id: 'a', entity_id: 'a', action: 'issue', resource: 'r', context: { x: 1 } }),
    ],
  ])('%s is 400', async (_n, text) => {
    expectProblem(await raw(text), 400)
  })

  it('other string properties in context are accepted and ignored', async () => {
    const res = await authorization(api, body({ context: { locator: 'x', other: 'y' } }))
    expect(res.status).toBe(200)
  })

  it('the Content-Type is ignored: the body is parsed as JSON whatever it says', async () => {
    const res = await raw(JSON.stringify(body()), 'text/plain')
    expect(res.status).toBe(200)
  })

  it('an empty authority_id or entity_id is a well-formed request and is false', async () => {
    const res = await authorization(api, body({ authority_id: '' }))
    expect(res.status).toBe(200)
    expect(res.json.authorized).toBe(false)
  })

  it('a 400 is a problem+json body', async () => {
    const res = await raw('nope')
    expect(res.headers.get('content-type')).toMatch(/^application\/problem\+json/)
    expect(res.json).toMatchObject({ status: 400 })
  })
})
