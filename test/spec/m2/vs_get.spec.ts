// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-1 Get Verifiable Service (spec L1473-1566): V1-V13, Q1-Q5 of the digest, ruling A11
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { current, former, lookup } from './_expected'
import { close, enc, expectVs, type Fx, heightsOf, OBJECTS, open, shape } from './_fixture'
import { parseNs } from './_recording'

jest.setTimeout(120_000)

let fx: Fx
const VS = '/v5/verifiable-service/get'

beforeAll(async () => {
  fx = await open('vsget')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const byId = (id: string | number, h?: number) => get(fx.api, `${VS}/${id}`, h === undefined ? {} : at(h))
const byVid = (vid: string, h?: number) => get(fx.api, `${VS}?vid=${enc(vid)}`, h === undefined ? {} : at(h))
// the first height at or after `from` whose block time is not before `time`
const firstAtOrAfter = (time: string, from: number): number => {
  for (let h = from; h <= 961; h++) if (fx.m.timeNs(h) >= parseNs(time)) return h
  throw new Error(`no block at or after ${time}`)
}

describe('Q2 L1487 get by id', () => {
  it('answers { verifiable_service, block_height } with the response block as a decimal string', async () => {
    const body = expectOk(await byId(5))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'verifiable_service'])
    expect(body.block_height).toBe('961')
    expect(body.verifiable_service.id).toBe('5')
  })

  it('V1-V10 every entry of the last block has the stored and derived fields the model gives', async () => {
    const ids = fx.m.vsIds(961)
    expect(ids.length).toBe(145)
    for (const id of ids) expectVs(fx.m, expectOk(await byId(id)).verifiable_service, id, 961)
  })

  it('L1436-1458 the object holds the fields up to M4 and none of a later milestone (registry)', async () => {
    for (const id of ['1', '5', '7', '16', '140']) shape(OBJECTS.vs, expectOk(await byId(id)).verifiable_service, 'M4')
    const v = expectOk(await byId(16)).verifiable_service
    for (const later of ['resolved_names', 'trust_data']) {
      expect(Object.hasOwn(v, later)).toBe(false)
    }
  })

  it('E7 E8 ids and heights are decimal strings, period is "<n>s" or null, spend_limit and fee_spend_limit hold Coin objects', async () => {
    const v = expectOk(await byId(7)).verifiable_service
    expect(v.id).toMatch(/^[1-9][0-9]*$/)
    expect(v.corporation_id).toMatch(/^[1-9][0-9]*$/)
    expect(v.period).toBe('3600s')
    expect(v.msg_types).toEqual(['MSG_TYPE_RECORD_CREDENTIAL_ISSUANCE', 'MSG_TYPE_STORE_DIGEST'])
    expect(Array.isArray(v.spend_limit)).toBe(true)
    expect(v.fee_spend_limit).toEqual([{ denom: 'uvna', amount: '3000000' }])
    expect(v.vs_account).toMatch(/^verana1/)
    const plain = expectOk(await byId(1)).verifiable_service
    expect(plain.period).toBeNull()
    expect(plain.msg_types).toEqual([])
    expect(plain.spend_limit).toEqual([])
    expect(plain.fee_spend_limit).toEqual([])
    expect(plain.vs_account).toBe('')
  })
})

describe('V9 L1449 deposit', () => {
  it('is null for an entry seeded from genesis', async () => {
    expect(expectOk(await byId(1)).verifiable_service.deposit).toBeNull()
  })

  it('is the deposit attribute of register_verifiable_service in the native denom (A9)', async () => {
    expect(expectOk(await byId(12)).verifiable_service.deposit).toEqual({ denom: 'uvna', amount: '5000000' })
  })

  it('is the deposit attribute of create_corporation for the own entry, a zero deposit kept as "0"', async () => {
    expect(expectOk(await byId(5)).verifiable_service.deposit).toEqual({ denom: 'uvna', amount: '5000000' })
    expect(expectOk(await byId(4)).verifiable_service.deposit).toEqual({ denom: 'uvna', amount: '0' })
  })
})

describe('Q43 At-Block-Height shows the entry as it was', () => {
  it('404 before the registration block, 200 from it (entry 12 registered at block 67)', async () => {
    expectProblem(await byId(12, 66), 404)
    const v = expectOk(await byId(12, 67)).verifiable_service
    expect(v.created).toBe('2026-12-15T19:31:31Z')
    expect(v.vid).toBe('did:example:18f184359a7480a07139c20d27a3af91')
  })

  it('V10 corporation_identifier follows update_corporation of blocks 68 and 71 (corporation 9: entry 9, 12, 9)', async () => {
    const flag = async (id: number, h: number) => expectOk(await byId(id, h)).verifiable_service.corporation_identifier
    expect([await flag(12, 67), await flag(12, 68), await flag(12, 70), await flag(12, 71)]).toEqual([
      false,
      true,
      true,
      false,
    ])
    expect([await flag(9, 67), await flag(9, 68), await flag(9, 70), await flag(9, 71)]).toEqual([
      true,
      false,
      false,
      true,
    ])
  })

  it('V8 L1448 modified is the block time of the latest item of the entry at or before the response block', async () => {
    // entry 140 registered at 863 and rotated at 873; no item of a later milestone touches it
    expect(fx.m.laterVs.has('140')).toBe(false)
    const register = fx.m.timeOf(863)
    const rotate = fx.m.timeOf(873)
    expect(expectOk(await byId(140, 863)).verifiable_service.modified).toBe(register)
    expect(expectOk(await byId(140, 872)).verifiable_service.modified).toBe(register)
    expect(expectOk(await byId(140, 873)).verifiable_service.modified).toBe(rotate)
    expect(expectOk(await byId(140)).verifiable_service.modified).toBe(rotate)
  })

  it('V6 the vid is the rotated one from the rotation block on, and the old one before', async () => {
    expect(expectOk(await byId(140, 872)).verifiable_service.vid).toBe('did:example:18f184f4a23e35fd1a5554fb7e837d26')
    expect(expectOk(await byId(140, 873)).verifiable_service.vid).toBe('did:example:18f184f6f9254a32406448dbc33e0272')
  })
})

describe('V11 L1452 former_vids: rows replaced whose transition window is open at the response block time', () => {
  // entry 16: rotated at block 114 with transition_until 2026-12-15T19:33:19Z
  const UNTIL = '2026-12-15T19:33:19Z'
  const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'

  it('none before the rotation, the old row from the rotation block, with the six fields', async () => {
    expect(expectOk(await byId(16, 113)).verifiable_service.former_vids).toEqual([])
    expect(expectOk(await byId(16, 114)).verifiable_service.former_vids).toEqual([
      {
        vid: OLD,
        acquired_at: '2026-12-15T19:32:10Z',
        acquired_height: '105',
        replaced_at: '2026-12-15T19:32:19Z',
        replaced_height: '114',
        transition_until: UNTIL,
      },
    ])
  })

  it('the window ends at the first block whose time is not before transition_until', async () => {
    const end = firstAtOrAfter(UNTIL, 114)
    expect(end).toBeGreaterThan(114)
    expect(expectOk(await byId(16, end - 1)).verifiable_service.former_vids).toHaveLength(1)
    expect(expectOk(await byId(16, end)).verifiable_service.former_vids).toEqual([])
    expect(expectOk(await byId(16)).verifiable_service.former_vids).toEqual([])
  })

  it('a rotation at 873 keeps its window open over the blocks that follow (entry 140)', async () => {
    const v = expectOk(await byId(140, 880)).verifiable_service
    expect(v.former_vids.map((r: any) => r.vid)).toEqual(['did:example:18f184f4a23e35fd1a5554fb7e837d26'])
    expect(v.former_vids[0].replaced_height).toBe('873')
    expect(v.former_vids[0].acquired_height).toBe('863')
  })

  it('A22 the evaluated time is the block time: the model agrees for every height of both entries', async () => {
    for (const [id, from, to] of [
      ['16', 110, 180],
      ['140', 870, 961],
    ] as const) {
      for (let h = Number(from); h <= to; h += 7) {
        expectVs(fx.m, expectOk(await byId(id, h)).verifiable_service, id, h)
      }
    }
  })
})

describe('V12 L1454 budget is proxied from GET /vs/v1/get?id= at the response block', () => {
  const budget = {
    vs_id: '7',
    spend_limit: [{ denom: 'uvna', amount: '7000000' }],
    remaining_spend: [{ denom: 'uvna', amount: '6500000' }],
    expiration: '2026-12-15T20:31:05Z',
  }

  it('serves the node budget and sends the response block in x-cosmos-block-height', async () => {
    fx.node.budgets.set('7', budget)
    fx.node.vsRequests.length = 0
    const v = expectOk(await byId(7)).verifiable_service
    expect(v.budget).toEqual(budget)
    expect(fx.node.vsRequests.at(-1)).toEqual({ id: '7', height: '961' })
    const past = expectOk(await byId(7, 930)).verifiable_service
    expect(past.budget).toEqual(budget)
    expect(fx.node.vsRequests.at(-1)).toEqual({ id: '7', height: '930' })
    // a block of the earlier chain has no node configured: null (L5491)
    expect(expectOk(await byId(7, 500)).verifiable_service.budget).toBeNull()
  })

  it('is null with HTTP 200 when the node holds no budget for the entry', async () => {
    fx.node.budgets.delete('9')
    expect(expectOk(await byId(9)).verifiable_service.budget).toBeNull()
  })

  it('is null with HTTP 200 when the node answers NotFound for the entry', async () => {
    fx.node.unknown.add('10')
    expect(expectOk(await byId(10)).verifiable_service.budget).toBeNull()
    fx.node.unknown.delete('10')
  })

  it('is null with HTTP 200 when the node fails', async () => {
    fx.node.vsMode = 'error'
    try {
      expect(expectOk(await byId(11)).verifiable_service.budget).toBeNull()
      expect(expectOk(await byId(7, 501)).verifiable_service.budget).toBeNull()
    } finally {
      fx.node.vsMode = 'ok'
    }
  })

  it('is null when no node is configured', async () => {
    const { startApi } = await import('./_harness')
    const bare = await startApi(fx.db)
    try {
      const res = await get(bare, `${VS}/7`)
      expect(expectOk(res).verifiable_service.budget).toBeNull()
    } finally {
      await bare.close()
    }
  })
})

describe('Q1 L1497 errors of get by id', () => {
  it('404 when no entry has that id at the response block', async () => {
    const next = Math.max(...fx.m.vsIds(961).map(Number)) + 1
    expectOk(await byId(next - 1))
    expectProblem(await byId(next), 404)
    expectProblem(await byId(99999), 404)
  })

  it.each(['0', 'abc', '-1', '1.5', '18446744073709551616', '%20'])('400 for the id %s', async (id) => {
    expectOk(await byId(1))
    expectProblem(await get(fx.api, `${VS}/${id}`), 400)
  })

  it('400 when both id and vid are given, and when neither is', async () => {
    expectOk(await byId(7))
    expectProblem(await get(fx.api, `${VS}/7?vid=${enc('did:example:x')}`), 400)
    expectProblem(await get(fx.api, VS), 400)
  })

  it('400 for an unknown query parameter, and for include_deleted (no entry is ever deleted, L1434)', async () => {
    expectOk(await byId(7))
    expectProblem(await get(fx.api, `${VS}/7?foo=1`), 400)
    expectProblem(await get(fx.api, `${VS}/7?include_deleted=true`), 400)
  })

  it('A11 the trust parameters of M8b answer 400 naming the parameter', async () => {
    expectOk(await byId(7))
    for (const q of ['trust_data=summary', 'trust_sections=services', 'trust_service_types=LinkedDomains']) {
      const res = await get(fx.api, `${VS}/7?${q}`)
      expectProblem(res, 400)
      expect(res.json.detail).toBe(`parameter ${q.split('=')[0]} is not available in this version`)
    }
  })

  it('400 for an At-Block-Height above the last processed block', async () => {
    expectOk(await byId(7, 961))
    expectProblem(await byId(7, 962), 400)
  })
})

describe('Q3 L1489-1496 get by vid', () => {
  const vid5 = 'did:example:18f1842efb77ba4b56fecd6e70dff316'

  it('the current holder, with no former holder, and the keys of the by-vid response', async () => {
    const body = expectOk(await byVid(vid5))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'former_holders', 'verifiable_service'])
    expect(body.former_holders).toEqual([])
    expectVs(fx.m, body.verifiable_service, '5', 961)
    shape(OBJECTS.vsGetByVid, body)
  })

  it('Q4 L1481 the string is compared exactly: case, prefix and suffix do not match', async () => {
    expect(expectOk(await byVid(vid5)).verifiable_service.id).toBe('5')
    expectProblem(await byVid(vid5.toUpperCase()), 404)
    expectProblem(await byVid(vid5.slice(0, -1)), 404)
    expectProblem(await byVid(`${vid5}x`), 404)
    expectProblem(await byVid('did:example:unknown'), 404)
  })

  it('every current identifier of the last block answers its entry', async () => {
    for (const id of fx.m.vsIds(961).filter((_, i) => i % 5 === 0)) {
      const s = fx.m.vsAt(id, 961) as any
      const body = expectOk(await byVid(s.vid))
      expect(body.verifiable_service.id).toBe(id)
      expect(body.former_holders).toEqual(former(fx.m, s.vid, 961).map((x) => x))
    }
  })

  const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
  const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'
  const UNTIL = '2026-12-15T19:33:19Z'

  it('before the rotation the old string is current, from block 114 it is a former string of entry 16', async () => {
    const before = expectOk(await byVid(OLD, 113))
    expect(before.verifiable_service.id).toBe('16')
    expect(before.former_holders).toEqual([])
    const during = expectOk(await byVid(OLD, 114))
    expect(during.verifiable_service).toBeNull()
    expect(during.former_holders).toEqual([
      {
        vs_id: '16',
        corporation_id: '12',
        vid: OLD,
        current_vid: NEW,
        match: 'FORMER',
        acquired_at: '2026-12-15T19:32:10Z',
        acquired_height: '105',
        replaced_at: '2026-12-15T19:32:19Z',
        replaced_height: '114',
        transition_until: UNTIL,
      },
    ])
    shape(OBJECTS.vidMatch, during.former_holders[0])
  })

  it('I4 a closed window matches nothing: 404 from the first block whose time is not before transition_until', async () => {
    const end = firstAtOrAfter(UNTIL, 114)
    expect(expectOk(await byVid(OLD, end - 1)).former_holders).toHaveLength(1)
    expectProblem(await byVid(OLD, end), 404)
    expectProblem(await byVid(OLD), 404)
  })

  it('the new string is current from block 114 and has no former holder', async () => {
    const body = expectOk(await byVid(NEW, 114))
    expect(body.verifiable_service.id).toBe('16')
    expect(body.verifiable_service.vid).toBe(NEW)
    expect(body.former_holders).toEqual([])
    expectProblem(await byVid(NEW, 113), 404)
  })

  it('the lookup of the model agrees at every sampled block for the two rotated strings', async () => {
    const strings = [
      OLD,
      NEW,
      'did:example:18f184f4a23e35fd1a5554fb7e837d26',
      'did:example:18f184f6f9254a32406448dbc33e0272',
    ]
    for (const vid of strings) {
      for (const h of [100, 105, 113, 114, 150, 180, 862, 863, 872, 873, 880, 918, 919, 961]) {
        const res = await byVid(vid, h)
        const cur = current(fx.m, vid, h)
        const old = former(fx.m, vid, h)
        if (cur === null && old.length === 0) {
          expectProblem(res, 404)
          continue
        }
        const body = expectOk(res)
        expect(body.verifiable_service?.id ?? null).toBe(cur)
        expect(body.former_holders).toEqual(old)
      }
    }
    // the model sees the same two rows as the recording's rotation events
    expect(heightsOf('vs', 'rotate_verifiable_identifier')).toEqual([114, 873])
    expect(lookup(fx.m, OLD, 114)).toHaveLength(1)
  })
})
