// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-3 Get Verifiable Service History (L1597-1679) and IDX-VS-QRY-5 Get Identifier History (L1690-1745)
import { checkItem, checkOrder } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { identifierRows } from './_expected'
import { close, enc, type Fx, firstAtOrAfter, OBJECTS, open, shape } from './_fixture'
import { expectItems, whole } from './_history'
import { lineOf, vsItems } from './_items'
import type { VsState } from './_model'
import { loadRecording, parseNs, SEG1, SEG2 } from './_recording'

jest.setTimeout(180_000)

const recs = [loadRecording(SEG1), loadRecording(SEG2)]
let fx: Fx
const HIST = '/v5/verifiable-service/history'
const IDH = '/v5/verifiable-service/identifier-history'

beforeAll(async () => {
  fx = await open('vshist')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const hist = (id: string | number, query = '', h?: number) =>
  get(fx.api, `${HIST}/${id}${query ? `?${query}` : ''}`, h === undefined ? {} : at(h))
const idh = (query: string, h?: number) => get(fx.api, `${IDH}?${query}`, h === undefined ? {} : at(h))

describe('Q10 L1597-1640 envelope and order', () => {
  it('{ block_height, entity_type, entity_key, activity }, newest first by default', async () => {
    const body = expectOk(await hist(16))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.block_height).toBe('961')
    expect(body.entity_type).toBe('VERIFIABLE_SERVICE')
    expect(body.entity_key).toBe('16')
    const ids = body.activity.map((i: any) => BigInt(i.id))
    expect(ids.length).toBeGreaterThanOrEqual(4)
    expect([...ids].sort((a, b) => (a > b ? -1 : 1))).toEqual(ids)
    for (const i of body.activity) {
      expect(i.entity_type).toBe('VERIFIABLE_SERVICE')
      expect(i.entity_key).toBe('16')
    }
  })

  it('Q11 every entry holds the items of the recordings: genesis, its create_corporation, register, update, rotate', async () => {
    for (const id of fx.m.vsIds(961)) {
      const body = await whole(fx, `${HIST}/${id}`)
      const got = expectItems(body.activity, vsItems(id))
      for (const i of got) checkItem(i, recs)
      checkOrder(got, recs)
    }
  })

  it('S3 each item holds the fields of an ActivityItem, and none that the history does not have', async () => {
    const body = await whole(fx, `${HIST}/16`)
    for (const i of body.activity) {
      expect(Object.keys(i).sort()).toEqual(
        [
          'attributes',
          'changes',
          'corporation_id',
          'entity_key',
          'entity_type',
          'event',
          'height',
          'id',
          'message',
          'msg',
          'msg_index',
          'msg_type',
          'msg_type_url',
          'origin',
          'previous',
          'proposal_id',
          'signer',
          'time',
          'tx_hash',
        ].sort()
      )
    }
  })
})

describe('L1608-1620 vocabulary of the items', () => {
  const find = (body: any, type: string, h: number) =>
    body.activity.find((i: any) => i.event?.type === type && i.height === String(h))

  it('GENESIS of a seeded entry: no event, no message, changes the seeded state, previous {}', async () => {
    const body = await whole(fx, `${HIST}/2`)
    const g = body.activity.find((i: any) => i.origin === 'GENESIS')
    expect(g).toBeDefined()
    expect(g.height).toBe('1')
    expect(g.time).toBe(fx.m.timeOf(1))
    expect([g.event, g.msg, g.msg_type_url, g.msg_type, g.message, g.signer, g.tx_hash, g.msg_index]).toEqual([
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
    ])
    expect(g.attributes).toEqual({})
    expect(g.previous).toEqual({})
    const s = fx.m.vsAt('2', 961) as VsState
    expect(g.changes).toMatchObject({ vid: s.vid, corporation_id: s.corporation_id, created: s.created })
  })

  it('co/create_corporation: MsgCreateCorporation, the own entry of the new corporation, previous {}', async () => {
    const body = await whole(fx, `${HIST}/4`)
    const item = find(body, 'create_corporation', 17)
    expect(item.event).toEqual({ module: 'co', type: 'create_corporation' })
    expect(item.msg).toBe('MsgCreateCorporation')
    expect(item.msg_type_url).toBe('/verana.co.v1.MsgCreateCorporation')
    expect(item.msg_type).toBeNull()
    expect(item.previous).toEqual({})
    const s = fx.m.vsAt('4', 17) as VsState
    expect(item.changes).toMatchObject({ vid: s.vid, corporation_id: '4', vs_account: '', created: s.created })
    expect(item.changes.modified).toBe(fx.m.timeOf(17))
    expect(item.attributes.vs_id).toBe('4')
    expect(Object.keys(item.attributes)).not.toContain('module')
  })

  it('vs/register_verifiable_service: MsgRegisterVerifiableService with the stored state in changes', async () => {
    const body = await whole(fx, `${HIST}/12`)
    const item = find(body, 'register_verifiable_service', 67)
    expect(item.msg).toBe('MsgRegisterVerifiableService')
    expect(item.msg_type_url).toBe('/verana.vs.v1.MsgRegisterVerifiableService')
    expect(item.previous).toEqual({})
    const s = fx.m.vsAt('12', 67) as VsState
    expect(item.changes).toMatchObject({
      corporation_id: s.corporation_id,
      vid: s.vid,
      vs_account: s.vs_account,
      msg_types: s.msg_types,
      spend_limit: s.spend_limit,
      fee_spend_limit: s.fee_spend_limit,
      created: s.created,
      modified: fx.m.timeOf(67),
    })
    expect(item.corporation_id).toBe(s.corporation_id)
  })

  it('changes never carry a derived or proxied value: no budget, former_vids, corporation_identifier', async () => {
    for (const id of ['4', '12', '16', '140']) {
      const body = await whole(fx, `${HIST}/${id}`)
      for (const i of body.activity.filter(
        (x: any) => !x.event || x.event.module === 'vs' || x.event.module === 'co'
      )) {
        for (const k of ['budget', 'former_vids', 'corporation_identifier']) {
          expect(Object.hasOwn(i.changes, k)).toBe(false)
          expect(Object.hasOwn(i.previous, k)).toBe(false)
        }
      }
    }
  })

  it('A12 vs/update_verifiable_service: changes only the fields whose value changed, plus modified; previous the old values', async () => {
    const body = await whole(fx, `${HIST}/16`)
    for (const h of [109, 110]) {
      const item = find(body, 'update_verifiable_service', h)
      expect(item.msg).toBe('MsgUpdateVerifiableService')
      expect(item.msg_type_url).toBe('/verana.vs.v1.MsgUpdateVerifiableService')
      const before = fx.m.vsAt('16', h - 1) as any
      const after = fx.m.vsAt('16', h) as any
      const changed = ['vs_account', 'msg_types', 'period', 'spend_limit', 'fee_spend_limit'].filter(
        (k) => JSON.stringify(before[k]) !== JSON.stringify(after[k])
      )
      expect(changed.length).toBeGreaterThan(0)
      expect(Object.keys(item.changes).sort()).toEqual([...changed, 'modified'].sort())
      for (const k of changed) {
        expect(item.changes[k]).toEqual(after[k])
        expect(item.previous[k]).toEqual(before[k])
      }
      expect(item.changes.modified).toBe(fx.m.timeOf(h))
      expect(parseNs(item.previous.modified) <= parseNs(fx.m.timeOf(h))).toBe(true)
      expect(Object.keys(item.previous).sort()).toEqual(Object.keys(item.changes).sort())
    }
  })

  it('V15 every update item has as changes the stored fields the model sees change, plus modified', async () => {
    let updates = 0
    let noop = 0
    for (const id of fx.m.vsIds(961)) {
      const body = await whole(fx, `${HIST}/${id}`)
      for (const i of body.activity.filter((x: any) => x.event?.type === 'update_verifiable_service')) {
        updates++
        const h = Number(i.height)
        const before = fx.m.vsAt(id, h - 1) as any
        const after = fx.m.vsAt(id, h) as any
        const changed = ['vs_account', 'msg_types', 'period', 'spend_limit', 'fee_spend_limit'].filter(
          (k) => JSON.stringify(before[k]) !== JSON.stringify(after[k])
        )
        if (changed.length === 0) noop++
        expect(Object.keys(i.changes).sort()).toEqual([...changed, 'modified'].sort())
      }
    }
    expect(updates).toBe(5)
    expect(noop).toBeGreaterThanOrEqual(0)
  })

  it('vs/rotate_verifiable_identifier: PROPOSAL, changes { vid, reserved_vid, modified } (L1497, L1632-1650)', async () => {
    const body = await whole(fx, `${HIST}/140`)
    const item = find(body, 'rotate_verifiable_identifier', 873)
    expect(item.origin).toBe('PROPOSAL')
    expect(item.proposal_id).toMatch(/^[1-9][0-9]*$/)
    expect(item.msg).toBe('MsgRotateVerifiableIdentifier')
    expect(item.msg_type_url).toBe('/verana.vs.v1.MsgRotateVerifiableIdentifier')
    expect(item.msg_type).toBeNull()
    expect(item.event).toEqual({ module: 'vs', type: 'rotate_verifiable_identifier' })
    expect(item.changes).toEqual({
      vid: 'did:example:18f184f6f9254a32406448dbc33e0272',
      reserved_vid: 'did:example:18f184f4a23e35fd1a5554fb7e837d26',
      modified: fx.m.timeOf(873),
    })
    expect(item.previous.vid).toBe('did:example:18f184f4a23e35fd1a5554fb7e837d26')
    expect(item.previous.modified).toBe(fx.m.timeOf(863))
    expect(Object.keys(item.attributes).sort()).toEqual(['former', 'now', 'transition_until', 'vid', 'vs_id'])
    expect(item.attributes.vs_id).toBe('140')
    expect(item.corporation_id).toBe(fx.m.ownerOf('140'))
    expect(item.message.vs_id).toBe('140')
    expect(item.message.vid).toBe(item.changes.vid)
    expect(item.signer).toBe((fx.m.corpAt(fx.m.ownerOf('140'), 961) as any).policy_address)
  })

  it('E-order: a block with several items keeps the emission order (create batch of block 17: groups first)', async () => {
    const body = await whole(fx, `${HIST}/4`)
    expect(body.activity.filter((i: any) => i.height === '17')).toHaveLength(1)
    const corp = await whole(fx, '/v5/corporation/history/4')
    const kinds = corp.activity.filter((i: any) => i.height === '17').map((i: any) => i.entity_type)
    const lastGroup = kinds.lastIndexOf('GROUP')
    expect(lastGroup).toBe(3)
    expect(kinds.indexOf('CORPORATION')).toBeGreaterThan(lastGroup)
  })

  it('L1618 a trigger_resolver item has changes {} (later milestone, only checked when present)', async () => {
    const body = await whole(fx, `${HIST}/16`)
    for (const i of body.activity.filter((x: any) => x.event?.type === 'trigger_resolver')) {
      expect(i.changes).toEqual({})
    }
  })
})

describe('Q43 At-Block-Height and the errors of the history', () => {
  it('the history is cut at the response block: entry 16 at 108, 109, 113, 114', async () => {
    const counts: number[] = []
    for (const h of [108, 109, 113, 114]) {
      const body = await whole(fx, `${HIST}/16`, '', h)
      expect(body.block_height).toBe(String(h))
      const got = expectItems(body.activity, vsItems('16'), h)
      counts.push(got.length)
      expect(Math.max(...body.activity.map((i: any) => Number(i.height)))).toBeLessThanOrEqual(h)
    }
    expect(counts[1]).toBeGreaterThan(counts[0])
    expect(counts[3]).toBe(counts[2] + 1)
  })

  it('404 when the entry does not exist at the response block, 200 from its block on', async () => {
    expectProblem(await hist(12, '', 66), 404)
    expect(expectOk(await hist(12, '', 67)).activity).not.toHaveLength(0)
    expectProblem(await hist(9999), 404)
  })

  it('400 for an id that is not a positive uint64 and for an unknown parameter', async () => {
    expectOk(await hist(1))
    for (const bad of ['0', 'abc', '-1', '1.5']) expectProblem(await hist(bad), 400)
    expectProblem(await hist(1, 'foo=1'), 400)
    expectProblem(await hist(1, 'entity_types=VERIFIABLE_SERVICE'), 400)
  })

  it('400 for an At-Block-Height above the last block', async () => {
    expectOk(await hist(1, '', 961))
    expectProblem(await hist(1, '', 962), 400)
  })
})

describe('Pagination of the history by ActivityItem.id', () => {
  it('limit, max_id, min_id and sort walk the same items as one page', async () => {
    const all = await whole(fx, `${HIST}/16`)
    const ids: string[] = all.activity.map((i: any) => i.id)
    expect(ids.length).toBeGreaterThanOrEqual(4)
    // newest first, one at a time, with the cursor recipe
    const seen: string[] = []
    let page = expectOk(await hist(16, 'limit=1'))
    const pinned = Number(page.block_height)
    while (page.activity.length > 0) {
      seen.push(page.activity[0].id)
      page = expectOk(await hist(16, `limit=1&max_id=${page.activity[0].id}`, pinned))
    }
    expect(seen).toEqual([...ids].reverse())
    // oldest first
    const first = expectOk(await hist(16, 'sort=id&limit=2'))
    expect(first.activity.map((i: any) => i.id)).toEqual(ids.slice(0, 2))
    const next = expectOk(await hist(16, `sort=id&limit=2&min_id=${BigInt(first.activity[1].id) + 1n}`, pinned))
    expect(next.activity.map((i: any) => i.id)).toEqual(ids.slice(2, 4))
    // max_id is exclusive, min_id inclusive
    expect(
      expectOk(await hist(16, `min_id=${ids[1]}&max_id=${ids[3]}&sort=id`)).activity.map((i: any) => i.id)
    ).toEqual(ids.slice(1, 3))
    expect(expectOk(await hist(16, `min_id=${ids[2]}&max_id=${ids[2]}`)).activity).toEqual([])
  })

  it('400 for a limit out of range, an unknown sort, a cursor that is not a decimal', async () => {
    expectOk(await hist(16, 'limit=1'))
    for (const bad of ['limit=0', 'limit=1025', 'limit=x', 'sort=height', 'sort=-height', 'min_id=x', 'max_id=-1']) {
      expectProblem(await hist(16, bad), 400)
    }
  })
})

describe('IDX-VS-QRY-5 identifier history', () => {
  const OLD = 'did:example:18f1843ed0411eb19be4f76336ee7208'
  const NEW = 'did:example:18f184403b21e70a8e077c6c3807a073'
  const UNTIL = '2026-12-15T19:33:19Z'

  it('Q13 L1690 by vs_id: { rows, block_height } with the rows of the entry, acquired_height ascending', async () => {
    const body = expectOk(await idh('vs_id=16'))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'rows'])
    expect(body.block_height).toBe('961')
    expect(body.rows).toEqual(identifierRows(fx.m, 961, (r) => r.vs_id === '16'))
    expect(body.rows).toHaveLength(2)
    expect(body.rows[0]).toEqual({
      vid: OLD,
      vs_id: '16',
      corporation_id: '12',
      acquired_at: '2026-12-15T19:32:10Z',
      acquired_height: '105',
      replaced_at: '2026-12-15T19:32:19Z',
      replaced_height: '114',
      transition_until: UNTIL,
      current: false,
      window_open: false,
    })
    expect(body.rows[1].vid).toBe(NEW)
    expect(body.rows[1]).toMatchObject({
      current: true,
      window_open: false,
      replaced_at: null,
      replaced_height: null,
      transition_until: null,
    })
    for (const r of body.rows) shape(OBJECTS.idRow, r)
  })

  it('every entry of the last block answers its rows as the model has them', async () => {
    for (const id of fx.m.vsIds(961)) {
      const body = expectOk(await idh(`vs_id=${id}`))
      expect(body.rows).toEqual(identifierRows(fx.m, 961, (r) => r.vs_id === id))
      expect(body.rows.filter((r: any) => r.current)).toHaveLength(1)
    }
  })

  it('by vid: the rows of every entry that has held the string, compared exactly', async () => {
    for (const vid of [OLD, NEW, (fx.m.vsAt('5', 961) as VsState).vid]) {
      const body = expectOk(await idh(`vid=${enc(vid)}`))
      expect(body.rows).toEqual(identifierRows(fx.m, 961, (r) => r.vid === vid))
    }
    expectOk(await idh(`vid=${enc(OLD)}`))
    expectProblem(await idh(`vid=${enc(OLD.toUpperCase())}`), 404)
    expectProblem(await idh(`vid=${enc(OLD.slice(0, -1))}`), 404)
  })

  it('Q14 L1706 a row replaced after the response block is current at that block, with no window', async () => {
    const body = expectOk(await idh('vs_id=16', 113))
    expect(body.block_height).toBe('113')
    expect(body.rows).toEqual([
      {
        vid: OLD,
        vs_id: '16',
        corporation_id: '12',
        acquired_at: '2026-12-15T19:32:10Z',
        acquired_height: '105',
        replaced_at: null,
        replaced_height: null,
        transition_until: null,
        current: true,
        window_open: false,
      },
    ])
    expectProblem(await idh(`vid=${enc(NEW)}`, 113), 404)
  })

  it('window_open is true from the rotation block until the block time reaches transition_until', async () => {
    const end = firstAtOrAfter(fx.m, UNTIL, 114)
    const flags: boolean[] = []
    for (const h of [114, 115, end - 1, end, 961]) {
      const body = expectOk(await idh('vs_id=16', h))
      expect(body.rows).toEqual(identifierRows(fx.m, h, (r) => r.vs_id === '16'))
      flags.push(body.rows[0].window_open)
    }
    expect(flags).toEqual([true, true, true, false, false])
  })

  it('a string an entry took back, and every sampled height, agree with the model', async () => {
    for (const h of [18, 67, 105, 114, 400, 873, 918, 961]) {
      for (const id of ['1', '12', '16', '140']) {
        const res = await idh(`vs_id=${id}`, h)
        const want = identifierRows(fx.m, h, (r) => r.vs_id === id)
        if (want.length === 0) expectProblem(res, 404)
        else expect(expectOk(res).rows).toEqual(want)
      }
    }
  })

  it('400 when both or neither of vid and vs_id are given, for a malformed vs_id and for unknown parameters', async () => {
    expectOk(await idh('vs_id=16'))
    expectProblem(await idh(`vid=${enc(OLD)}&vs_id=16`), 400)
    expectProblem(await idh(''), 400)
    for (const bad of ['0', 'abc', '-1']) expectProblem(await idh(`vs_id=${bad}`), 400)
    expectProblem(await idh('vs_id=16&foo=1'), 400)
    expectProblem(await idh('vs_id=16&limit=1'), 400)
  })

  it('404 when no row matches', async () => {
    expectOk(await idh('vs_id=16'))
    expectProblem(await idh('vs_id=9999'), 404)
    expectProblem(await idh('vid=did%3Aexample%3Anobody'), 404)
    expectProblem(await idh('vs_id=12', 66), 404)
  })

  it('400 for an At-Block-Height above the last block', async () => {
    expectOk(await idh('vs_id=16', 961))
    expectProblem(await idh('vs_id=16', 962), 400)
  })

  it('the lines of the model and of the history agree on the rotation items of the two rotated entries', async () => {
    for (const [id, h] of [
      ['16', 114],
      ['140', 873],
    ] as const) {
      const body = await whole(fx, `${HIST}/${id}`)
      expect(body.activity.map(lineOf).some((l: string) => l.startsWith(`${h}|`) && l.includes('rotate'))).toBe(true)
    }
  })
})
