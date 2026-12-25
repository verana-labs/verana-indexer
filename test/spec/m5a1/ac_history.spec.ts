// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-3 Get Accreditation History (spec L2700-2740)

import { checkItem } from '../m1b/_expect'
import { loadRecording } from '../m1b/_recording'
import { alive, at, close, expectOk, expectProblem, type Fx, get, getAt, open } from './_fixture'
import { expectItemsLike } from './_items'
import { WITH_AC, WITHOUT_AC, worldOf } from './_worlds'

jest.setTimeout(300_000)

const H = '/v5/accreditation/history'

describe.each(WITH_AC())('AC-QRY-3 $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const last = w.lastHeight
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'achist')
    await alive(fx, `${H}/${[...w.ac.keys()][0]}`)
  }, 600_000)
  afterAll(() => close(fx))

  const hist = (id: string, extra = '', h?: number) => getAt(fx, `${H}/${id}${extra ? `?${extra}` : ''}`, h)
  const own = (id: string, h = last) =>
    w.items.filter((i) => i.entity_type === 'ACCREDITATION' && i.entity_key === id && i.height <= h)
  const keyed = [...w.ac.keys()].filter((id) => own(id).length > 0)

  it('answers the history envelope for ACCREDITATION with the entity key and the response block', async () => {
    const id = keyed[0]
    const body = expectOk(await hist(id))
    expect(Object.keys(body).sort()).toEqual(['activity', 'block_height', 'entity_key', 'entity_type'])
    expect(body.entity_type).toBe('ACCREDITATION')
    expect(body.entity_key).toBe(id)
    expect(body.block_height).toBe(String(last))
  })

  it('every accreditation holds its items newest first, each item with the stored fields the event sets and no derived field', async () => {
    for (const id of keyed) {
      const body = expectOk(await hist(id, 'sort=id'))
      expectItemsLike(body.activity, own(id), `ac ${id}`)
      for (const i of body.activity) checkItem(i, recs)
      const down = expectOk(await hist(id))
      expect(down.activity.map((i: any) => i.id)).toEqual(body.activity.map((i: any) => i.id).reverse())
    }
  })

  it('the first item of an accreditation holds its full stored state, the later ones only the changed fields and modified', async () => {
    for (const id of keyed) {
      const items = expectOk(await hist(id, 'sort=id')).activity
      const first = items[0]
      for (const f of ['schema_id', 'role', 'vs_id', 'created', 'onboarding_state', 'onboarding_last_state_change'])
        expect(first.changes).toHaveProperty(f)
      for (const i of items.slice(1)) {
        if (i.origin === 'GENESIS') continue
        for (const f of ['id', 'schema_id', 'role', 'vs_id', 'created', 'validator_accreditation_id'])
          expect(i.changes).not.toHaveProperty(f)
      }
    }
  })

  it('a deletion item carries the marker of its entry; the sweep item of an end set earlier adds only swept_height', async () => {
    for (const id of keyed) {
      const items = expectOk(await hist(id, 'sort=id')).activity
      const swept = items.find((i: any) => i.event?.type === 'expire_accreditation')
      if (!swept) continue
      expect(swept.origin).toBe('END_BLOCK')
      expect(swept.msg).toBeNull()
      expect(swept.tx_hash).toBeNull()
      expect(swept.changes.swept_height).toBe(swept.height)
    }
  })

  it('a trigger_resolver event, a mint, a slash, an exclusion or a repayment is no item of the accreditation', async () => {
    for (const id of keyed) {
      for (const i of expectOk(await hist(id)).activity)
        expect([
          'trigger_resolver',
          'mint_trust_units',
          'slash_participation_trust_deposit',
          'set_participation_exclusion',
          'repay_slash',
        ]).not.toContain(i.event?.type)
    }
  })

  it('At-Block-Height cuts the timeline; an id with no item at or before the block is 404', async () => {
    for (const id of keyed.slice(0, 20)) {
      const items = own(id)
      const first = items[0].height
      if (first > w.firstHeight) expectProblem(await hist(id, '', first - 1), 404)
      for (const h of [...new Set(items.map((i) => i.height))]) {
        const got = expectOk(await hist(id, 'sort=id', h)).activity
        expect(got.length).toBe(own(id, h).length)
        expect(expectOk(await hist(id, 'sort=id', h)).block_height).toBe(String(h))
      }
    }
  })

  it('limit, min_id, max_id and sort apply to the timeline', async () => {
    const id = keyed.find((k) => own(k).length >= 3)
    if (!id) return
    const up = expectOk(await hist(id, 'sort=id')).activity.map((i: any) => i.id)
    expect(expectOk(await hist(id, 'sort=%2Bid')).activity.map((i: any) => i.id)).toEqual(up)
    expect(expectOk(await hist(id, 'sort=id&limit=1')).activity.map((i: any) => i.id)).toEqual([up[0]])
    expect(expectOk(await hist(id, `sort=id&min_id=${up[1]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(1))
    expect(expectOk(await hist(id, `max_id=${up[2]}`)).activity.map((i: any) => i.id)).toEqual(up.slice(0, 2).reverse())
    const walk: string[] = []
    let max = ''
    for (let g = 0; g < 100; g++) {
      const page = expectOk(await hist(id, `limit=1${max ? `&max_id=${max}` : ''}`)).activity
      if (page.length === 0) break
      walk.push(page[0].id)
      max = page[0].id
    }
    expect(walk).toEqual([...up].reverse())
  })

  it.each([
    'limit=0',
    'limit=1025',
    'limit=abc',
    'sort=name',
    'sort=--id',
    'min_id=abc',
    'max_id=-1',
    'nope=1',
    'include_deleted=true',
  ])('400 for %s', async (q) => {
    expectProblem(await hist(keyed[0], q), 400)
  })

  it.each([
    'trust_data=summary',
    'trust_sections=services',
    'for_corporation_id=1',
  ])('L2700 400 for the unknown parameter %s', async (q) => {
    const res = await hist(keyed[0], q)
    expectProblem(res, 400)
    expect(res.json.detail).toMatch(/unknown/i)
    expect(res.json.detail).toContain(q.split('=')[0])
  })

  it.each(['abc', '0', '-1', '1.5', '01', '18446744073709551616'])('400 for the id %s', async (id) => {
    expectProblem(await get(fx.api, `${H}/${id}`), 400)
  })

  it('404 for an id no item names, and a deleted entry keeps its timeline', async () => {
    expectProblem(await hist('999999'), 404)
    for (const r of w.ac.values()) {
      if (r.end && r.end.height <= last && own(r.id).length > 0) {
        const body = expectOk(await hist(r.id))
        expect(body.activity.length).toBe(own(r.id).length)
      }
    }
  })

  it('At-Block-Height 0 is 400', async () => {
    expectProblem(await get(fx.api, `${H}/${keyed[0]}`, at(0)), 400)
  })
})

describe.each(WITHOUT_AC().slice(0, 1))('AC-QRY-3 with no accreditation $name', (ds) => {
  let fx: Fx
  beforeAll(async () => {
    fx = await open(ds, 'achist0')
  }, 600_000)
  afterAll(() => close(fx))

  it('404 for any id', async () => {
    expectProblem(await getAt(fx, `${H}/1`), 404)
  })
})
