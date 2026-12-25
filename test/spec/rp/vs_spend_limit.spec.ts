// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// VerifiableService.spend_limit (spec L1453, L1473-1477, L1519) on Get, List and History, from messages and from the
// genesis rows of vs_account_budgets (ruling A7).
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { dbName, startApi, syncRecording } from '../m1b/_harness'
import { SEG1, SEG2 } from '../m1b/_recording'
import { model } from '../m2/_model'
import { close, expectOk, type Fx, get, getAt, M0_FILES, open, pages } from './_fixture'
import { type Coin, spendAt, timeline } from './_spend'

jest.setTimeout(600_000)

const tl = timeline(M0_FILES)
const m = model()
const VS = '/v5/verifiable-service'
const HIST = `${VS}/history`
let fx: Fx

beforeAll(async () => {
  fx = await open('spend')
}, 600_000)

afterAll(async () => {
  await close(fx)
})

const spendOf = (v: any): Coin[] => v.spend_limit

describe('oracle', () => {
  it('the recording has nonempty budgets set by messages, one clearing update and a restart with budget rows', () => {
    const nonEmpty = [...tl.entries()].filter(([, vs]) => vs.some((x) => x.value.length > 0))
    expect(nonEmpty.length).toBeGreaterThanOrEqual(12)
    expect(spendAt(tl, '16', 109)).toEqual([{ denom: 'uvna', amount: '50000000' }])
    expect(spendAt(tl, '16', 110)).toEqual([])
    expect(spendAt(tl, '16', 104)).toBeUndefined()
  })

  it('the genesis rows of the restart equal the state the messages built, so the restart adds no spend_limit change', () => {
    for (const [, vs] of tl) expect(vs.filter((x) => x.kind === 'seed' && x.h > 1)).toEqual([])
  })
})

describe('L1453 Get: spend_limit is a Coin[] between period and fee_spend_limit', () => {
  it('every entry of the last block carries the value the messages set', async () => {
    const ids = m.vsIds(961)
    expect(ids.length).toBe(145)
    for (const id of ids) {
      const v = expectOk(await getAt(fx, `${VS}/get/${id}`)).verifiable_service
      expect(Array.isArray(v.spend_limit)).toBe(true)
      expect({ id, spend: spendOf(v) }).toEqual({ id, spend: spendAt(tl, id, 961) })
    }
  })

  it('the key sits between period and fee_spend_limit', async () => {
    const keys = Object.keys(expectOk(await getAt(fx, `${VS}/get/16`)).verifiable_service)
    expect(keys.indexOf('spend_limit')).toBe(keys.indexOf('period') + 1)
    expect(keys.indexOf('fee_spend_limit')).toBe(keys.indexOf('spend_limit') + 1)
  })

  it('the entries without a budget have [] and the nonempty ones keep their coins', async () => {
    const v7 = expectOk(await getAt(fx, `${VS}/get/7`)).verifiable_service
    expect(v7.spend_limit).toEqual([{ denom: 'uvna', amount: '7000000' }])
    expect(expectOk(await getAt(fx, `${VS}/get/4`)).verifiable_service.spend_limit).toEqual([])
  })

  it('the value is the indexed one, not the proxied budget: a node that answers another limit changes only budget', async () => {
    fx.node.budgets.set('7', {
      vs_id: '7',
      spend_limit: [{ denom: 'uvna', amount: '1' }],
      remaining_spend: [],
      expiration: null,
    })
    try {
      const v = expectOk(await getAt(fx, `${VS}/get/7`)).verifiable_service
      expect(v.spend_limit).toEqual([{ denom: 'uvna', amount: '7000000' }])
      expect(v.budget.spend_limit).toEqual([{ denom: 'uvna', amount: '1' }])
    } finally {
      fx.node.reset()
    }
  })

  it('Get by vid serves it too', async () => {
    const v = expectOk(await getAt(fx, `${VS}/get/16`)).verifiable_service
    const byVid = expectOk(await getAt(fx, `${VS}/get?vid=${encodeURIComponent(v.vid)}`))
    expect(Array.isArray(byVid.verifiable_service.spend_limit)).toBe(true)
    expect(byVid.verifiable_service.spend_limit).toEqual(v.spend_limit)
  })
})

describe('At-Block-Height shows the value of that block', () => {
  const HEIGHTS = [40, 41, 104, 105, 108, 109, 110, 129, 130, 131, 132, 311, 312, 360, 861, 864, 918, 919, 920, 961]
  it.each(HEIGHTS)('List at block %i: every listed entry has the value of the messages up to it', async (h) => {
    const rows = await pages(fx, `${VS}/list`, 'verifiable_services', '', h)
    expect(rows.map((r) => r.id).sort()).toEqual([...m.vsIds(h)].sort())
    for (const r of rows) expect({ id: r.id, spend: r.spend_limit }).toEqual({ id: r.id, spend: spendAt(tl, r.id, h) })
  })

  it('entry 16: absent at 104, 50000000 from the register at 105, cleared by the update at 110', async () => {
    const at = async (h: number) => getAt(fx, `${VS}/get/16`, h)
    expect((await at(104)).status).toBe(404)
    expect(expectOk(await at(105)).verifiable_service.spend_limit).toEqual([{ denom: 'uvna', amount: '50000000' }])
    expect(expectOk(await at(109)).verifiable_service.spend_limit).toEqual([{ denom: 'uvna', amount: '50000000' }])
    expect(expectOk(await at(110)).verifiable_service.spend_limit).toEqual([])
  })

  it('L1473 an update whose message has no vs_account_msg_types clears the whole configuration, spend_limit included', async () => {
    for (const [id, h] of [
      ['16', 110],
      ['82', 131],
      ['19', 132],
    ] as const) {
      const v = expectOk(await getAt(fx, `${VS}/get/${id}`, h)).verifiable_service
      expect({ msg_types: v.msg_types, period: v.period, spend: v.spend_limit, fee: v.fee_spend_limit }).toEqual({
        msg_types: [],
        period: null,
        spend: [],
        fee: [],
      })
    }
  })
})

describe('L1473 History: spend_limit in changes and previous', () => {
  const items = async (id: string) => expectOk(await getAt(fx, `${HIST}/${id}?sort=id&limit=1024`)).activity

  it('the register and create_corporation items carry the stored value in changes, previous {}', async () => {
    for (const [id, h, event] of [
      ['7', 41, 'create_corporation'],
      ['16', 105, 'register_verifiable_service'],
      ['98', 312, 'register_verifiable_service'],
    ] as const) {
      const item = (await items(id)).find((i: any) => i.height === String(h) && i.event?.type === event)
      expect(item).toBeDefined()
      expect(item.changes.spend_limit).toEqual(spendAt(tl, id, h))
      expect(item.previous).toEqual({})
    }
  })

  it('an update names spend_limit in changes and previous exactly when the value changed', async () => {
    let seen = 0
    for (const id of m.vsIds(961)) {
      for (const i of (await items(id)).filter((x: any) => x.event?.type === 'update_verifiable_service')) {
        const h = Number(i.height)
        const before = spendAt(tl, id, h - 1) as Coin[]
        const after = spendAt(tl, id, h) as Coin[]
        const changed = JSON.stringify(before) !== JSON.stringify(after)
        seen++
        expect({ id, h, named: Object.hasOwn(i.changes, 'spend_limit') }).toEqual({ id, h, named: changed })
        expect(Object.hasOwn(i.previous, 'spend_limit')).toBe(changed)
        if (changed) {
          expect(i.changes.spend_limit).toEqual(after)
          expect(i.previous.spend_limit).toEqual(before)
        }
      }
    }
    expect(seen).toBe(5)
  })

  it('a budget-only change is an item with spend_limit and modified in changes (the update at 109 keeps 50000000, 130 raises entry 18)', async () => {
    const item = (await items('18')).find(
      (i: any) => i.height === '130' && i.event?.type === 'update_verifiable_service'
    )
    expect(item.changes.spend_limit).toEqual([{ denom: 'uvna', amount: '2000000' }])
    expect(item.changes.modified).toBe(m.timeOf(130))
  })

  it('the GENESIS item of a seeded entry has spend_limit [] in changes (the first genesis has no budget rows)', async () => {
    const g = (await items('2')).find((i: any) => i.origin === 'GENESIS')
    expect(g.changes.spend_limit).toEqual([])
  })

  it('the restart at 919 adds no GENESIS item for an entry whose budget row equals its indexed value', async () => {
    for (const id of ['7', '16', '103']) {
      expect((await items(id)).filter((i: any) => i.origin === 'GENESIS' && i.height === '919')).toEqual([])
    }
  })
})

describe('L1477 genesis: spend_limit from the entry row of vs_account_budgets, [] when it has none (A7)', () => {
  let dir = ''
  const seg2Lines = (): string[] => gunzipSync(readFileSync(SEG2)).toString('utf8').split('\n')

  const variant = (name: string, edit: (header: any) => void): string => {
    const lines = seg2Lines()
    const header = JSON.parse(lines[0])
    edit(header)
    lines[0] = JSON.stringify(header)
    const file = path.join(dir, `${name}.jsonl.gz`)
    writeFileSync(file, gzipSync(lines.join('\n')))
    return file
  }

  beforeAll(() => {
    dir = mkdtempSync(path.join(tmpdir(), 'rp-spend-'))
  })
  afterAll(() => {
    rmSync(dir, { recursive: true, force: true })
  })

  it('a first genesis that is an export seeds every entry from its budget row', async () => {
    const db = dbName('rp_spend_first')
    await syncRecording(db, SEG2)
    const api = await startApi(db)
    try {
      const rows = await pages({ api }, `${VS}/list`, 'verifiable_services')
      const budgets: any[] = JSON.parse(gunzipSync(readFileSync(SEG2)).toString('utf8').split('\n')[0]).genesis
        .app_state.vs.vs_account_budgets
      expect(budgets.length).toBe(12)
      const exported = new Set(
        JSON.parse(
          gunzipSync(readFileSync(SEG2)).toString('utf8').split('\n')[0]
        ).genesis.app_state.vs.verifiable_services.map((v: any) => v.id)
      )
      expect(exported.size).toBe(141)
      for (const r of rows.filter((x) => exported.has(x.id))) {
        const row = budgets.find((b) => b.vs_id === r.id)
        expect({ id: r.id, spend: r.spend_limit }).toEqual({ id: r.id, spend: row ? row.spend_limit : [] })
      }
      const hist = expectOk(await get(api, `${HIST}/7?sort=id&limit=1024`)).activity
      expect(hist[0].origin).toBe('GENESIS')
      expect(hist[0].changes.spend_limit).toEqual([{ denom: 'uvna', amount: '7000000' }])
    } finally {
      await api.close()
    }
  })

  it('a row with an empty spend_limit gives [], a row of an unknown entry is ignored, an entry without a row gets []', async () => {
    const file = variant('rows', (h) => {
      const b = h.genesis.app_state.vs.vs_account_budgets
      b.find((x: any) => x.vs_id === '7').spend_limit = []
      b.push({ vs_id: '999999', spend_limit: [{ denom: 'uvna', amount: '5' }], remaining_spend: [], expiration: null })
    })
    const db = dbName('rp_spend_rows')
    await syncRecording(db, file)
    const api = await startApi(db)
    try {
      const rows = await pages({ api }, `${VS}/list`, 'verifiable_services')
      const by = new Map(rows.map((r) => [r.id, r]))
      expect(by.get('7').spend_limit).toEqual([])
      expect(by.get('7').msg_types.length).toBeGreaterThan(0)
      expect(by.get('18').spend_limit).toEqual([{ denom: 'uvna', amount: '2000000' }])
      expect(by.has('999999')).toBe(false)
      expect(by.get('1').spend_limit).toEqual([])
    } finally {
      await api.close()
    }
  })

  it('a restart whose budget row differs from the indexed value makes a GENESIS item with the exported state', async () => {
    const file = variant('differs', (h) => {
      const b = h.genesis.app_state.vs.vs_account_budgets
      b.find((x: any) => x.vs_id === '18').spend_limit = [{ denom: 'uvna', amount: '123' }]
    })
    const db = dbName('rp_spend_differs')
    await syncRecording(db, SEG1)
    await syncRecording(db, file)
    const api = await startApi(db)
    try {
      const id = '18'
      const before = expectOk(await get(api, `${VS}/get/${id}`, { 'At-Block-Height': '918' })).verifiable_service
      const after = expectOk(await get(api, `${VS}/get/${id}`, { 'At-Block-Height': '919' })).verifiable_service
      expect(before.spend_limit).toEqual(spendAt(tl, id, 918))
      expect(after.spend_limit).toEqual([{ denom: 'uvna', amount: '123' }])
      const hist = expectOk(await get(api, `${HIST}/${id}?sort=id&limit=1024`)).activity
      const g = hist.find((i: any) => i.origin === 'GENESIS' && i.height === '919')
      expect(g).toBeDefined()
      expect(g.changes.spend_limit).toEqual([{ denom: 'uvna', amount: '123' }])
    } finally {
      await api.close()
    }
  })
})
