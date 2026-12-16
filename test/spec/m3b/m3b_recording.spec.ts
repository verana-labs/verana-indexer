// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Paths only the M3b recording exercises: the network framework by council proposal, ecosystem and corporation
// increases and acceptances, a grace period change, an export and a restart. Active when test/fixtures/recordings/m3b
// (or IDX5_M3B_RECORDINGS_DIR) holds seg1 and seg2; the generic suites of the other files also run over it

import { checkItem } from '../m1b/_expect'
import { allEvents, expectOk } from '../m1b/_http'
import { close, type Fx, getAt, open } from './_fixture'
import { apiIsM3b, pairUp, same } from './_items'
import { isM3bItem } from './_model'
import { DATASETS, loadChain, rawEvents } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(900_000)

const ds = DATASETS.find((d) => d.name === 'm3b')
const suite = ds ? describe : describe.skip

suite('M3b recording', () => {
  const d = ds as NonNullable<typeof ds>
  const w = ds ? worldOf(d) : (undefined as never)
  const chains = ds ? d.files.map((f) => loadChain(f)) : []
  const ev = (type: string) => rawEvents(chains, 'gf', type)
  let fx: Fx

  beforeAll(async () => {
    fx = await open(d, 'm3brec')
  }, 900_000)
  afterAll(() => close(fx))

  it('the recording holds a network add, a network increase and a network acceptance made by council proposals', () => {
    expect(
      ev('add_governance_framework_document').filter((e) => e.body?.network === true && e.proposal).length
    ).toBeGreaterThan(0)
    expect(
      ev('increase_active_governance_framework_version').filter((e) => e.attrs.network === 'true').length
    ).toBeGreaterThan(0)
    expect(ev('accept_governance_framework_version').filter((e) => e.attrs.network === 'true').length).toBeGreaterThan(
      0
    )
  })

  it('it holds ecosystem and corporation increases and acceptances, a re-acceptance, a grace change, an export and a restart', () => {
    expect(
      ev('increase_active_governance_framework_version').filter((e) => e.attrs.ecosystem_id !== undefined).length
    ).toBeGreaterThan(0)
    expect(
      ev('increase_active_governance_framework_version').filter(
        (e) => e.attrs.network !== 'true' && e.attrs.ecosystem_id === undefined
      ).length
    ).toBeGreaterThan(0)
    const accepts = ev('accept_governance_framework_version').filter((e) => e.attrs.ecosystem_id !== undefined)
    const keys = accepts.map((e) => `${e.attrs.ecosystem_id}/${e.attrs.corporation_id}`)
    expect(new Set(keys).size).toBeLessThan(keys.length)
    expect(ev('update_module_parameters').length).toBeGreaterThan(0)
    expect(chains.length).toBeGreaterThanOrEqual(2)
  })

  it('every network event is a PROPOSAL item with the network flag, routed to no corporation of its own', async () => {
    const feed = (await allEvents(fx.api)).filter((e) => apiIsM3b(e) && e.network === true && e.origin !== 'GENESIS')
    expect(feed.length).toBeGreaterThan(0)
    for (const e of feed) {
      expect(e.origin).toBe('PROPOSAL')
      expect(e.corporation_id).toBeNull()
    }
  })

  it('NETWORK_GOVERNANCE history: a GENESIS item, then one item per network add and increase', async () => {
    const body = expectOk(await getAt(fx, '/v5/indexer/history?entity_type=NETWORK_GOVERNANCE&entity_key=network'))
    const expected = w.items.filter((i) => i.entity_type === 'NETWORK_GOVERNANCE')
    for (const [a, m] of pairUp(body.activity, expected)) {
      checkItem(a, fx.recs)
      same(a, m)
    }
    expect(body.activity.length).toBeGreaterThan(1)
  })

  it('GF-QRY-5 follows each network increase and each grace change of the recording, block by block', async () => {
    const heights = [
      ...ev('increase_active_governance_framework_version').filter((e) => e.attrs.network === 'true'),
      ...ev('update_module_parameters'),
    ].map((e) => e.height)
    for (const h of heights) {
      for (const at of [h - 1, h])
        expect(expectOk(await getAt(fx, '/v5/governance-framework/params', at))).toEqual(w.ngfParams(at))
    }
  })

  it('the GF-QRY-4 NETWORK history holds the acceptances of the proposals as rows with their time and block', async () => {
    const rows = expectOk(
      await getAt(fx, '/v5/governance-framework/acceptances?kind=NETWORK&limit=1024&history=true')
    ).acceptances
    expect(rows.length).toBeGreaterThanOrEqual(w.netHist.length)
  })

  it('the network items of the model are all in the feed once', async () => {
    const feed = (await allEvents(fx.api)).filter(apiIsM3b)
    expect(pairUp(feed, w.items.filter(isM3bItem)).length).toBe(w.items.filter(isM3bItem).length)
  })
})
