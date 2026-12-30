// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Edited second-segment genesis files for the restart rules the recordings do not exercise: the A2 skip of an expired
// grant with no period, an authorization accepting version 0, sponsorships that cover fees, rows the export drops.
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { makeAccount } from '../m1b/_expect'
import { walkChanges } from '../m1b/_http'
import { close, expectOk, type Fx, getAt, open, pages } from './_fixture'
import { apiKey, isM4Api, isM4Model, modelKey } from './_items'
import { World } from './_model'
import { DATASETS, type Dataset, loadChain, M4_SYNTHETIC_DIR, parseNs } from './_recording'

jest.setTimeout(300_000)

const tmp = mkdtempSync(path.join(os.tmpdir(), 'idx5-m4-synth-'))
afterAll(() => rmSync(tmp, { recursive: true, force: true }))

const base = (name: string): Dataset | undefined => DATASETS.find((d) => d.name === name)

// The second segment of a dataset with its genesis edited, cut to its first blocks so that no later event contradicts the edit
function edited(ds: Dataset, name: string, mutate: (app: any, genesis: any) => void, blocks = 2): Dataset {
  const lines = gunzipSync(readFileSync(ds.files[1])).toString('utf8').split('\n').filter(Boolean)
  const header = JSON.parse(lines[0])
  mutate(header.genesis.app_state, header.genesis)
  const file = path.join(tmp, `${name}.jsonl.gz`)
  writeFileSync(file, gzipSync([JSON.stringify(header), ...lines.slice(1, 1 + blocks)].join('\n')))
  return { name, files: [ds.files[0], file], exportFile: null }
}

const corp = (app: any, id: string) => app.co.corporations.find((c: any) => c.id === id)
const worldOfEdit = (ds: Dataset): World => new World(ds.files.map((f) => loadChain(f)))

// The model and the API agree on every row and on the items of the restart
async function expectAgree(fx: Fx, w: World, h: number): Promise<void> {
  const da = await pages(
    fx,
    '/v5/delegation/delegate-authorizations',
    'delegate_authorizations',
    'include_deleted=true'
  )
  const proj = (r: any) =>
    `${r.corporation_id}/${r.delegate}@${r.granted_height}|${r.deleted}|${r.end_reason}|${r.accepted_cgf_version}`
  expect(da.map(proj).sort()).toEqual(
    w.da
      .map(
        (r) =>
          `${r.corporation_id}/${r.delegate}@${r.granted_height}|${r.del !== null}|${r.del?.reason ?? null}|${(r.accepted.last ?? 0) === 0 ? null : r.accepted.last}`
      )
      .sort()
  )
  const fg = await pages(fx, '/v5/delegation/fee-grants', 'fee_grants', 'include_deleted=true')
  expect(
    fg
      .map((r) => `${r.grantor_corporation_id}/${r.grantee}@${r.granted_height}|${r.kind}|${r.deleted}|${r.end_reason}`)
      .sort()
  ).toEqual(
    w.fg
      .map((r) => `${r.grantor}/${r.grantee}@${r.granted_height}|${r.kind}|${r.del !== null}|${r.del?.reason ?? null}`)
      .sort()
  )
  const sp = await pages(fx, '/v5/delegation/sponsorships', 'sponsorships', 'include_deleted=true')
  expect(
    sp
      .map(
        (r) => `${r.sponsor_corporation_id}/${r.sponsored_corporation_id}|${r.deleted}|${r.end_reason}|${r.covers_fees}`
      )
      .sort()
  ).toEqual(
    w.sp
      .map((r) => `${r.sponsor}/${r.sponsored}|${r.del !== null}|${r.del?.reason ?? null}|${r.terms.last.covers_fees}`)
      .sort()
  )
  const items = (await walkChanges(fx.api, h, h)).flatMap((p) => p.body.activity).filter(isM4Api)
  const want = w.items.filter((i) => isM4Model(i) && i.height === h)
  expect(items.map(apiKey).sort()).toEqual(want.map(modelKey).sort())
  for (const i of items) {
    const m = want.find((x) => modelKey(x) === apiKey(i)) as any
    for (const [k, v] of Object.entries(m.changes))
      if (k in i.changes && k !== 'id') expect({ key: apiKey(i), k, v: i.changes[k] }).toEqual({ key: apiKey(i), k, v })
  }
}

describe('synthetic restart A: rows the export adds', () => {
  const m0 = base('m0')
  const D = m0 as Dataset
  const a2 = makeAccount(930)
  const zero = makeAccount(931)
  let ds: Dataset
  let w: World
  let fx: Fx
  let urls: string[] = []
  let policy: (id: string) => string

  beforeAll(async () => {
    if (!m0) return
    ds = edited(D, 'synth_a', (app, genesis) => {
      policy = (id: string) => corp(app, id).policy_address
      const fgT = app.de.fee_grants[0]
      app.de.fee_grants.push({
        ...fgT,
        grantee: a2,
        msg_types: ['MSG_TYPE_UPDATE_CORPORATION'],
        expiration: '2026-12-15T10:00:00Z',
        period: null,
      })
      app.de.delegate_authorizations.push({
        ...app.de.delegate_authorizations[0],
        delegate: zero,
        accepted_cgf_version: 0,
      })
      const sp = (sponsor: string, sponsored: string, extra: any) => ({
        sponsor_corporation_id: sponsor,
        sponsored_corporation_id: sponsored,
        msg_types: [],
        spend_limit: [],
        remaining_spend: [],
        expiration: null,
        period: null,
        covers_fees: true,
        fee_spend_limit: [{ denom: 'uvna', amount: '5000' }],
        created: '2026-12-15T19:40:00.123456789Z',
        ...extra,
      })
      app.de.sponsorships.push(
        sp('9', '10', {}),
        sp('9', '11', {}),
        sp('10', '11', {
          covers_fees: false,
          fee_spend_limit: [],
          period: '3600s',
          spend_limit: [{ denom: 'uvna', amount: '1000' }],
          remaining_spend: [{ denom: 'uvna', amount: '900' }],
          expiration: '2026-12-16T19:40:00Z',
        })
      )
      corp(app, '10').sponsor_corporation_id = '9'
      app.feegrant.allowances.push({
        granter: policy('9'),
        grantee: policy('10'),
        allowance: {
          '@type': '/cosmos.feegrant.v1beta1.BasicAllowance',
          spend_limit: [{ denom: 'uvna', amount: '5000' }],
          expiration: null,
        },
      })
    })
    w = worldOfEdit(ds)
    urls = (w.fg.find((r) => r.kind === 'SPONSORSHIP' && r.grantor === '9')?.terms.last.allowed ?? []) as string[]
    fx = await open(ds, 'syn_a')
  }, 600_000)
  afterAll(() => close(fx))

  const sponsorship = async (a: string, b: string) =>
    expectOk(await getAt(fx, `/v5/delegation/sponsorship?sponsor_corporation_id=${a}&sponsored_corporation_id=${b}`))
      .sponsorship
  const h = () => w.segStarts[1]

  it('the model and the API agree on every row and on the items of the restart', async () => {
    if (!m0) return
    await expectAgree(fx, w, h())
  })

  it('L5753 a fee grant with no period and an expiration before the genesis time is seeded as an expired row', async () => {
    if (!m0) return
    const rows = await pages(fx, '/v5/delegation/fee-grants', 'fee_grants', `grantee=${a2}&include_deleted=true`)
    expect(rows).toHaveLength(1)
    expect(rows[0]).toMatchObject({ deleted: false, expired: true, expiration: '2026-12-15T10:00:00Z' })
    const items = (await walkChanges(fx.api, h(), h())).flatMap((p) => p.body.activity)
    const item = items.find((i: any) => i.entity_type === 'FEE_GRANT' && i.entity_key.endsWith(`/${a2}`))
    expect(item?.origin).toBe('GENESIS')
  })

  it('an accepted_cgf_version of 0 is null in the row, in the item and in the acceptance list', async () => {
    if (!m0) return
    const rows = await pages(
      fx,
      '/v5/delegation/delegate-authorizations',
      'delegate_authorizations',
      `delegate=${zero}`
    )
    expect(rows).toHaveLength(1)
    expect(rows[0].accepted_cgf_version).toBeNull()
    const items = (await walkChanges(fx.api, h(), h())).flatMap((p) => p.body.activity)
    const item = items.find(
      (i: any) => i.entity_type === 'DELEGATE_AUTHORIZATION' && i.entity_key === `${rows[0].corporation_id}/${zero}`
    )
    expect(item).toBeDefined()
    expect(item.origin).toBe('GENESIS')
    expect(item.changes.accepted_cgf_version).toBeNull()
    const acc = expectOk(
      await getAt(
        fx,
        `/v5/governance-framework/acceptances?kind=CORPORATION&corporation_id=${rows[0].corporation_id}&delegate=${zero}`
      )
    ).acceptances
    expect(acc).toHaveLength(1)
    expect(acc[0].version).toBeNull()
    expect(acc[0].current).toBe(false)
    expect(acc[0].in_grace).toBe(false)
  })

  it('a sponsorship that covers fees starts its SPONSORSHIP fee grant, with the allowance of its slot', async () => {
    if (!m0) return
    const s = await sponsorship('9', '10')
    expect(s.covers_fees).toBe(true)
    expect(s.fee_spend_limit).toEqual([{ denom: 'uvna', amount: '5000' }])
    expect(s.fee_allowance_present).toBe(true)
    expect(s.elected).toBe(true)
    expect(s.active).toBe(true)
    expect(s.created).toBe('2026-12-15T19:40:00.123456789Z')
    const g = expectOk(
      await getAt(fx, `/v5/delegation/fee-grants?kind=SPONSORSHIP&grantor_corporation_id=9&grantee=${policy('10')}`)
    ).fee_grants
    expect(g).toHaveLength(1)
    expect(g[0].sponsored_corporation_id).toBe('10')
    expect(g[0].allowance_present).toBe(true)
    expect(g[0].spend_limit).toEqual([{ denom: 'uvna', amount: '5000' }])
    expect(g[0].allowed_msg_type_urls.slice().sort()).toEqual(urls.slice().sort())
    expect(g[0].allowed_msg_type_urls.length).toBeGreaterThan(0)
    expect(g[0].granter).toBe(policy('9'))
  })

  it('a sponsorship that covers fees with no allowance in the slot has fee_allowance_present false', async () => {
    if (!m0) return
    const s = await sponsorship('9', '11')
    expect(s.covers_fees).toBe(true)
    expect(s.fee_allowance_present).toBe(false)
    expect(s.elected).toBe(false)
    expect(s.active).toBe(false)
    const g = expectOk(
      await getAt(fx, `/v5/delegation/fee-grants?kind=SPONSORSHIP&grantor_corporation_id=9&grantee=${policy('11')}`)
    ).fee_grants
    expect(g[0].allowance_present).toBe(false)
    expect(g[0].available_fee_spend).toBeNull()
  })

  it('a sponsorship that does not cover fees has no fee grant, fee_spend_limit [] and fee_allowance_present null', async () => {
    if (!m0) return
    const s = await sponsorship('10', '11')
    expect(s.covers_fees).toBe(false)
    expect(s.fee_spend_limit).toEqual([])
    expect(s.fee_allowance_present).toBeNull()
    expect(s.period).toBe('3600s')
    const g = expectOk(
      await getAt(fx, `/v5/delegation/fee-grants?kind=SPONSORSHIP&grantor_corporation_id=10&grantee=${policy('11')}`)
    ).fee_grants
    expect(g).toEqual([])
  })

  it('the election in the genesis makes the corporation sponsorship_active', async () => {
    if (!m0) return
    const c = expectOk(await getAt(fx, '/v5/corporation/get/10')).corporation
    expect(c.sponsor_corporation_id).toBe('9')
    expect(c.sponsorship_active).toBe(true)
  })
})

describe('synthetic restart B: rows the export drops', () => {
  const m0 = base('m0')
  const D = m0 as Dataset
  let ds: Dataset
  let w: World
  let fx: Fx
  let removed: { corp: string; delegate: string }
  let genesisTime = ''

  beforeAll(async () => {
    if (!m0) return
    ds = edited(D, 'synth_b', (app, genesis) => {
      genesisTime = genesis.genesis_time
      const da = app.de.delegate_authorizations.shift()
      removed = { corp: da.corporation_id, delegate: da.delegate }
      app.de.fee_grants = app.de.fee_grants.filter(
        (f: any) => !(f.grantor_corporation_id === da.corporation_id && f.grantee === da.delegate)
      )
      const sp = app.de.sponsorships.shift()
      const slotG = corp(app, sp.sponsor_corporation_id).policy_address
      const slotE = corp(app, sp.sponsored_corporation_id).policy_address
      app.feegrant.allowances = app.feegrant.allowances.filter(
        (a: any) => !(a.granter === slotG && a.grantee === slotE)
      )
    })
    w = worldOfEdit(ds)
    fx = await open(ds, 'syn_b')
  }, 600_000)
  afterAll(() => close(fx))
  const h = () => w.segStarts[1]

  it('the model and the API agree on every row and on the items of the restart', async () => {
    if (!m0) return
    await expectAgree(fx, w, h())
  })

  it('an authorization the export drops is GENESIS_REMOVED at the initial height, deleted at the genesis time, with no transaction', async () => {
    if (!m0) return
    const rows = await pages(
      fx,
      '/v5/delegation/delegate-authorizations',
      'delegate_authorizations',
      `corporation_id=${removed.corp}&delegate=${removed.delegate}&include_deleted=true`
    )
    const row = rows.find((r) => r.deleted)
    expect(row).toBeDefined()
    expect(row.end_reason).toBe('GENESIS_REMOVED')
    expect(row.deleted_height).toBe(String(h()))
    expect(parseNs(row.deleted_at)).toBe(parseNs(genesisTime))
    expect(row.deleted_tx_hash).toBeNull()
    const list = await pages(
      fx,
      '/v5/delegation/delegate-authorizations',
      'delegate_authorizations',
      `corporation_id=${removed.corp}&delegate=${removed.delegate}`
    )
    expect(list).toEqual([])
  })

  it('its history ends with the GENESIS item that removes it, and delegate_count drops by one', async () => {
    if (!m0) return
    const key = `${removed.corp}/${removed.delegate}`
    const body = expectOk(
      await getAt(fx, `/v5/indexer/history?entity_type=DELEGATE_AUTHORIZATION&entity_key=${encodeURIComponent(key)}`)
    )
    expect(body.activity[0].origin).toBe('GENESIS')
    expect(body.activity[0].height).toBe(String(h()))
    expect(body.activity[0].changes.end_reason).toBe('GENESIS_REMOVED')
    const before = expectOk(await getAt(fx, `/v5/corporation/get/${removed.corp}`, h() - 1)).corporation.delegate_count
    const after = expectOk(await getAt(fx, `/v5/corporation/get/${removed.corp}`)).corporation.delegate_count
    expect(after).toBe(before - 1)
  })

  it('a sponsorship the export drops is GENESIS_REMOVED with its SPONSORSHIP fee grant, and the corporation keeps its elected sponsor, not active', async () => {
    if (!m0) return
    const sp = (await pages(fx, '/v5/delegation/sponsorships', 'sponsorships', 'include_deleted=true')).filter(
      (r) => r.deleted && r.end_reason === 'GENESIS_REMOVED'
    )
    expect(sp).toHaveLength(1)
    expect(sp[0].active).toBe(false)
    expect(sp[0].deleted_height).toBe(String(h()))
    expect(sp[0].remaining_spend).toBeNull()
    const fg = (
      await pages(fx, '/v5/delegation/fee-grants', 'fee_grants', 'kind=SPONSORSHIP&include_deleted=true')
    ).filter((r) => r.deleted)
    expect(fg.map((r) => r.end_reason)).toEqual(['GENESIS_REMOVED'])
    expect(fg[0].allowance_present).toBe(false)
    const c = expectOk(await getAt(fx, `/v5/corporation/get/${sp[0].sponsored_corporation_id}`)).corporation
    expect(c.sponsor_corporation_id).toBe(sp[0].sponsor_corporation_id)
    expect(c.sponsorship_active).toBe(false)
  })
})

// The edited genesis files of the recording
describe('synthetic genesis files of the recording', () => {
  const m4 = base('m4')
  const files = existsSync(M4_SYNTHETIC_DIR)
    ? readdirSync(M4_SYNTHETIC_DIR).filter((f) => /^genesis-.*\.json\.gz$/.test(f))
    : []

  if (!m4 || files.length === 0) {
    it.skip('guarded: needs the delegation recording and its synthetic genesis files', () => undefined)
    return
  }

  it.each(files.map((f) => [f]))('%s: the restart items and rows of the model are the API ones', async (file) => {
    const g = JSON.parse(gunzipSync(readFileSync(path.join(M4_SYNTHETIC_DIR, file))).toString('utf8'))
    const ds = edited(
      m4,
      `synth_${file.replace(/\W/g, '_')}`,
      (app, genesis) => {
        genesis.genesis_time = g.genesis_time
        Object.assign(app, g.app_state)
      },
      1
    )
    const w = worldOfEdit(ds)
    const fx = await open(ds, `syn_${file.length}_${file.charCodeAt(12)}`)
    try {
      await expectAgree(fx, w, w.segStarts[1])
      const gt = parseNs(g.genesis_time)
      for (const e of g.app_state.de.fee_grants) {
        const noPeriod = !e.period
        const expired = e.expiration && parseNs(e.expiration) <= gt
        const rows = await pages(
          fx,
          '/v5/delegation/fee-grants',
          'fee_grants',
          `grantor_corporation_id=${e.grantor_corporation_id}&grantee=${e.grantee}&include_deleted=true`
        )
        const newInSynth = !w.fg.some(
          (r) => r.grantor === e.grantor_corporation_id && r.grantee === e.grantee && r.granted_height < w.segStarts[1]
        )
        // every entry is seeded, an expired one included (L5753)
        if (noPeriod && expired && newInSynth)
          expect(rows.map((r: any) => [r.expired, r.deleted, r.granted_height])).toEqual([
            [true, false, String(w.segStarts[1])],
          ])
      }
    } finally {
      await close(fx)
    }
  })
})
