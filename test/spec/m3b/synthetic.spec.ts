// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Behaviours the recordings do not exercise, from segments whose genesis is edited: the grace boundary inside a
// segment, an NGF version with a deadline and corporations on either side of it, an exported active version without
// its row, and a restart that carries new and different governance framework rows. Expected values are the literals of
// the spec rules and the model of the edited recording.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import '../m1b/_env'
import { checkItem } from '../m1b/_expect'
import { at, expectOk, expectProblem, get } from '../m1b/_http'
import { loadRecording } from '../m1b/_recording'
import { blockItems, FakeNode, type Fx, getAt, shape } from './_fixture'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { apiIsM3b, pairUp, same } from './_items'
import { isM3bItem, World } from './_model'
import { loadChain, wholeSeconds } from './_recording'
import { graceEdit, NEW_DOC, NEW_NGF, restartEdit, SEG1, SEG2, write } from './_synth'

jest.setTimeout(900_000)

describe('edited second segment as a first segment: grace, NGF states, an active version without its row', () => {
  let dir: string
  let file: string
  let w: World
  let fx: Pick<Fx, 'api'>
  let api: Api
  let node: FakeNode
  let D = ''
  let DN = ''
  let H_DEADLINE = 0
  let H_NGF = 0

  beforeAll(async () => {
    expect(SEG2).not.toBe('')
    dir = mkdtempSync(path.join(tmpdir(), 'idx5-m3b-syn-'))
    const plain = loadChain(SEG2)
    const times = (h: number) => wholeSeconds(plain.block(h).timeRaw)
    // the deadline of the ecosystem version falls on the second of block 940, that of the NGF on block 945
    D = times(940)
    DN = times(945)
    file = write(dir, 'grace.jsonl.gz', (app) => graceEdit(app, D, DN))
    w = new World([loadChain(file)])
    H_DEADLINE = w.heights.find((h) => w.ns(h) >= Date.parse(`${D}`) * 1_000_000) as number
    H_NGF = w.heights.find((h) => w.ns(h) >= Date.parse(DN) * 1_000_000) as number
    const db = dbName('synthetic')
    await syncRecording(db, file)
    node = await new FakeNode().start()
    api = await startApi(db, { proxy: node })
    fx = { api }
  }, 600_000)

  afterAll(async () => {
    await api?.close()
    await node?.stop()
    if (dir) rmSync(dir, { recursive: true, force: true })
  })

  const P3 = (e: string, c: string) => `/v5/governance-framework/acceptance?ecosystem_id=${e}&corporation_id=${c}`
  const P6 = (e: string, c: string, a?: string) =>
    `/v5/governance-framework/check-acceptance?ecosystem_id=${e}&corporation_id=${c}${a === undefined ? '' : `&at=${encodeURIComponent(a)}`}`
  const heights = () => w.heights
  // the bar fields are checked with the bars of M5a2; the recording holds none
  const modelFields = (body: any) => {
    const { barred_in_ecosystem: barred, may_act: mayAct, ...rest } = body
    expect([barred, mayAct]).toEqual([false, rest.is_controller || rest.passes])
    return rest
  }

  it('the edit puts the deadline inside the segment: the blocks before are in grace, the blocks from H are not', () => {
    expect(H_DEADLINE).toBeGreaterThan(w.firstHeight + 2)
    expect(H_DEADLINE).toBeLessThan(w.lastHeight)
    expect(w.ns(H_DEADLINE - 1) < BigInt(Date.parse(D)) * 1_000_000n).toBe(true)
    expect(H_NGF).toBeGreaterThan(H_DEADLINE)
  })

  describe('GF-QRY-3 across the deadline', () => {
    it('ecosystem 14 corporation 5: in_grace is true at every block before the deadline second and false from it, current false throughout', async () => {
      for (const h of heights()) {
        const a = expectOk(await getAt(fx, P3('14', '5'), h)).acceptance
        expect({ h, in_grace: a.in_grace, current: a.current }).toEqual({ h, in_grace: h < H_DEADLINE, current: false })
        expect([a.version, a.version_in_force]).toEqual([1, 2])
        expect(a).toEqual(w.acceptanceJson(h, '14', '5'))
      }
    })

    it('a far deadline keeps the stale row in grace: ecosystem 1 corporation 9 (version 2 of 4)', async () => {
      for (const h of [w.firstHeight, H_DEADLINE, w.lastHeight]) {
        const a = expectOk(await getAt(fx, P3('1', '9'), h)).acceptance
        expect([a.current, a.in_grace, a.version, a.version_in_force]).toEqual([false, true, 2, 4])
      }
    })

    it('a current row is never in grace (ecosystem 15 corporation 50 at version 2 of an active version 3 is stale, ecosystem 13 is current)', async () => {
      const a = expectOk(await getAt(fx, P3('13', '38'))).acceptance
      expect([a.current, a.in_grace]).toEqual([true, false])
    })
  })

  describe('GF-QRY-6 around the deadline (A6)', () => {
    const at_ = (s: string) => s
    it('at the second before the deadline the row passes in grace, at the deadline second it does not', async () => {
      const before = expectOk(
        await getAt(fx, P6('14', '5', at_(new Date(Date.parse(D) - 1000).toISOString().replace('.000Z', 'Z'))))
      )
      expect([before.accepted, before.in_grace, before.passes]).toEqual([false, true, true])
      const onTime = expectOk(await getAt(fx, P6('14', '5', D)))
      expect([onTime.accepted, onTime.in_grace, onTime.passes]).toEqual([false, false, false])
      expect(onTime.acceptance_deadline).toBe(D)
      expect(onTime.version_in_force).toBe(2)
      expect(onTime.accepted_version).toBe(1)
    })

    it('the sweep of at values from the first block to the last equals the model, with the evaluated block following the truncated at', async () => {
      const first = w.timeOf(w.firstHeight)
      const t0 = Date.parse(first.replace(/\.[0-9]+Z$/, 'Z'))
      for (let s = 0; s <= 50; s++) {
        const a = new Date(t0 + s * 1000).toISOString().replace('.000Z', 'Z')
        const want = w.check(w.lastHeight, '14', '5', a)
        const res = await getAt(fx, P6('14', '5', a))
        if (want.status !== 200) expectProblem(res, want.status)
        else expect({ a, got: modelFields(expectOk(res)) }).toEqual({ a, got: want.body })
      }
    })

    it('At-Block-Height across the flip equals the model and the response block is the requested block', async () => {
      for (const h of [H_DEADLINE - 1, H_DEADLINE, H_DEADLINE + 1]) {
        const res = await getAt(fx, P6('14', '5'), h)
        expect(modelFields(expectOk(res))).toEqual(w.check(h, '14', '5').body)
      }
    })
  })

  describe('GF-QRY-4 rows of the ecosystem kind', () => {
    it('in_grace of the ecosystem 14 row flips at the deadline block, in step with GF-QRY-3', async () => {
      for (const h of [H_DEADLINE - 1, H_DEADLINE]) {
        const body = expectOk(
          await getAt(fx, '/v5/governance-framework/acceptances?kind=ECOSYSTEM&ecosystem_id=14&limit=100', h)
        )
        const row = body.acceptances.find((r: any) => r.corporation_id === '5')
        expect({ h, in_grace: row.in_grace, current: row.current }).toEqual({
          h,
          in_grace: h < H_DEADLINE,
          current: false,
        })
        expect(row.version_in_force).toBe(2)
      }
    })
  })

  describe('an exported active version without its row (A2)', () => {
    it('GF-QRY-6 answers 404 for ecosystem 15, at the default and at an explicit block', async () => {
      expectOk(await getAt(fx, P6('14', '5')))
      expectProblem(await getAt(fx, P6('15', '50')), 404)
      expectProblem(await getAt(fx, P6('15', '50'), w.firstHeight), 404)
    })

    it('the ecosystem is served with the exported active version', async () => {
      const e = expectOk(await getAt(fx, '/v5/ecosystem/get/15?gf_data=NONE')).ecosystem
      expect(e.active_version).toBe(3)
    })

    it('GF-QRY-3 serves the row: current is false, version_in_force is 3', async () => {
      const a = expectOk(await getAt(fx, P3('15', '50'))).acceptance
      expect([a.version, a.version_in_force, a.current]).toEqual([2, 3, false])
    })
  })

  describe('an NGF with a second version, a deadline inside the segment and corporations on either side', () => {
    it('GF-QRY-5: the list, the version in force and the deadline of the genesis, at every block', async () => {
      for (const h of [w.firstHeight, H_NGF - 1, H_NGF, w.lastHeight]) {
        const body = expectOk(await getAt(fx, '/v5/governance-framework/params', h))
        expect(body).toEqual(w.ngfParams(h))
        expect(body.network_governance_framework_versions).toEqual(['1', NEW_NGF])
        expect(body.ngf_version).toBe(2)
        expect(body.ngf_acceptance_deadline).toBe(DN)
      }
    })

    it('INDEXER-QRY-8: the network_governance group carries the same list, version and deadline', async () => {
      const body = expectOk(await getAt(fx, '/v5/indexer/params'))
      shape('NetworkParams', body.params)
      const g = body.params.network_governance
      expect([g.network_governance_framework_versions, g.ngf_version, g.ngf_acceptance_deadline]).toEqual([
        ['1', NEW_NGF],
        2,
        DN,
      ])
    })

    it('GF-QRY-1 serves the new NGF version as active, with its document', async () => {
      const v = expectOk(await getAt(fx, `/v5/governance-framework/get/${NEW_NGF}`)).version
      expect([v.version, v.ecosystem_id, v.corporation_id]).toEqual([2, null, null])
      expect(v.documents.map((d: any) => d.id)).toEqual([NEW_DOC])
      expect(v.active_since).toBe('2026-12-15T19:46:30Z')
    })

    it('GF-QRY-4 kind=NETWORK: corporations 1 and 2 are current, the others are pending and in grace until the NGF deadline', async () => {
      for (const h of [H_NGF - 1, H_NGF]) {
        const rows = expectOk(
          await getAt(fx, '/v5/governance-framework/acceptances?kind=NETWORK&limit=1024', h)
        ).acceptances
        const by = Object.fromEntries(rows.map((r: any) => [r.corporation_id, r]))
        for (const id of ['1', '2'])
          expect([by[id].current, by[id].in_grace, by[id].version, by[id].version_in_force]).toEqual([
            true,
            false,
            2,
            2,
          ])
        for (const id of ['3', '10', '53']) {
          expect({ h, id, row: [by[id].current, by[id].in_grace, by[id].version, by[id].version_in_force] }).toEqual({
            h,
            id,
            row: [false, h < H_NGF, 1, 2],
          })
        }
        expect(rows.map(({ id: _i, ...r }: any) => r)).toEqual(
          w
            .netRows(h)
            .map(({ id: _i, ...r }: any) => r)
            .reverse()
        )
      }
    })

    it('CO-QRY-1: ngf_pending and ngf_in_grace follow the corporation version and the deadline', async () => {
      for (const h of [H_NGF - 1, H_NGF]) {
        const c1 = expectOk(await getAt(fx, '/v5/corporation/get/1?gf_data=NONE', h)).corporation
        expect([c1.accepted_ngf_version, c1.ngf_pending, c1.ngf_in_grace]).toEqual([2, false, false])
        const c3 = expectOk(await getAt(fx, '/v5/corporation/get/3?gf_data=NONE', h)).corporation
        expect([c3.accepted_ngf_version, c3.ngf_pending, c3.ngf_in_grace]).toEqual([1, true, h < H_NGF])
      }
    })

    it('CO-QRY-2 ngf_pending=true lists the 51 corporations that stay on version 1, false lists corporations 1 and 2', async () => {
      const pend = expectOk(await getAt(fx, '/v5/corporation/list?ngf_pending=true&limit=1024')).corporations.map(
        (c: any) => c.id
      )
      const ok = expectOk(await getAt(fx, '/v5/corporation/list?ngf_pending=false&limit=1024')).corporations.map(
        (c: any) => c.id
      )
      expect(ok.sort()).toEqual(['1', '2'])
      expect(pend).toHaveLength(Object.keys(w.stateAt(w.lastHeight).corps).length - 2)
    })

    it('GF-QRY-1 list: the NGF versions in version order, the new one last', async () => {
      const body = expectOk(await getAt(fx, '/v5/governance-framework/list?network=true&sort=id&limit=100'))
      expect(body.versions.map((v: any) => v.version)).toEqual([1, 2])
    })
  })
})

describe('a restart whose genesis adds and changes governance framework rows', () => {
  let dir: string
  let file: string
  let w: World
  let api: Api
  let node: FakeNode
  let recs: any[]
  let start = 0

  beforeAll(async () => {
    expect(SEG2).not.toBe('')
    dir = mkdtempSync(path.join(tmpdir(), 'idx5-m3b-syn-'))
    file = write(dir, 'restart.jsonl.gz', restartEdit)
    w = new World([loadChain(SEG1), loadChain(file)])
    start = w.segStarts[1]
    recs = [loadRecording(SEG1), loadRecording(file)]
    const db = dbName('synthetic_restart')
    await syncRecording(db, SEG1)
    await syncRecording(db, file)
    node = await new FakeNode().start()
    api = await startApi(db, { proxy: node })
  }, 900_000)

  afterAll(async () => {
    await api?.close()
    await node?.stop()
    if (dir) rmSync(dir, { recursive: true, force: true })
  })

  it('the model finds the new and the different rows, nothing else', () => {
    const got = w.items
      .filter((i) => i.height === start && i.origin === 'GENESIS' && isM3bItem(i))
      .map((i) => `${i.entity_type}/${i.entity_key}`)
      .sort()
    expect(got).toEqual(
      [
        'ECOSYSTEM_ACCEPTANCE/1/9',
        'ECOSYSTEM_ACCEPTANCE/10/28',
        'GOVERNANCE_FRAMEWORK_DOCUMENT/6',
        `GOVERNANCE_FRAMEWORK_DOCUMENT/${NEW_DOC}`,
        // the version in force whose subject deadline the export changes
        'GOVERNANCE_FRAMEWORK_VERSION/1',
        `GOVERNANCE_FRAMEWORK_VERSION/${NEW_NGF}`,
        'NETWORK_GOVERNANCE/network',
      ].sort()
    )
  })

  it('QRY-5 at the restart block holds the GENESIS items of exactly those rows, each equal to the model', async () => {
    const got = (await blockItems({ api } as any, start)).filter((i) => i.origin === 'GENESIS' && apiIsM3b(i))
    const want = w.items.filter((i) => i.height === start && i.origin === 'GENESIS' && isM3bItem(i))
    for (const a of got) checkItem(a, recs)
    for (const [a, m] of pairUp(got, want)) same(a, m)
  })

  it('the state after the restart is the exported one', async () => {
    const v = expectOk(await get(api, `/v5/governance-framework/get/${NEW_NGF}`)).version
    expect([v.version, v.ecosystem_id, v.active_since]).toEqual([5, '1', null])
    const d = expectOk(await get(api, '/v5/governance-framework/params')).ngf_acceptance_deadline
    expect(d).toBe('2027-01-14T19:46:45Z')
    const before = expectOk(await get(api, '/v5/governance-framework/params', at(start - 1))).ngf_acceptance_deadline
    expect(before).toBe(w.ngfParams(start - 1).ngf_acceptance_deadline)
  })
})
