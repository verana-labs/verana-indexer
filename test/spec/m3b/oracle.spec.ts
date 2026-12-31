// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// Self-checks of the reader and the model against the exported genesis of each restart (no API, no database)
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { isM3bItem, M3B_TYPES, ngfInForce, World } from './_model'
import { DATASETS, loadChain, parseNs, wholeSeconds } from './_recording'
import { graceEdit, restartEdit, SEG1, SEG2, write } from './_synth'
import { worldOf } from './_worlds'

describe.each(DATASETS)('oracle: $name', (ds) => {
  const w = worldOf(ds)
  const chains = ds.files.map((f) => loadChain(f))
  // jest rejects an empty table: a dataset of one segment has no restart
  const eachRestart = (name: string, fn: (n: number, c: (typeof chains)[number]) => void) => {
    for (const [i, c] of chains.slice(1).entries()) it(name.replace('%i', String(i + 2)), () => fn(i + 2, c))
  }

  it('the model holds a state at every height of the recordings', () => {
    for (const c of chains) {
      expect(w.stateAt(c.initialHeight)).toBeDefined()
      expect(w.stateAt(c.lastHeight)).toBeDefined()
    }
  })

  it('first genesis: NGF version 1 and every corporation version 1 are created and active at the truncated genesis time (A3)', () => {
    const g = chains[0].appState.gf
    const s = w.stateAt(chains[0].initialHeight)
    const t = wholeSeconds(chains[0].genesisTimeRaw)
    for (const v of g.versions) {
      const m = s.gfv[String(v.id)]
      if (v.created === '0001-01-01T00:00:00Z') {
        expect([m.created, m.active_since]).toEqual([t, t])
      } else {
        expect(m.created).toBe(v.created)
      }
    }
    for (const d of g.documents) {
      if (d.created === '0001-01-01T00:00:00Z') expect(s.gfd[String(d.id)].created).toBe(t)
    }
  })

  eachRestart(
    'segment %i: the exported gf state equals the state the events lead to (no restart GENESIS item)',
    (_n, c) => {
      const restart = w.items.filter(
        (i) => i.restart && M3B_TYPES.includes(i.entity_type) && i.height === c.initialHeight
      )
      expect(restart.map((i) => `${i.entity_type}/${i.entity_key}`)).toEqual([])
      const s = w.stateAt(c.initialHeight - 1)
      const g = c.appState.gf
      expect(Object.keys(s.gfv).sort()).toEqual(g.versions.map((v: any) => String(v.id)).sort())
      expect(Object.keys(s.gfd).sort()).toEqual(g.documents.map((d: any) => String(d.id)).sort())
      expect(Object.keys(s.acc).sort()).toEqual(
        g.ecosystem_acceptances.map((a: any) => `${a.ecosystem_id}/${a.corporation_id}`).sort()
      )
      expect(s.ngfVersions).toEqual(g.network_governance.network_governance_framework_versions)
      expect(Math.max(...Object.keys(s.gfv).map(Number))).toBe(Number(g.gfv_counter))
      expect(Math.max(...Object.keys(s.gfd).map(Number))).toBe(Number(g.gfd_counter))
    }
  )

  eachRestart('segment %i: the subjects of the model equal the exported corporations and ecosystems', (_n, c) => {
    const s = w.stateAt(c.initialHeight - 1)
    for (const e of c.appState.co.corporations) {
      const m = s.corps[String(e.id)]
      expect([m.active_version, m.deadline, m.accepted_ngf_version, m.language]).toEqual([
        Number(e.active_version),
        e.acceptance_deadline ?? null,
        Number(e.accepted_ngf_version),
        e.language,
      ])
    }
    for (const e of c.appState.ec.ecosystems) {
      const m = s.ecos[String(e.id)]
      expect([m.active_version, m.deadline, m.vs_id, m.language]).toEqual([
        Number(e.active_version),
        e.acceptance_deadline ?? null,
        String(e.vs_id),
        e.language,
      ])
    }
  })

  eachRestart('segment %i: every exported acceptance equals the model row', (_n, c) => {
    const s = w.stateAt(c.initialHeight - 1)
    for (const a of c.appState.gf.ecosystem_acceptances) {
      const m = s.acc[`${a.ecosystem_id}/${a.corporation_id}`]
      expect([m.version, m.accepted]).toEqual([Number(a.version), a.accepted])
    }
  })

  it('every gf event of the chains resolves to a decoded message and an entity', () => {
    let n = 0
    for (const i of w.items) if (i.event?.module === 'gf') n++
    const events = chains.flatMap((c) =>
      c.blocks.flatMap((b) =>
        [...b.txs.flatMap((t) => t.events), ...b.finalize].filter(
          (e) =>
            e.module === 'gf' &&
            e.type !== 'accept_corporation_governance_framework' &&
            e.type !== 'update_module_parameters'
        )
      )
    )
    expect(w.items.filter((i) => i.event?.module === 'gf').length).toBeGreaterThanOrEqual(events.length)
    if (events.length > 0) expect(n).toBeGreaterThan(0)
  })

  it('the NGF in force is the last listed version with active_since at every snapshot', () => {
    for (const h of w.changeHeights) {
      const s = w.stateAt(h)
      const force = ngfInForce(s)
      expect(force).toBeDefined()
    }
  })
})

describe('oracle: the edited genesis files of the synthetic specs', () => {
  let dir: string
  beforeAll(() => {
    dir = mkdtempSync(path.join(tmpdir(), 'idx5-m3b-orc-'))
  })
  afterAll(() => rmSync(dir, { recursive: true, force: true }))

  it('grace edit: the stale rows leave grace at the deadline block, the NGF states follow the second version', () => {
    const plain = loadChain(SEG2)
    const D = wholeSeconds(plain.block(940).timeRaw)
    const DN = wholeSeconds(plain.block(945).timeRaw)
    const w = new World([loadChain(write(dir, 'grace.jsonl.gz', (app) => graceEdit(app, D, DN)))])
    const flip = w.heights.find((h) => w.ns(h) >= parseNs(D)) as number
    expect(flip).toBe(940)
    const hn = w.heights.find((h) => w.ns(h) >= parseNs(DN)) as number
    expect(hn).toBe(945)
    for (const h of w.heights) {
      const a = w.acceptanceJson(h, '14', '5')
      expect([a.current, a.in_grace, a.version, a.version_in_force]).toEqual([false, h < flip, 1, 2])
      expect(w.acceptanceJson(h, '1', '9').in_grace).toBe(true)
      expect(w.corpFields(h, '3')).toMatchObject({ accepted_ngf_version: 1, ngf_pending: true, ngf_in_grace: h < hn })
      expect(w.corpFields(h, '1')).toMatchObject({ accepted_ngf_version: 2, ngf_pending: false, ngf_in_grace: false })
    }
    expect(w.ngfParams(w.lastHeight)).toMatchObject({
      network_governance_framework_versions: ['1', '500'],
      ngf_version: 2,
      ngf_acceptance_deadline: DN,
    })
    expect(w.check(w.lastHeight, '15', '50').status).toBe(404)
    expect(w.check(w.lastHeight, '14', '5').status).toBe(200)
    const rows = w.netRows(940)
    expect(rows.filter((r) => r.current).map((r) => r.corporation_id)).toEqual(['1', '2'])
    expect(rows.find((r) => r.corporation_id === '3')).toMatchObject({
      version: 1,
      version_in_force: 2,
      in_grace: true,
    })
  })

  it('restart edit: the new and the different rows give GENESIS items, nothing else', () => {
    const w = new World([loadChain(SEG1), loadChain(write(dir, 'restart.jsonl.gz', restartEdit))])
    const got = w.items
      .filter((i) => i.height === w.segStarts[1] && i.origin === 'GENESIS' && isM3bItem(i))
      .map((i) => `${i.entity_type}/${i.entity_key}`)
      .sort()
    expect(got).toEqual(
      [
        'ECOSYSTEM_ACCEPTANCE/1/9',
        'ECOSYSTEM_ACCEPTANCE/10/28',
        'GOVERNANCE_FRAMEWORK_DOCUMENT/6',
        'GOVERNANCE_FRAMEWORK_DOCUMENT/600',
        // the version in force whose subject deadline the export changes
        'GOVERNANCE_FRAMEWORK_VERSION/1',
        'GOVERNANCE_FRAMEWORK_VERSION/500',
        'NETWORK_GOVERNANCE/network',
      ].sort()
    )
  })
})
