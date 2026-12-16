// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of live responses and recordings
// Live acceptance of the M3a methods (ecosystems, credential schemas, exchange rates) against running services and a node
//   IDX5_LIVE_API=http://localhost:3001 IDX5_LIVE_NODE=http://idx5-chain-<name>:1317 \
//   IDX5_LIVE_M3A_RECORDINGS=<seg1.jsonl.gz>[,<seg2.jsonl.gz>] jest --selectProjects replay test/replay/m3a_live.spec.ts
// The recordings are those of the live chain (kit `chain.sh record`); the expected values come from the independent
// model of test/spec/m3a built over them, the node answers are the second oracle where the node serves the field. The
// node holds only the state of its current chain: the parity checks run for the heights of the last recording.
import { describe, expect, test } from '@jest/globals'
import { type Filter, queryOf, select } from '../spec/m1b/_expect'
import { canon, enc, expectedEvents, expectItem, lineOf, lineOfExp, routingOf } from '../spec/m3a/_fixture'
import { digestSri, ecsKindOf } from '../spec/m3a/_jcs'
import { authJson, ecosystemJson, type Item, priceOf, rateJson, schemaJson, World } from '../spec/m3a/_model'
import { type Located, loadChain, located, parseNs } from '../spec/m3a/_recording'

const API = process.env.IDX5_LIVE_API
const NODE = process.env.IDX5_LIVE_NODE ?? ''
const PATHS = (process.env.IDX5_LIVE_M3A_RECORDINGS ?? '').split(',').filter(Boolean)
const live = API && PATHS.length > 0 ? describe : describe.skip

interface Reply {
  status: number
  headers: Headers
  text: string
  json: any
}

async function call(base: string, path: string, headers: Record<string, string> = {}): Promise<Reply> {
  const res = await fetch(`${base}${path}`, { headers })
  const text = await res.text()
  let json: any
  try {
    json = JSON.parse(text)
  } catch {
    json = undefined
  }
  return { status: res.status, headers: res.headers, text, json }
}
const api = (path: string, h?: number): Promise<Reply> =>
  call(API as string, path, h === undefined ? {} : { 'At-Block-Height': String(h) })
const node = (path: string, h?: number): Promise<Reply> =>
  call(NODE, path, h === undefined ? {} : { 'x-cosmos-block-height': String(h) })

const ok = (r: Reply): any => {
  expect({ status: r.status, text: r.status === 200 ? '' : r.text.slice(0, 300) }).toEqual({ status: 200, text: '' })
  return r.json
}
const out = (text: string) => process.stdout.write(`${text}\n`)
const pick = (o: any, keys: string[]): any => Object.fromEntries(keys.map((k) => [k, o?.[k]]))

// Heights where an entity changes, the blocks around them and the given extra heights, within the recordings
function around(heights: number[], lo: number, hi: number, extra: number[] = []): number[] {
  const set = new Set<number>(extra.filter((h) => h >= lo && h <= hi))
  for (const h of heights) for (const d of [-1, 0, 1]) if (h + d >= lo && h + d <= hi) set.add(h + d)
  return [...set].sort((a, b) => a - b)
}

const chains = PATHS.map((p) => loadChain(p))
let w: World
let last = 0
// first height of the last recording: the node's state starts there
let nodeFrom = 0
let restart = Number.MAX_SAFE_INTEGER
let changeHeights: number[] = []

// The M3a part of a feed: the gf rows seeded by a restart are M3b data, the other entities are all expected
function m3aItems(items: any[]): any[] {
  return items.filter((i) => {
    if (i.origin === 'GENESIS' && Number(i.height) >= restart)
      return !['GOVERNANCE_FRAMEWORK_VERSION', 'GOVERNANCE_FRAMEWORK_DOCUMENT'].includes(i.entity_type)
    if (i.origin === 'GENESIS') return true
    return (
      i.event === null || (['ec', 'cs', 'xr'].includes(i.event.module) && i.event.type !== 'update_module_parameters')
    )
  })
}
const M3A_TYPES = ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'EXCHANGE_RATE', 'EXCHANGE_RATE_AUTHORIZATION']
const ofM3a = (items: any[]): any[] =>
  m3aItems(items).filter(
    (i) =>
      (i.event !== null && ['ec', 'cs', 'xr'].includes(i.event.module)) ||
      (i.origin === 'GENESIS' && M3A_TYPES.includes(i.entity_type)) ||
      (i.event === null && M3A_TYPES.includes(i.entity_type))
  )

function expectFeed(actual: any[], want: Item[], label = ''): void {
  const got = ofM3a(actual)
  expect(canon(got.map(lineOf))).toEqual(canon(want.map(lineOfExp)))
  const byLine = new Map<string, any[]>()
  for (const i of [...got].sort((x, y) => (BigInt(x.id) < BigInt(y.id) ? -1 : 1))) {
    byLine.set(lineOf(i), [...(byLine.get(lineOf(i)) ?? []), i])
  }
  const used = new Map<string, number>()
  for (const x of [...want].sort((p, q) => p.seq - q.seq)) {
    const line = lineOfExp(x)
    const n = used.get(line) ?? 0
    used.set(line, n + 1)
    expectItem(byLine.get(line)?.[n], x, label)
  }
}

const wantOf = (keys: [string, string][]): Item[] =>
  w.items.filter((i) => keys.some(([t, k]) => i.entity_type === t && i.entity_key === k))

// events up to the last block of the recordings: the chain goes on while the checks run
async function allEvents(query = ''): Promise<any[]> {
  const events: any[] = []
  let after = ''
  for (;;) {
    const body = ok(await api(`/v5/indexer/events?limit=1024${query ? `&${query}` : ''}${after}`))
    events.push(...body.events)
    if (body.events.length < 1024) return events.filter((e) => Number(e.height) <= last)
    after = `&after_id=${body.next_after_id}`
  }
}

async function pages(path: string, field: string, query = '', h?: number, limit = 64): Promise<any[]> {
  const out: any[] = []
  let maxId: string | null = null
  for (;;) {
    const q = [query, `limit=${limit}`, maxId ? `max_id=${maxId}` : ''].filter(Boolean).join('&')
    const body = ok(await api(`${path}?${q}`, h))
    out.push(...body[field])
    if (body[field].length < limit) return out
    maxId = body[field][body[field].length - 1].id
  }
}

const strictSchema = (got: any, want: any): void => expect(got).toEqual(want)

live('M3a methods against the running services', () => {
  beforeAll(async () => {
    w = new World(chains)
    last = w.lastHeight
    nodeFrom = Math.max(chains[chains.length - 1].initialHeight, Number(process.env.IDX5_LIVE_PARITY_FROM ?? 0))
    if (chains.length > 1) restart = chains[chains.length - 1].initialHeight
    changeHeights = [...new Set(w.items.map((i) => i.height))].sort((a, b) => a - b)
    out(`model over ${PATHS.length} recording(s), heights ${chains[0].initialHeight}-${last}, ${w.items.length} items`)
  }, 900_000)

  // The model, over the whole recording (the same checks as the committed recording suite, against the live API)
  describe('model of the recording against the live API', () => {
    const sweep = (heights: number[]): number[] =>
      around(heights, 1, last, chains.map((c) => c.lastHeight).concat(chains.map((c) => c.initialHeight)))
    const versionHeights = (list: { h: number }[] | undefined) => sweep((list ?? []).map((v) => v.h))

    test('every ecosystem: get at the heights where it changes and around them, 404 before it exists', async () => {
      for (const id of w.ecoIds()) {
        for (const h of versionHeights(w.ecos.get(id))) {
          const res = await api(`/v5/ecosystem/get/${id}`, h)
          if (!w.ecoAt(id, h)) {
            expect([id, h, res.status]).toEqual([id, h, 404])
            continue
          }
          expect({ id, h, e: ok(res).ecosystem }).toEqual({ id, h, e: ecosystemJson(w, id, h) })
        }
      }
    })

    test('every ecosystem: the history is the expected feed', async () => {
      for (const id of w.ecoIds()) {
        const body = ok(await api(`/v5/ecosystem/history/${id}?limit=1024&sort=id`))
        const keys: [string, string][] = [['ECOSYSTEM', id]]
        const create = w.items.find(
          (i) => i.entity_type === 'ECOSYSTEM' && i.entity_key === id && i.event?.type === 'create_ecosystem'
        )
        if (create)
          keys.push(
            ['GOVERNANCE_FRAMEWORK_VERSION', create.attributes.gfv_id],
            ['GOVERNANCE_FRAMEWORK_DOCUMENT', create.attributes.gfd_id]
          )
        expectFeed(body.activity, wantOf(keys), `ecosystem ${id}`)
      }
    })

    test('every schema: get, js bytes and history', async () => {
      for (const id of w.schemaIds()) {
        for (const h of versionHeights(w.schemas.get(id))) {
          const res = await api(`/v5/credential-schema/get/${id}`, h)
          if (!w.schemaAt(id, h)) {
            expect([id, h, res.status]).toEqual([id, h, 404])
            continue
          }
          strictSchema(ok(res).schema, schemaJson(w, id, h))
          const bytes = await fetch(`${API}/v5/credential-schema/js/${id}`, {
            headers: { 'At-Block-Height': String(h) },
          })
          expect(bytes.headers.get('content-type')).toBe('application/schema+json')
          expect(await bytes.text()).toBe(w.schemaAt(id, h)?.json_schema)
        }
        const hist = ok(await api(`/v5/credential-schema/history/${id}?limit=1024&sort=id`))
        expectFeed(hist.activity, wantOf([['CREDENTIAL_SCHEMA', id]]), `schema ${id}`)
      }
    })

    test('every rate: get, authorizations, history and the price at the heights where it changes', async () => {
      for (const id of w.rateIds()) {
        for (const h of versionHeights(w.rates.get(id))) {
          const res = await api(`/v5/exchange-rate/get?id=${id}`, h)
          if (!w.rateAt(id, h)) {
            expect([id, h, res.status]).toEqual([id, h, 404])
            continue
          }
          const body = ok(res)
          expect(body.exchange_rate).toEqual(rateJson(w, id, h))
          const want = w
            .authRowsAt(h)
            .filter((a) => a.xr_id === id && !a.deleted)
            .map((a) => ({ ...authJson(w, a, h), id: undefined }))
          expect(body.authorizations.map((a: any) => ({ ...a, id: undefined }))).toEqual(want)
        }
        const hist = ok(await api(`/v5/exchange-rate/history/${id}?limit=1024&sort=id&include_authorizations=true`))
        const keys: [string, string][] = [['EXCHANGE_RATE', id]]
        for (const a of w.items.filter(
          (i) => i.entity_type === 'EXCHANGE_RATE_AUTHORIZATION' && i.entity_key.startsWith(`${id}/`)
        ))
          keys.push(['EXCHANGE_RATE_AUTHORIZATION', a.entity_key])
        expectFeed(hist.activity, wantOf(keys), `rate ${id}`)
      }
    })

    test('the lists at the heights where anything changes: ecosystems, schemas, rates, authorizations', async () => {
      for (const h of sweep(changeHeights)) {
        const eco = ok(await api('/v5/ecosystem/list?limit=1024', h)).ecosystems
        expect(eco).toEqual(
          w
            .ecoIds()
            .filter((i) => w.ecoAt(i, h))
            .sort((a, b) => Number(b) - Number(a))
            .map((i) => ecosystemJson(w, i, h))
        )
        const cs = ok(await api('/v5/credential-schema/list?limit=1024', h)).schemas
        expect(cs.map((e: any) => e.id)).toEqual(
          w
            .schemaIds()
            .filter((i) => w.schemaAt(i, h))
            .sort((a, b) => Number(b) - Number(a))
        )
        const xr = ok(await api('/v5/exchange-rate/list?limit=1024', h)).exchange_rates
        expect(xr).toEqual(
          w
            .rateIds()
            .filter((i) => w.rateAt(i, h))
            .sort((a, b) => Number(b) - Number(a))
            .map((i) => rateJson(w, i, h))
        )
        const au = ok(await api('/v5/exchange-rate/authorizations?limit=1024&include_deleted=true', h)).authorizations
        expect(au.map((a: any) => ({ ...a, id: undefined }))).toEqual(
          w
            .authRowsAt(h)
            .sort((a, b) => Number(b.id) - Number(a.id))
            .map((a) => ({ ...authJson(w, a, h), id: undefined }))
        )
      }
    })

    test('the feed of every block with items', async () => {
      for (const h of changeHeights) {
        const body = ok(await api('/v5/indexer/changes?limit=1024', h))
        expectFeed(
          body.activity,
          w.items.filter((i) => i.height === h),
          `block ${h}`
        )
      }
    })
  })

  // Ecosystems: lifecycle, archive, entry moves and include_former, inside and after the windows
  describe('ecosystems', () => {
    // E15: the string was held by the entry the ecosystem left at the block of the move; inside that block the order
    // of the events decides (A21): taken before the move's event, given up after it
    function heldAtMove(eco: string, former: string, vid: string, mh: number): boolean {
      const rows = w
        .vidRowsAt(former, mh)
        .filter(
          (x) => x.vid === vid && x.acquired_height <= mh && (x.replaced_height === null || x.replaced_height >= mh)
        )
      if (rows.length === 0) return false
      const chain = chains.find((c) => mh >= c.initialHeight && mh <= c.lastHeight)
      if (!chain) return true
      const evs = located(chain.block(mh))
      const pos = (pred: (l: Located) => boolean): number => evs.findIndex(pred)
      const move = pos(
        (l) =>
          l.ev.module === 'ec' &&
          l.ev.type === 'update_ecosystem' &&
          l.ev.attrs.ecosystem_id === eco &&
          l.ev.attrs.former_vs_id === former
      )
      if (move < 0) return true
      return rows.some((x) => {
        if (x.acquired_height === mh) {
          const taken = pos((l) => l.ev.module === 'vs' && l.ev.attrs.vs_id === former && l.ev.attrs.vid === vid)
          if (taken >= 0 && taken > move) return false
        }
        if (x.replaced_height === mh) {
          const given = pos(
            (l) =>
              l.ev.module === 'vs' &&
              l.ev.type === 'rotate_verifiable_identifier' &&
              l.ev.attrs.vs_id === former &&
              l.ev.attrs.former === vid
          )
          if (given >= 0 && given < move) return false
        }
        return true
      })
    }

    test('include_former over every identifier the entries ever held, at every height of a window and after it', async () => {
      const rows = w.rows
      const vids = [...new Set(rows.map((r) => r.vid))]
      const heights = new Set<number>([last, nodeFrom])
      for (const e of w.ecoIds())
        for (const v of w.ecos.get(e) ?? [])
          for (const d of [-1, 0, 1]) heights.add(Math.min(last, Math.max(1, v.h + d)))
      for (const r of rows)
        for (const d of [-1, 0, 1]) if (r.replaced_height !== null) heights.add(r.replaced_height + d)
      // after the windows: a block past every transition_until the recording knows
      const ends = [
        ...rows.map((r) => r.transition_until),
        ...w.ecoIds().flatMap((i) => (w.ecos.get(i) ?? []).flatMap((v) => v.s.history.map((x) => x.transition_until))),
      ]
        .filter((x): x is string => x !== null)
        .map((x) => parseNs(x))
      // the blocks around the end of every window: the window is open one block before and closed at the block
      for (const end of ends) {
        for (let h = 1; h <= last; h++) {
          if ((w.times.get(h) ?? 0n) >= end) {
            for (const d of [-1, 0, 1]) heights.add(Math.min(last, Math.max(1, h + d)))
            break
          }
        }
      }
      let bad = 0
      let checked = 0
      for (const h of [...heights].filter((x) => x >= 1 && x <= last).sort((a, b) => a - b)) {
        const t = w.ns(h)
        for (const vid of vids) {
          const want = new Set<string>()
          for (const id of w.ecoIds()) {
            const e = w.ecoAt(id, h)
            if (!e) continue
            if (w.vidsAt(e.vs_id, h, t).includes(vid)) want.add(id)
            // entries the ecosystem left inside the window of its move, whose string matched the entry at the move
            for (const r of e.history) {
              if (r.until_height === null || Number(r.until_height) > h || r.transition_until === null) continue
              if (parseNs(r.transition_until) <= t) continue
              const mh = Number(r.until_height)
              if (heldAtMove(id, r.vs_id, vid, mh)) want.add(id)
            }
          }
          const got = ok(
            await api(`/v5/ecosystem/list?vid=${enc(vid)}&include_former=true&limit=1024`, h)
          ).ecosystems.map((e: any) => e.id)
          const cur = ok(await api(`/v5/ecosystem/list?vid=${enc(vid)}&limit=1024`, h)).ecosystems.map((e: any) => e.id)
          checked++
          const sortedWant = [...want].sort((a, b) => Number(b) - Number(a))
          if (JSON.stringify(got) !== JSON.stringify(sortedWant)) {
            bad++
            if (bad <= 10) out(`include_former mismatch vid=${vid} h=${h} got=${got} want=${sortedWant}`)
          }
          // without include_former only the current holder answers, and always a subset
          for (const id of cur) expect(got).toContain(id)
        }
      }
      out(`include_former checks ${checked}, mismatches ${bad}, windows ends ${ends.length}`)
      expect(bad).toBe(0)
    }, 600_000)

    test('every filter of the list equals the selection over the model, at the tip', async () => {
      const models = w
        .ecoIds()
        .filter((i) => w.ecoAt(i, last))
        .map((i) => ecosystemJson(w, i, last))
      const ids = (rows: any[]) => rows.map((r) => r.id)
      const desc = (rows: any[]) => [...rows].sort((a, b) => Number(b.id) - Number(a.id))
      for (const archived of [true, false])
        expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `archived=${archived}`, last))).toEqual(
          ids(desc(models.filter((e) => e.archived === archived)))
        )
      for (const cid of new Set(models.map((e) => e.corporation_id)))
        expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `corporation_id=${cid}`, last))).toEqual(
          ids(desc(models.filter((e) => e.corporation_id === cid)))
        )
      for (const e of models)
        expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `vs_id=${e.vs_id}`, last))).toEqual(
          ids(desc(models.filter((x) => x.vs_id === e.vs_id)))
        )
      for (const n of [0, 1, 2, 3, 5, 100]) {
        expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `min_active_schemas=${n}`, last))).toEqual(
          ids(desc(models.filter((e) => e.active_schemas >= n)))
        )
        expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `max_active_schemas=${n}`, last))).toEqual(
          ids(desc(models.filter((e) => e.active_schemas < n)))
        )
      }
      const mid = models[Math.floor(models.length / 2)]
      expect(ids(await pages('/v5/ecosystem/list', 'ecosystems', `modified_after=${enc(mid.modified)}`, last))).toEqual(
        ids(desc(models.filter((e) => parseNs(e.modified) > parseNs(mid.modified))))
      )
    }, 300_000)
  })

  // VS-QRY and CO-QRY fields M3a completes
  describe('ecosystem_ids and controlled_ecosystem_ids', () => {
    test('every entry and corporation at every height where an ecosystem changes, the block before and the last block', async () => {
      const num = (a: string, b: string): number => Number(a) - Number(b)
      const hs = around(
        w.ecoIds().flatMap((id) => (w.ecos.get(id) ?? []).map((v) => v.h)),
        1,
        last,
        [last]
      )
      let seen = 0
      for (const h of hs) {
        const vs = ok(await api('/v5/verifiable-service/list?limit=1024', h)).verifiable_services
        for (const v of vs) {
          const want = w
            .ecoIds()
            .filter((id) => w.ecoAt(id, h)?.vs_id === v.id)
            .sort(num)
          expect({ h, id: v.id, ids: v.ecosystem_ids }).toEqual({ h, id: v.id, ids: want })
          if (want.length > 0) seen++
        }
        const co = ok(await api('/v5/corporation/list?limit=1024', h)).corporations
        for (const c of co) {
          const want = w
            .ecoIds()
            .filter((id) => {
              const e = w.ecoAt(id, h)
              return e !== undefined && w.ownerOf(e.vs_id) === c.id
            })
            .sort(num)
          expect({ h, id: c.id, ids: c.controlled_ecosystem_ids }).toEqual({ h, id: c.id, ids: want })
        }
      }
      out(`ecosystem_ids: ${hs.length} heights, ${seen} entries with ecosystems`)
      expect(seen).toBeGreaterThan(0)
    }, 300_000)
  })

  // Exchange rates: expiry at the exact block, Get Price over the matrix, authorizations
  describe('exchange rates', () => {
    // the first height whose block time reaches the time, within [from, last]
    function firstReach(raw: string, from: number): number | null {
      const t = parseNs(raw)
      for (let h = from; h <= last; h++) {
        const ns = w.times.get(h)
        if (ns !== undefined && ns >= t) return h
      }
      return null
    }

    test('expired and usable flip at the block that reaches `expires`, for every version of every rate', async () => {
      let n = 0
      for (const id of w.rateIds()) {
        for (const v of w.rates.get(id) ?? []) {
          const reach = firstReach(v.s.expires, v.h)
          if (reach === null || reach <= v.h) continue
          // the version is in force at the blocks before the next version of the rate
          const next = (w.rates.get(id) ?? []).find((x) => x.h > v.h)?.h ?? last + 1
          for (const h of [reach - 1, reach]) {
            if (h < v.h || h >= next) continue
            const got = ok(await api(`/v5/exchange-rate/get?id=${id}`, h)).exchange_rate
            expect({ id, h, expired: got.expired, usable: got.usable }).toEqual({
              id,
              h,
              expired: h === reach,
              usable: h !== reach && got.state,
            })
            n++
            if (h >= nodeFrom) {
              const nd = await node(`/xr/v1/get?id=${id}`, h)
              expect({ id, h, state: nd.json?.exchange_rate?.state, expires: nd.json?.exchange_rate?.expires }).toEqual(
                {
                  id,
                  h,
                  state: got.state,
                  expires: got.expires,
                }
              )
            }
          }
        }
      }
      out(`rate expiry checks ${n}`)
      expect(n).toBeGreaterThan(0)
    }, 300_000)

    test('authorizations expire at the block that reaches `expiration`: expired, only_active and include_deleted', async () => {
      let n = 0
      for (const row of w.auths) {
        for (const v of row.versions) {
          const reach = firstReach(v.s.expiration, v.h)
          if (reach === null || reach <= v.h) continue
          const next = row.versions.find((x) => x.h > v.h)?.h ?? last + 1
          for (const h of [reach - 1, reach]) {
            if (h < v.h || h >= next) continue
            const body = ok(
              await api(`/v5/exchange-rate/authorizations?xr_id=${v.s.xr_id}&limit=1024&include_deleted=true`, h)
            )
            const mine = body.authorizations.find((a: any) => a.id === v.s.id)
            expect({ h, id: v.s.id, expired: mine?.expired }).toEqual({ h, id: v.s.id, expired: h === reach })
            const active = ok(
              await api(`/v5/exchange-rate/authorizations?xr_id=${v.s.xr_id}&only_active=true&limit=1024`, h)
            )
            const listed = active.authorizations.some((a: any) => a.id === v.s.id)
            expect({ h, id: v.s.id, listed }).toEqual({ h, id: v.s.id, listed: h !== reach && !v.s.deleted })
            n++
          }
        }
      }
      out(`authorization expiry checks ${n}`)
    }, 300_000)

    test('the usable filter and the xr list at every height around an expiry', async () => {
      const hs = new Set<number>()
      for (const id of w.rateIds())
        for (const v of w.rates.get(id) ?? []) {
          const r = firstReach(v.s.expires, v.h)
          if (r !== null) for (const d of [-1, 0, 1]) if (r + d >= 1 && r + d <= last) hs.add(r + d)
        }
      for (const h of [...hs].sort((a, b) => a - b)) {
        const all = w
          .rateIds()
          .filter((i) => w.rateAt(i, h))
          .map((i) => rateJson(w, i, h))
        for (const u of [true, false]) {
          const got = (await pages('/v5/exchange-rate/list', 'exchange_rates', `usable=${u}`, h)).map((r) => r.id)
          expect({ h, u, got }).toEqual({
            h,
            u,
            got: all
              .filter((r) => r.usable === u)
              .sort((a, b) => Number(b.id) - Number(a.id))
              .map((r) => r.id),
          })
        }
      }
    }, 300_000)

    test('Get Price over the price matrix at every block that changes a rate, API against node and model', async () => {
      const amounts = [
        '0',
        '1',
        '7',
        '999999',
        '1000000',
        '123456789012345678',
        '18446744073709551615',
        '340282366920938463463374607431768211455',
      ]
      let n = 0
      const mism: string[] = []
      for (const h of around(
        [...w.rateIds()].flatMap((id) => (w.rates.get(id) ?? []).map((v) => v.h)),
        1,
        last,
        [last]
      )) {
        const rates = w
          .rateIds()
          .filter((i) => w.rateAt(i, h))
          .map((i) => rateJson(w, i, h))
        const pairs = rates.map((r) => ({
          bt: r.base_asset_type,
          b: r.base_asset,
          qt: r.quote_asset_type,
          q: r.quote_asset,
          r,
        }))
        // the pairs of the rates, a pair with no rate, identical assets, a reversed pair
        const extra = [
          { bt: 'FIAT', b: 'USD', qt: 'COIN', q: 'uvna', r: undefined },
          { bt: 'COIN', b: 'uvna', qt: 'COIN', q: 'uvna', r: undefined },
          { bt: 'COIN', b: 'uvna', qt: 'FIAT', q: 'USD', r: undefined },
          { bt: 'FIAT', b: 'JPY', qt: 'FIAT', q: 'EUR', r: undefined },
        ]
        for (const p of [...pairs, ...extra]) {
          for (const a of amounts) {
            const qs = `base_asset_type=${p.bt}&base_asset=${p.b}&quote_asset_type=${p.qt}&quote_asset=${p.q}&amount=${a}`
            const got = await api(`/v5/exchange-rate/price?${qs}`, h)
            n++
            expect([got.status < 500]).toEqual([true])
            if (p.r && got.status === 200 && p.r.usable)
              expect(got.json.price).toBe(String(priceOf(BigInt(a), p.r.rate, p.r.rate_scale)))
            if (h >= nodeFrom) {
              const nd = await node(`/xr/v1/price?${qs}`, h)
              const nodeOk = nd.status === 200
              const apiOk = got.status === 200
              if (nodeOk !== apiOk || (nodeOk && nd.json.price !== got.json.price))
                mism.push(
                  `h=${h} ${qs} api=${got.status}:${got.json?.price ?? got.json?.detail} node=${nd.status}:${nd.json?.price ?? nd.json?.message}`
                )
            }
          }
        }
      }
      out(`price checks ${n}, node differences ${mism.length}`)
      for (const m of mism.slice(0, 40)) out(`  ${m}`)
      expect(mism).toEqual([])
    }, 900_000)
  })

  // QRY-6 routing of the ec, cs and xr events
  describe('QRY-6 routing', () => {
    test('every M3a event of the feed is the model event, with vs_ids, vids, corporation_ids and network', async () => {
      const events = (await allEvents()).filter((e) => ['ec', 'cs', 'xr'].includes(e.event?.module ?? e.module ?? ''))
      const want = expectedEvents(w).filter((e) => e.event && ['ec', 'cs', 'xr'].includes(e.event.module))
      expect(canon(events.map(lineOf))).toEqual(canon(want.map(lineOfExp)))
      const byLine = new Map<string, any[]>()
      for (const e of events) byLine.set(lineOf(e), [...(byLine.get(lineOf(e)) ?? []), e])
      const used = new Map<string, number>()
      for (const x of [...want].sort((p, q) => p.seq - q.seq)) {
        const line = lineOfExp(x)
        const k = used.get(line) ?? 0
        used.set(line, k + 1)
        const got = byLine.get(line)?.[k]
        const r = routingOf(w, x)
        expect({
          line,
          vs_ids: [...got.vs_ids].sort(),
          corporation_ids: [...got.corporation_ids].sort(),
          network: got.network,
        }).toEqual({
          line,
          vs_ids: [...r.vs_ids].sort(),
          corporation_ids: [...r.corporation_ids].sort(),
          network: r.network,
        })
        expect({ line, vids: [...got.vids].sort() }).toEqual({ line, vids: [...r.vids].sort() })
      }
      out(`M3a events ${events.length}`)
    }, 300_000)

    test('every routing filter equals the selection over the unfiltered feed', async () => {
      const all = await allEvents()
      const vsIds = [...new Set(all.flatMap((e) => e.vs_ids))].slice(0, 12)
      const corps = [...new Set(all.flatMap((e) => e.corporation_ids))].slice(0, 12)
      const vids = [...new Set(all.flatMap((e) => e.vids))].slice(0, 12)
      const filters: Filter[] = [
        { network: true } as any,
        { network: false } as any,
        ...vsIds.map((v) => ({ vs_ids: [v] }) as any),
        { vs_ids: vsIds.slice(0, 5) } as any,
        ...corps.map((c) => ({ corporation_ids: [c] }) as any),
        { corporation_ids: corps.slice(0, 4), network: false } as any,
        ...vids.map((v) => ({ vids: [v] }) as any),
      ]
      for (const f of filters) {
        const got = await allEvents(queryOf(f))
        expect({ f: queryOf(f), lines: got.map((e) => e.id) }).toEqual({
          f: queryOf(f),
          lines: select(all, f).map((e) => e.id),
        })
      }
      out(`routing filters ${filters.length} over ${all.length} events`)
    }, 300_000)
  })

  // Parity with the node routes that exist
  describe('parity with the node', () => {
    // the node holds its current chain only
    const nodeHeights = (heights: number[]): number[] => around(heights, Math.max(1, nodeFrom), last, [last, nodeFrom])

    test('ecosystems: /ec/v1/get against ES-QRY-1 at every height where an ecosystem changes, the block before and the tip', async () => {
      let n = 0
      for (const id of w.ecoIds()) {
        for (const h of nodeHeights((w.ecos.get(id) ?? []).map((v) => v.h))) {
          const a = await api(`/v5/ecosystem/get/${id}`, h)
          const nd = await node(`/ec/v1/get?id=${id}`, h)
          if (nd.status !== 200 || !nd.json?.ecosystem) {
            expect([id, h, a.status]).toEqual([id, h, 404])
            continue
          }
          const keys = ['id', 'vs_id', 'created', 'archived', 'language', 'active_version']
          expect({ id, h, ...pick(ok(a).ecosystem, keys) }).toEqual({ id, h, ...pick(nd.json.ecosystem, keys) })
          n++
        }
      }
      out(`ecosystem parity checks ${n}`)
      expect(n).toBeGreaterThan(0)
    }, 300_000)

    test('rates: /xr/v1/get against XR-QRY-1 at every height where a rate or authorization changes', async () => {
      let n = 0
      const authHeights = w.auths.flatMap((a) => a.versions.map((v) => v.h))
      for (const id of w.rateIds()) {
        const hs = nodeHeights([...(w.rates.get(id) ?? []).map((v) => v.h), ...authHeights])
        for (const h of hs) {
          const a = await api(`/v5/exchange-rate/get?id=${id}`, h)
          const nd = await node(`/xr/v1/get?id=${id}`, h)
          if (nd.status !== 200) {
            expect([id, h, a.status]).toEqual([id, h, 404])
            continue
          }
          const body = ok(a)
          const keys = [
            'id',
            'base_asset_type',
            'base_asset',
            'quote_asset_type',
            'quote_asset',
            'rate',
            'rate_scale',
            'validity_duration',
            'expires',
            'state',
            'updated',
          ]
          expect({ id, h, ...pick(body.exchange_rate, keys) }).toEqual({ id, h, ...pick(nd.json.exchange_rate, keys) })
          const mine = body.authorizations
            .map((x: any) => `${x.feeder}|${x.expiration}|${x.min_interval}|${x.max_deviation_bps}`)
            .sort()
          const theirs = (nd.json.authorizations ?? [])
            .map((x: any) => `${x.feeder}|${x.expiration}|${x.min_interval}|${x.max_deviation_bps}`)
            .sort()
          expect({ id, h, mine }).toEqual({ id, h, mine: theirs })
          n++
        }
      }
      out(`rate parity checks ${n}`)
      expect(n).toBeGreaterThan(0)
    }, 600_000)

    test('schemas: /cs/v1/get, /cs/v1/list and /cs/v1/js against CS-QRY-1, -2, -3 and the digests', async () => {
      let n = 0
      let digests = 0
      for (const id of w.schemaIds()) {
        for (const h of nodeHeights((w.schemas.get(id) ?? []).map((v) => v.h))) {
          const a = await api(`/v5/credential-schema/get/${id}`, h)
          const nd = await node(`/cs/v1/get/${id}`, h)
          if (nd.status !== 200 || !nd.json?.schema) {
            expect([id, h, a.status]).toEqual([id, h, 404])
            continue
          }
          const s = ok(a).schema
          const ns = nd.json.schema
          const keys = Object.keys(ns).filter((k) => !['json_schema', 'root_accreditation_ids'].includes(k))
          expect({ id, h, ...pick(s, keys) }).toEqual({ id, h, ...pick(ns, keys) })
          // the node re-ids the stored string with the chain id of its current genesis; everything else is equal
          const norm = (t: string) => t.replace(/"\$id":"[^"]*"/, '"$id":"*"')
          expect({ id, h, js: norm(s.json_schema) }).toEqual({ id, h, js: norm(ns.json_schema) })
          if (!(restart <= h)) expect({ id, h, js: s.json_schema }).toEqual({ id, h, js: ns.json_schema })
          // derived fields recomputed from the node's stored string with the spec's rules (S12, S13, S14, S15)
          const parsed = JSON.parse(ns.json_schema)
          const digest = digestSri(ns.json_schema)
          expect({
            id,
            h,
            title: s.title,
            description: s.description,
            digest: s.json_schema_digest_sri,
            ecs: s.ecs_kind,
          }).toEqual({
            id,
            h,
            title: parsed.title,
            description: parsed.description,
            digest,
            ecs: ecsKindOf(digest),
          })
          expect(s.json_schema_id).toBe(JSON.parse(s.json_schema).$id)
          n++
          const js = await fetch(`${API}/v5/credential-schema/js/${id}`, { headers: { 'At-Block-Height': String(h) } })
          const nodeJs = await node(`/cs/v1/js/${id}`, h)
          if (nodeJs.status === 200) {
            // the node serves the stored (canonical) string, with the current chain id in `$id`
            const body = await js.text()
            const nodeBody = nodeJs.text
            const strip = (t: string) => t.replace(/"\$id":"[^"]*"/, '"$id":"*"')
            expect({ id, h, js: strip(body) }).toEqual({ id, h, js: strip(nodeBody) })
            digests++
          }
        }
      }
      for (const h of nodeHeights(changeHeights)) {
        for (const eid of w.ecoIds()) {
          if (!w.ecoAt(eid, h)) continue
          const mine = (await pages('/v5/credential-schema/list', 'schemas', `ecosystem_id=${eid}`, h, 1024))
            .map((x) => x.id)
            .sort((x, y) => Number(x) - Number(y))
          const nd = await node(`/cs/v1/list?ecosystem_id=${eid}`, h)
          if (nd.status !== 200) continue
          const theirs = (nd.json.schemas ?? [])
            .map((x: any) => x.id)
            .sort((x: string, y: string) => Number(x) - Number(y))
          expect({ h, eid, mine }).toEqual({ h, eid, mine: theirs })
        }
      }
      out(`schema parity checks ${n}, js bytes ${digests}`)
      expect(n).toBeGreaterThan(0)
    }, 900_000)
  })
})
