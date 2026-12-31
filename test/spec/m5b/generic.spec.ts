// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The generic methods where the derived fields of M5b change by time or by a neighbour (L1370-1412, L2500): List Changes
// (IDX-INDEXER-QRY-5) holds the items of the events and nothing for a state that opens (FUTURE), closes (a window), is
// barred or excluded and lifted; the WebSocket filters (IDX-INDEXER-SUB-1) deliver the same items as the REST feed.
import { type Filter, queryOf, select } from '../m1b/_expect'
import { allEvents, at, walkChanges } from '../m1b/_http'
import { connect, subscribe, type WsClient } from '../m1b/_ws'
import { alive, close, type Fx, flipOf, open, WITH_AC, worldsOf } from './_fixture'
import { type Api, dbName, notifyProcessed, startApi, syncRecording } from './_harness'
import type { Item } from './_model'

jest.setTimeout(900_000)

const TYPES = ['ACCREDITATION', 'PARTICIPATION_TRUST_DEPOSIT', 'TRUST_DEPOSIT', 'ECOSYSTEM_BAR']

const apiKey = (i: any): string =>
  [
    i.origin,
    i.height,
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.event ? `${i.event.module}/${i.event.type}` : '-',
  ].join('|')
const modelKey = (i: Item): string =>
  [
    i.origin,
    String(i.height),
    i.tx_hash,
    i.msg_index,
    i.entity_type,
    i.entity_key,
    i.type ? `${i.module}/${i.type}` : '-',
  ].join('|')

// Names an item never carries in `changes`, `previous` or `attributes`: they are derived at read
const DERIVED = [
  'accreditation_state',
  'renewal_pending',
  'active',
  'recognized',
  'excluded_above',
  'barred',
  'creation_path',
  'accreditations',
  'accreditations_ecosystem',
  'accreditations_issuer_grantor',
  'accreditations_issuer',
  'accreditations_verifier_grantor',
  'accreditations_verifier',
  'accreditations_holder',
  'participations',
  'participations_ecosystem',
  'participations_issuer_grantor',
  'participations_issuer',
  'participations_verifier_grantor',
  'participations_verifier',
  'participations_holder',
  'children',
  'children_issuer_grantor',
  'children_issuer',
  'children_verifier_grantor',
  'children_verifier',
  'children_holder',
  'ecosystem_slash_events',
  'fiat_value',
  'pending_validations',
  'active_root_accreditation_id',
  'available_actions',
  'unavailable_actions',
  'corporation_available_actions',
  'validator_available_actions',
  'controller_available_actions',
  'onboarding_eligibility',
  'vid',
  'validator_vs_id',
  'validator_corporation_id',
]

const sockets: WsClient[] = []
const apis: Api[] = []

afterAll(async () => {
  for (const s of sockets) s.close()
  for (const a of apis) await a.close()
})

describe.each(WITH_AC())('generic methods with the derived fields of M5b $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  let items: any[] = []
  const byHeight = new Map<number, any[]>()

  // An entry whose derived state changed at a block with no item of its own (a time or a neighbour changed it)
  const ticks = (() => {
    const out: { h: number; id: string; vs: string; corp: string; what: string }[] = []
    const own = new Set(
      w.items.filter((i) => i.entity_type === 'ACCREDITATION').map((i) => `${i.height}|${i.entity_key}`)
    )
    for (const h of flipOf(wd)) {
      if (h <= w.firstHeight) continue
      const before = new Map(d.views(h - 1).map((v) => [v.id, v]))
      for (const v of d.views(h)) {
        const p = before.get(v.id)
        if (!p || own.has(`${h}|${v.id}`)) continue
        const what = [
          p.state !== v.state ? `${p.state}>${v.state}` : '',
          p.barred !== v.barred ? `barred=${v.barred}` : '',
          p.excluded_above !== v.excluded_above ? `excluded_above=${v.excluded_above}` : '',
          p.recognized !== v.recognized ? `recognized=${v.recognized}` : '',
        ]
          .filter(Boolean)
          .join(',')
        if (what) out.push({ h, id: v.id, vs: v.st.vs_id, corp: v.corp, what })
      }
      if (out.length > 400) break
    }
    return out
  })()

  beforeAll(async () => {
    fx = await open(ds, 'gen')
    await alive(fx, '/v5/accreditation/list')
    const pages = await walkChanges(fx.api, w.firstHeight, w.lastHeight)
    items = pages.flatMap((p) => p.body.activity)
    for (const p of pages) byHeight.set(p.height, p.body.activity)
  }, 900_000)
  afterAll(() => close(fx))

  describe('QRY-5 changes', () => {
    it('the items of the accreditation, deposit and bar entities are those of the model, each once: no item for a derived state', () => {
      const model = w.items.filter((i) => TYPES.includes(i.entity_type)).map(modelKey)
      const got = items.filter((i) => TYPES.includes(i.entity_type)).map(apiKey)
      expect(got.sort()).toEqual(model.sort())
    })

    it('no item carries a derived field in changes, previous or attributes', () => {
      for (const i of items) {
        for (const part of ['changes', 'previous', 'attributes'] as const) {
          const keys = Object.keys(i[part] ?? {})
          // `vid` and `participations` are stored on other entities, derived on an accreditation
          const stored = (x: string) =>
            (x === 'vid' && i.entity_type !== 'ACCREDITATION') ||
            (x === 'participations' && i.entity_type === 'ECOSYSTEM_BAR')
          const bad = keys.filter((x) => DERIVED.includes(x) && !stored(x))
          expect({ k: apiKey(i), part, bad }).toEqual({
            k: apiKey(i),
            part,
            bad: [],
          })
        }
      }
    })

    it('a block where an entry opened (FUTURE to ACTIVE), closed (a window ended), or was barred by a neighbour writes no item for it', () => {
      for (const t of ticks.slice(0, 120)) {
        const here = (byHeight.get(t.h) ?? []).filter((i) => i.entity_type === 'ACCREDITATION' && i.entity_key === t.id)
        expect({ t, items: here.map(apiKey) }).toEqual({ t, items: [] })
      }
    })

    it('an exclusion and a lift write the deposit item and no accreditation item, whatever flags they flip', () => {
      const excl = w.items.filter((i) => i.type === 'set_corporation_exclusion')
      for (const m of excl) {
        const here = byHeight.get(m.height) ?? []
        expect(
          here.some((i) => i.entity_type === 'TRUST_DEPOSIT' && i.event?.type === 'set_corporation_exclusion')
        ).toBe(true)
        expect(
          here.filter((i) => i.entity_type === 'ACCREDITATION' && i.event?.type === 'set_corporation_exclusion')
        ).toEqual([])
      }
    })

    it('every block of the recording that holds items is reached by next_change_at, and a tick block with none is not listed', () => {
      const withItems = new Set(w.items.map((i) => i.height))
      for (const t of ticks.slice(0, 120)) {
        if (withItems.has(t.h)) continue
        expect({ t, listed: byHeight.has(t.h) }).toEqual({ t, listed: false })
      }
    })
  })

  describe('SUB-1 filters', () => {
    const seg1Last = w.segStarts.length > 1 ? w.segStarts[1] - 1 : w.lastHeight
    const inSeg1 = (h: number) => h >= w.firstHeight + 4 && h + 6 <= seg1Last

    async function run(name: string, n: number, h: number, filter: Filter, expectIn?: (events: any[]) => void) {
      const from = h - 3
      const to = Math.min(h + 6, seg1Last)
      const db = dbName(`sub_${ds.name}_${n}`)
      await syncRecording(db, ds.files[0], { to: from })
      const api = await startApi(db)
      apis.push(api)
      const { ws, ready } = await connect(api)
      sockets.push(ws)
      expect({ name, block: ready.block }).toEqual({ name, block: String(from + 1) })
      expect((await subscribe(ws, filter as Record<string, unknown>)).type).toBe('subscribed')
      await syncRecording(db, ds.files[0], { to })
      await notifyProcessed(db)
      const blocks = await ws.blocks(to - from)
      expect(blocks.map((b) => b.block)).toEqual(Array.from({ length: to - from }, (_, i) => String(from + 1 + i)))
      for (const b of blocks) {
        const bh = Number(b.block)
        expect({ name, bh, events: b.events }).toEqual({
          name,
          bh,
          events: await allEvents(api, [queryOf(filter), `after_block_height=${bh - 1}`].join('&'), at(bh)),
        })
      }
      const streamed = blocks.flatMap((b) => b.events)
      const unfiltered = await allEvents(api, `after_block_height=${from}`, at(to))
      expect(streamed.map((e) => e.id)).toEqual(select(unfiltered, filter).map((e) => e.id))
      expectIn?.(blocks.find((b) => Number(b.block) === h)?.events ?? [])
      ws.close()
    }

    const pickTick = (what: RegExp) => ticks.find((t) => inSeg1(t.h) && what.test(t.what))

    it.each([
      ['an entry opens (FUTURE to ACTIVE)', />ACTIVE/, 'FUTURE'],
      ['a window closes (ACTIVE to EXPIRED)', /ACTIVE>EXPIRED/, 'ACTIVE'],
      ['a neighbour is barred or excluded', /barred=true|excluded_above=true/, ''],
      ['a bar or an exclusion is lifted', /barred=false|excluded_above=false/, ''],
    ] as const)('vs_ids of the entry: at the block where %s no item of the entry arrives', async (name, re, from) => {
      const t = ticks.find((x) => inSeg1(x.h) && re.test(x.what) && (from === '' || x.what.startsWith(from)))
      if (!t) return
      await run(name, 1 + Math.abs(name.length), t.h, { vs_ids: [t.vs] }, (events) => {
        expect(events.filter((e) => e.entity_type === 'ACCREDITATION' && e.entity_key === t.id)).toEqual([])
      })
    })

    it('corporation_id of the owner: the same, and the owner of a barred entry gets the items of its own events only', async () => {
      const t = pickTick(/barred=true|excluded_above=true|ACTIVE>EXPIRED|>ACTIVE/)
      if (!t) return
      await run('owner', 11, t.h, { corporation_id: t.corp }, (events) => {
        expect(events.filter((e) => e.entity_type === 'ACCREDITATION' && e.entity_key === t.id)).toEqual([])
      })
    })

    it('the exclusion and the lift of a corporation reach the filters of the corporation and of each of its entries', async () => {
      const excl = w.items.filter(
        (i) =>
          i.type === 'set_corporation_exclusion' &&
          i.entity_type === 'TRUST_DEPOSIT' &&
          i.origin !== 'GENESIS' &&
          inSeg1(i.height)
      )
      const picks = [excl.find((i) => i.changes.excluded === true), excl.find((i) => i.changes.excluded === false)]
      let n = 20
      for (const m of picks) {
        if (!m) continue
        const entries = [...w.vsOwner.entries()].filter(([, c]) => c === m.entity_key).map(([vs]) => vs)
        const same = (events: any[]) =>
          expect(events.some((e) => e.entity_type === 'TRUST_DEPOSIT' && e.entity_key === m.entity_key)).toBe(true)
        await run('excl-corp', n++, m.height, { corporation_id: m.entity_key }, same)
        if (entries.length > 0) await run('excl-vs', n++, m.height, { vs_ids: [entries[0]] }, same)
      }
    })
  })
})
