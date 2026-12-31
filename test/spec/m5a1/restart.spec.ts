// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Genesis seeding and restarts from an export (spec L5473-5493): GENESIS items, equal entities, GENESIS_REMOVED
import { acJson, expectLike, joinsAt, ptdJson } from './_expected'
import { alive, at, blockItems, close, expectOk, type Fx, getAt, openFiles, pages, ptdKey } from './_fixture'
import { apiKey, expectItemLike, modelKey } from './_items'
import { type Item, MARKER_KEYS, World as W, type World } from './_model'
import { DATASETS, loadChain, SYNTHETIC } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(600_000)

interface Case {
  name: string
  files: string[]
  w: World
}

const CASES: Case[] = [
  ...DATASETS.map((d) => ({ name: d.name, files: d.files, w: worldOf(d) })),
  ...SYNTHETIC.map((s) => ({
    name: `synthetic ${s.name}`,
    files: s.files,
    w: new W(s.files.map((f) => loadChain(f))),
  })),
].filter((c) => c.w.ac.size > 0 || c.w.ptd.length > 0)

const D18 = BigInt(10) ** BigInt(18)
const scaled = (v: string): bigint => BigInt(v.replace('.', ''))
const dec18 = (v: bigint): string => `${v / D18}.${(v % D18).toString().padStart(18, '0')}`

describe.each(CASES)('restart $name', (c) => {
  const w = c.w
  let fx: Fx
  beforeAll(async () => {
    fx = await openFiles(c.name.replace(/\W+/g, '_'), c.files, 'rs', w)
    await alive(fx, '/v5/trust-deposit/participations')
  }, 600_000)
  afterAll(() => close(fx))

  const genesisItems = async (h: number, type: string) =>
    (await blockItems(fx, h)).filter((i) => i.origin === 'GENESIS' && i.entity_type === type)
  const modelGenesis = (h: number, type: string): Item[] =>
    w.items.filter((i) => i.origin === 'GENESIS' && i.height === h && i.entity_type === type)

  it('each seeded or changed accreditation has one GENESIS item with the full state, equal ones have none', async () => {
    for (const r of w.restart) {
      const got = await genesisItems(r.height, 'ACCREDITATION')
      const want = modelGenesis(r.height, 'ACCREDITATION')
      expect(got.map(apiKey).sort()).toEqual(want.map(modelKey).sort())
      for (const m of want) {
        const g = got.find((x) => x.entity_key === m.entity_key)
        const ended = m.changes.end_reason === undefined && w.ac.get(m.entity_key)?.end?.height === r.height
        expectItemLike(g, m, `genesis ${m.entity_key}@${r.height}`, ended ? MARKER_KEYS : [])
        expect(g.event).toBeNull()
        expect(g.attributes).toEqual({})
        expect(g.tx_hash).toBeNull()
        expect(g.time).toBe(w.chains.find((x) => x.initialHeight === r.height)?.genesisTime)
      }
      for (const id of r.ac.kept) expect(got.find((x) => x.entity_key === id)).toBeUndefined()
    }
  })

  it('each seeded or changed deposit has one GENESIS item with the full state including the ledger columns, equal ones have none', async () => {
    for (const r of w.restart) {
      const got = await genesisItems(r.height, 'PARTICIPATION_TRUST_DEPOSIT')
      const want = modelGenesis(r.height, 'PARTICIPATION_TRUST_DEPOSIT')
      expect(got.map(apiKey).sort()).toEqual(want.map(modelKey).sort())
      for (const m of want)
        expectItemLike(
          got.find((x) => x.entity_key === m.entity_key),
          m,
          `genesis ${m.entity_key}@${r.height}`
        )
      for (const k of r.ptd.kept) expect(got.find((x) => x.entity_key === k)).toBeUndefined()
    }
  })

  it('a live entry absent from the export ends GENESIS_REMOVED at the first block of the new segment', async () => {
    for (const r of w.restart) {
      const g = w.chains.find((x) => x.initialHeight === r.height)
      for (const id of r.ac.removed) {
        const a = expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, r.height)).accreditation
        expect([a.deleted, a.end_reason, a.deleted_height, a.deleted_tx_hash, a.swept_height]).toEqual([
          true,
          'GENESIS_REMOVED',
          String(r.height),
          null,
          null,
        ])
        expect(a.deleted_at).toBe(g?.genesisTime)
        expect(expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, r.height - 1)).accreditation.deleted).toBe(false)
        const item = (await genesisItems(r.height, 'ACCREDITATION')).find((x) => x.entity_key === id)
        expect(item.changes.end_reason).toBe('GENESIS_REMOVED')
        expect(item.changes.deleted_height).toBe(String(r.height))
      }
      for (const k of r.ptd.removed) {
        const [vs, schema, role] = k.split('/')
        const d = expectOk(
          await getAt(fx, `/v5/trust-deposit/participation?vs_id=${vs}&schema_id=${schema}&role=${role}`, r.height)
        ).participation_trust_deposit
        expect([d.deleted, d.end_reason, d.deleted_height, d.deleted_tx_hash]).toEqual([
          true,
          'GENESIS_REMOVED',
          String(r.height),
          null,
        ])
        expect(d.deleted_at).toBe(g?.genesisTime)
      }
    }
  })

  // The entries above one the restart adds, removes, changes or ends, before and after it
  const COUNTER = /^(accreditations|children)/
  const ancestorsOfChanged = (r: (typeof w.restart)[number]): Set<string> => {
    const out = new Set<string>()
    const ended = [...w.ac].filter(([, x]) => x.end?.height === r.height).map(([id]) => id)
    for (const h of [r.height - 1, r.height])
      for (const id of [...r.ac.added, ...r.ac.removed, ...r.ac.different, ...ended]) {
        const seen = new Set<string>([id])
        let row = w.ac.get(id)
        let up = row ? w.stateOf(row, h)?.validator_accreditation_id : null
        while (up && !seen.has(up)) {
          seen.add(up)
          out.add(up)
          row = w.ac.get(up)
          up = row ? w.stateOf(row, h)?.validator_accreditation_id : null
        }
      }
    return out
  }

  // Every `fiat_value` is its `tu` at the peg in force; the rest of the body is what stays the same
  const pegAt = async (h: number): Promise<bigint> =>
    scaled(expectOk(await getAt(fx, '/v5/trust-deposit/participations?limit=1', h)).tu_peg_value)
  const checkFiat = (v: any, peg: bigint, where: string): any => {
    if (Array.isArray(v)) return v.map((x) => checkFiat(x, peg, where))
    if (v === null || typeof v !== 'object') return v
    if ('fiat_value' in v)
      expect({ where, fiat: v.fiat_value }).toEqual({ where, fiat: dec18((scaled(v.tu) * peg) / D18) })
    return Object.fromEntries(
      Object.entries(v)
        .filter(([k]) => k !== 'fiat_value')
        .map(([k, x]) => [k, checkFiat(x, peg, where)])
    )
  }

  it('an entity the export holds as the indexer does answers the same before and after the restart, with modified untouched', async () => {
    for (const r of w.restart.slice(1)) {
      const pegBefore = await pegAt(r.height - 1)
      const pegAfter = await pegAt(r.height)
      const above = ancestorsOfChanged(r)
      for (const id of r.ac.kept.slice(0, 40)) {
        const row = w.ac.get(id)
        if (!row || row.end !== null) continue
        const a = expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, r.height - 1)).accreditation
        const b = expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, r.height)).accreditation
        // the counters of an entry follow the entries below it, so only an ancestor of an edited entry may differ
        const kept = (x: any) =>
          above.has(id) ? Object.fromEntries(Object.entries(x).filter(([k]) => !COUNTER.test(k))) : x
        expect(kept(checkFiat(b, pegAfter, `${id}@${r.height}`))).toEqual(
          kept(checkFiat(a, pegBefore, `${id}@${r.height - 1}`))
        )
      }
    }
  })

  it('a changed or new entity answers the exported state from the first block of the segment', async () => {
    for (const r of w.restart) {
      for (const id of [...r.ac.added, ...r.ac.different]) {
        const row = w.ac.get(id)
        if (!row) continue
        const h = r.height
        const st = w.stateOf(row, h)
        const j = await joinsAt(fx, h, [st.schema_id])
        expectLike(
          expectOk(await getAt(fx, `/v5/accreditation/get/${id}`, h)).accreditation,
          acJson(w, row, h, j),
          `${id}@${h}`
        )
      }
      for (const k of [...r.ptd.added, ...r.ptd.different]) {
        const [vs, schema, role] = k.split('/')
        const row = w.ptdOf(vs, schema, role, r.height)
        if (!row) continue
        const j = await joinsAt(fx, r.height, [schema])
        expectLike(
          expectOk(
            await getAt(fx, `/v5/trust-deposit/participation?vs_id=${vs}&schema_id=${schema}&role=${role}`, r.height)
          ).participation_trust_deposit,
          ptdJson(w, row, r.height, j),
          `${k}@${r.height}`
        )
      }
    }
  })

  it('the schema root lists follow the export: the list of each schema at the first block of a segment is the exported one', async () => {
    for (const r of w.restart) {
      // a schema that does not exist yet at the block is a 404, so only the schemas the list shows are read
      const present = new Set(
        (await pages(fx, '/v5/credential-schema/list', 'schemas', '', at(r.height))).map((x: any) => x.id)
      )
      for (const s of w.roots.keys()) {
        if (!present.has(String(s))) continue
        const got = expectOk(await getAt(fx, `/v5/credential-schema/get/${s}`, r.height))
        expect(got.schema.root_accreditation_ids).toEqual(w.rootsOf(s, r.height))
      }
    }
  })

  it('a deposit with no entry and a ledger is seeded live; no deposit key appears twice live', async () => {
    const rows = expectOk(await getAt(fx, '/v5/trust-deposit/participations?limit=1024')).participation_trust_deposits
    const keys = rows.map((x: any) => `${x.vs_id}/${x.schema_id}/${x.role}`)
    expect(new Set(keys).size).toBe(keys.length)
    expect(keys.sort()).toEqual(w.livePtd(w.lastHeight).map(ptdKey).sort())
  })
})
