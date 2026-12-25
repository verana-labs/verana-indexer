// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// includeIssuers over a world that changes block by block: the blocks the database narrows to and the Subscribe
// prefilter give what the evaluator gives block by block
import knexFactory from 'knex'
import { BlockData, listChanges, subscribedOf } from '../../../src/api/verifiable-trust/changes'
import { sqlPorts } from '../../../src/api/verifiable-trust/sql_ports'
import type { Selector, VtPorts } from '../../../src/api/verifiable-trust/types'
import { getConfigForEnv } from '../../../src/knexfile'
import { worldDbName } from '../../helper/world_seed'
import { startWorldApi } from './_contract'
import { CHANGES, get } from './_http'
import { BASE_HEIGHT, Chain, EVT } from './_scenario'
import { anchoringOf, baseline, cr, DID, ev, snapshot, svc, T, timeline } from './_world'

jest.setTimeout(600_000)

const WORLD = 'issuers_sql'
const WORLD_DB = worldDbName(WORLD)

const B2 = 'did:web:b2.test'
const A2 = 'did:web:a2.test'
const CHANNELS = ['trust', 'credentials', 'identifiers'] as const
const SELECTORS: Selector[] = [
  { dids: [DID.c], includeIssuers: true },
  { dids: [DID.b], includeIssuers: true },
  { dids: [DID.a], includeIssuers: true },
  { dids: [B2], includeIssuers: true },
  { dids: [A2, DID.c], includeIssuers: true },
  { dids: [DID.ecs], includeIssuers: true },
  { dids: ['did:web:nobody.test'], includeIssuers: true },
  { dids: [], includeIssuers: true },
  { corporationId: '3', includeIssuers: true },
  { corporationId: '2', includeIssuers: true },
  { dids: [DID.c], corporationId: '3', includeIssuers: true },
  { schemaIds: ['2'], includeIssuers: true },
  { dids: [DID.b], schemaIds: ['2'], includeIssuers: true },
]

const fetch = (n: number, did: string, vsId: string) => ({
  events: [EVT('ac', 'trigger_resolver', { vs_id: vsId, vid: did }, n)],
  fetches: [did],
})

let api: Awaited<ReturnType<typeof startWorldApi>>
let db: ReturnType<typeof knexFactory>
let head = BASE_HEIGHT

beforeAll(async () => {
  api = await startWorldApi(timeline([snapshot(BASE_HEIGHT, baseline())], { head: BASE_HEIGHT }), WORLD)
  const base = getConfigForEnv('test')
  db = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: WORLD_DB },
    pool: { min: 0, max: 2 },
  })
  const chain = new Chain(api, baseline(), BASE_HEIGHT)
  const steps: [((s: any) => void) | null, any][] = [
    [
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = false
      },
      fetch(11, DID.a, '2'),
    ],
    [null, {}],
    [
      // C's identity credential is issued by B: R(C) reaches B and A
      (s) => {
        const oc = cr(s, 'oc-c')
        oc.issuerDid = DID.b
        oc.proof = { ok: true, verificationMethod: `${DID.b}#k1`, key: `${DID.b}#k1` }
        Object.assign(anchoringOf(s, 'oc-c'), { payerVsId: '3', issuerVsId: '3' })
      },
      fetch(12, DID.c, '4'),
    ],
    [
      (s) => {
        ev(s, DID.a).credentials[0].proof.ok = true
      },
      fetch(13, DID.a, '2'),
    ],
    [
      (s) => {
        ev(s, DID.b).credentials[0].proof.ok = false
      },
      fetch(14, DID.b, '3'),
    ],
    [
      (s) => {
        svc(s, '3').vids = [
          { vid: DID.b, acquiredHeight: 10, replacedHeight: BASE_HEIGHT + 6, transitionUntil: T(400) },
          { vid: B2, acquiredHeight: BASE_HEIGHT + 6, replacedHeight: null, transitionUntil: null },
        ]
        const copy = structuredClone(ev(s, DID.b))
        copy.did = B2
        s.evaluations.push(copy)
      },
      {
        events: [EVT('vs', 'rotate_verifiable_identifier', { vs_id: '3', former: DID.b, vid: B2 }, 15)],
        fetches: [B2],
      },
    ],
    [
      (s) => {
        svc(s, '2').vids = [
          { vid: DID.a, acquiredHeight: 10, replacedHeight: BASE_HEIGHT + 7, transitionUntil: T(400) },
          { vid: A2, acquiredHeight: BASE_HEIGHT + 7, replacedHeight: null, transitionUntil: null },
        ]
        const copy = structuredClone(ev(s, DID.a))
        copy.did = A2
        s.evaluations.push(copy)
      },
      {
        events: [EVT('vs', 'rotate_verifiable_identifier', { vs_id: '2', former: DID.a, vid: A2 }, 16)],
        fetches: [A2],
      },
    ],
    [
      (s) => {
        ev(s, DID.c).credentials[0].proof.ok = false
      },
      fetch(17, DID.c, '4'),
    ],
    [
      (s) => {
        Object.assign(ev(s, DID.b), { didDocumentFetchedAtBlock: null, didDocumentError: 'UNREACHABLE', keys: [] })
      },
      fetch(18, B2, '3'),
    ],
    [
      // C's identity credential is its own again
      (s) => {
        const oc = cr(s, 'oc-c')
        oc.issuerDid = DID.c
        oc.proof = { ok: true, verificationMethod: `${DID.c}#k1`, key: `${DID.c}#k1` }
        Object.assign(anchoringOf(s, 'oc-c'), { payerVsId: '4', issuerVsId: '4' })
      },
      fetch(19, DID.c, '4'),
    ],
    [
      (s) => {
        ev(s, DID.ecs).didDocumentFetchedAtBlock = 1
      },
      fetch(20, DID.ecs, '1'),
    ],
    // B changes after C stopped relying on it
    [
      (s) => {
        ev(s, B2).credentials[0].proof.ok = false
      },
      fetch(21, B2, '3'),
    ],
    [
      (s) => {
        ev(s, B2).credentials[0].proof.ok = true
      },
      fetch(22, B2, '3'),
    ],
  ]
  for (const [mut, block] of steps) head = await chain.step(mut, block)
})

afterAll(async () => {
  await db?.destroy()
  await api?.close()
})

// What the evaluator gives block by block over every block that holds an envelope: the former scan
async function blockByBlock(
  ports: VtPorts,
  selector: Selector,
  from: number
): Promise<{ block: string; changes: any[] }[]> {
  const all: VtPorts = { ...ports, issuerReach: async (_s, _h, ids) => [...ids] }
  const out: { block: string; changes: any[] }[] = []
  for (const h of await all.heightsWithEnvelopes(from, head, 10_000)) {
    const changes = await new BlockData(all, h).changes(selector, subscribedOf([...CHANNELS]))
    if (changes.length > 0) out.push({ block: String(h), changes })
  }
  return out
}

describe('includeIssuers narrowed by the database', () => {
  it('every selector, from every block: the same blocks and envelopes as the evaluator over every block', async () => {
    const ports = sqlPorts(db)
    let nonEmpty = 0
    for (const selector of SELECTORS) {
      for (const from of [BASE_HEIGHT + 1, BASE_HEIGHT + 4, BASE_HEIGHT + 8, head]) {
        const want = await blockByBlock(ports, selector, from)
        const got = (await listChanges(
          ports,
          { ...selector, fromBlock: from, channels: [...CHANNELS], limit: 1000 },
          head
        )) as any
        expect({
          selector,
          from,
          blocks: got.blocks.map((b: any) => ({ block: b.block, changes: b.changes })),
        }).toEqual({
          selector,
          from,
          blocks: want,
        })
        expect(got.nextFromBlock).toBeNull()
        if (want.length > 0) nonEmpty++
      }
    }
    expect(nonEmpty).toBeGreaterThan(20)
  })

  it('the issuers are in: C follows B and A while its identity credential is issued by B', async () => {
    const got = (await listChanges(
      sqlPorts(db),
      { dids: [DID.c], includeIssuers: true, fromBlock: BASE_HEIGHT + 1, channels: ['trust'], limit: 1000 },
      head
    )) as any
    const dids = new Set(got.blocks.flatMap((b: any) => b.changes.map((c: any) => `${c.did}|${c.vsId}`)))
    expect(dids.has(`${DID.a}|2`)).toBe(true)
    expect(dids.has(`${DID.b}|3`)).toBe(true)
    expect(dids.has(`${DID.c}|4`)).toBe(true)
  })

  it('a former issuer DID is followed through its entry: the current identifier is selected, the former one is not read', async () => {
    // from B's rotation to the block where oc-c is C's own again, C's identity credential names B, a former identifier
    const rotated = BASE_HEIGHT + 6
    const formerBroken = BASE_HEIGHT + 9
    const ports = sqlPorts(db)
    const page = async (fromBlock: number, selector: Selector): Promise<any> =>
      (await listChanges(ports, { ...selector, fromBlock, channels: ['trust'], limit: 1 }, head)) as any
    const first = await page(rotated, { dids: [DID.c], includeIssuers: true })
    expect(first.blocks.map((b: any) => b.block)).toEqual([String(rotated)])
    expect(first.blocks[0].changes.map((c: any) => `${c.did}|${c.vsId}`)).toContain(`${B2}|3`)
    // the DID Document of the former identifier breaks: the trust of B is that of B2, so nothing reaches C
    const next = await page(formerBroken, { dids: [DID.c], includeIssuers: true })
    expect(next.blocks.map((b: any) => b.block)).not.toContain(String(formerBroken))
    expect(next.blocks.map((b: any) => b.block)).toEqual([String(BASE_HEIGHT + 10)])
  })

  it('the blocks read are those of the issuers relied on at the block: not those of a former reliance', async () => {
    const ports = sqlPorts(db)
    const selector: Selector = { dids: [DID.c], includeIssuers: true }
    const bits = ['trust', 'credentials', 'identifiers']
    const read = await ports.heightsWithEnvelopes(BASE_HEIGHT + 1, head, 1000, bits, selector)
    const exact = (await blockByBlock(ports, selector, BASE_HEIGHT + 1)).map((b) => Number(b.block))
    // every selected block is read, and the changes of B after C stopped relying on it are not
    for (const h of exact) expect(read).toContain(h)
    expect(read.filter((h) => h > BASE_HEIGHT + 10)).toEqual(exact.filter((h) => h > BASE_HEIGHT + 10))
    expect(read).not.toContain(head)
    expect(read).not.toContain(head - 1)
  })

  it('pages of one block end at a block that matches', async () => {
    const ports = sqlPorts(db)
    for (const selector of SELECTORS.slice(0, 5)) {
      const want = (await blockByBlock(ports, selector, BASE_HEIGHT + 1)).map((b) => b.block)
      const seen: string[] = []
      let from = BASE_HEIGHT + 1
      for (let guard = 0; guard < 50; guard++) {
        const page = (await listChanges(
          ports,
          { ...selector, fromBlock: from, channels: [...CHANNELS], limit: 1 },
          head
        )) as any
        seen.push(...page.blocks.map((b: any) => b.block))
        if (page.nextFromBlock === null) break
        expect(want).toContain(page.nextFromBlock)
        from = Number(page.nextFromBlock)
      }
      expect(seen).toEqual(want)
    }
  })

  it('over HTTP too', async () => {
    const res = await get(
      api,
      `${CHANGES}?fromBlock=${BASE_HEIGHT + 1}&dids=${DID.c}&includeIssuers=true&channels=trust`
    )
    expect(res.status).toBe(200)
    expect(res.json.blocks.length).toBeGreaterThan(3)
  })

  it('the Subscribe prefilter changes nothing: every block, every selector', async () => {
    const ports = sqlPorts(db)
    const open: VtPorts = { ...ports, issuerReach: async (_s, _h, ids) => [...ids] }
    const channels = subscribedOf([...CHANNELS])
    for (const selector of SELECTORS) {
      for (let h = BASE_HEIGHT + 1; h <= head; h++) {
        expect(await new BlockData(ports, h).changes(selector, channels)).toEqual(
          await new BlockData(open, h).changes(selector, channels)
        )
      }
    }
  })
})
