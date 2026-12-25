// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-AC-QRY-4 Find Beneficiaries (L2801-2829): proxied from the node at the response block. The node is a stub that
// answers in the JSON of the node's Accreditation; the entries it returns are those the indexer holds at that height, so
// the stored fields can be compared with Get Accreditation at the same block.
import { type BenReply, formError, prunedBelow } from './_ben_node'
import {
  alive,
  close,
  expectOk,
  expectProblem,
  type Fx,
  freshApi,
  get,
  getAt,
  open,
  probeHeights,
  shape,
  spread,
  WITH_AC,
  worldsOf,
} from './_fixture'

jest.setTimeout(900_000)

const P = '/v5/accreditation/beneficiaries'
const STORED = [
  'id',
  'schema_id',
  'role',
  'vs_id',
  'created',
  'effective_from',
  'effective_until',
  'validation_fees',
  'issuance_fees',
  'verification_fees',
  'validator_accreditation_id',
  'onboarding_state',
  'onboarding_exp',
  'onboarding_last_state_change',
  'onboarding_fees',
  'onboarding_deposit',
  'onboarding_funding_account',
  'onboarding_summary_digest',
  'issuance_fee_discount',
  'verification_fee_discount',
  'vua_reward_rate',
]
const IDENTITY = ['vid', 'corporation_id', 'ecosystem_id', 'validator_vs_id', 'validator_corporation_id']
const ENTRY_KEYS = [...STORED, ...IDENTITY, 'resolved_names'].sort()

// An entry of Get Accreditation in the node's JSON: "0" for no validator, a null Timestamp left out
const toNode = (a: any, nulls: 'omit' | 'null' = 'omit'): Record<string, any> => {
  const out: Record<string, any> = {}
  for (const k of STORED) {
    const v = a[k]
    if (k === 'validator_accreditation_id') out[k] = v === null ? '0' : v
    else if (v === null) {
      if (nulls === 'null') out[k] = null
    } else out[k] = v
  }
  return out
}

describe.each(WITH_AC())('AC-QRY-4 $name', (ds) => {
  const wd = worldsOf(ds)
  const { w, d } = wd
  let fx: Fx
  const heights = spread(probeHeights(wd, 10), 6)
  const ok = (entries: any[]): ((q: Record<string, string>) => BenReply) => {
    return () => ({ status: 200, body: { accreditations: entries } })
  }
  const ben = (qs: string, h?: number) => getAt(fx, `${P}?${qs}`, h)
  const form = (extra = '') => `schema_id=1&verification=false&issuer_accreditation_id=1${extra ? `&${extra}` : ''}`

  // Entries of the model at a block, as Get Accreditation serves them
  async function entriesAt(h: number, n = 4): Promise<any[]> {
    const ids = d
      .views(h)
      .filter((v) => !v.deleted)
      .map((v) => v.id)
    const pick = ids.length <= n ? ids : Array.from({ length: n }, (_, i) => ids[Math.floor((i * ids.length) / n)])
    const out: any[] = []
    for (const id of pick) {
      const res = await getAt(fx, `/v5/accreditation/get/${id}`, h)
      if (res.status === 200) out.push(res.json.accreditation)
    }
    return out.sort((a, b) => Number(a.id) - Number(b.id))
  }

  beforeAll(async () => {
    fx = await open(ds, 'acben')
    fx.node.reset()
    await alive(fx, `${P}?${form()}`)
  }, 900_000)
  afterAll(() => close(fx))
  beforeEach(async () => {
    fx.node.reset()
    await freshApi(fx)
  })

  it('L2819 answers { block_height, accreditations } and the shape of the registry', async () => {
    const entries = await entriesAt(w.lastHeight)
    fx.node.rule = ok(entries.map((e) => toNode(e)))
    const body = expectOk(await ben(form()))
    expect(Object.keys(body).sort()).toEqual(['accreditations', 'block_height'])
    expect(body.block_height).toBe(String(w.lastHeight))
    shape('FindBeneficiariesResponse', body)
    expect(body.accreditations.length).toBe(entries.length)
  })

  it.each([
    ['an issuer entry, issuance', 'schema_id=3&verification=false&issuer_accreditation_id=12'],
    ['an issuer service entry, issuance', 'schema_id=3&verification=false&issuer_vs_id=7'],
    [
      'an issuer entry and a verifier entry',
      'schema_id=3&verification=true&issuer_accreditation_id=12&verifier_accreditation_id=14',
    ],
    [
      'an issuer service entry and a verifier service entry',
      'schema_id=3&verification=true&issuer_vs_id=7&verifier_vs_id=9',
    ],
    [
      'an issuer entry and a verifier service entry',
      'schema_id=3&verification=true&issuer_accreditation_id=12&verifier_vs_id=9',
    ],
    [
      'an issuer entry, no verifier (a Verifiable User Agent)',
      'schema_id=3&verification=true&issuer_accreditation_id=12',
    ],
  ])('X1 L2807 passes the node parameters unchanged: %s', async (_, qs) => {
    const before = fx.node.requests.length
    expectOk(await ben(qs))
    expect(fx.node.requests.length).toBe(before + 1)
    expect(fx.node.requests.at(-1)?.query).toEqual(Object.fromEntries(new URLSearchParams(qs)))
  })

  it('X1 L2807 sends the response block in x-cosmos-block-height, the last block without At-Block-Height', async () => {
    const latest = expectOk(await ben(form()))
    expect(latest.block_height).toBe(String(w.lastHeight))
    expect(fx.node.requests.at(-1)?.height).toBe(String(w.lastHeight))
    for (const h of heights) {
      const body = expectOk(await ben(form(), h))
      expect(body.block_height).toBe(String(h))
      expect(fx.node.requests.at(-1)?.height).toBe(String(h))
    }
  })

  it('L2819 the stored fields are the node entries in the indexer encodings, the five identity fields are added', async () => {
    for (const h of heights) {
      const entries = await entriesAt(h)
      if (entries.length === 0) continue
      fx.node.rule = ok(entries.map((e) => toNode(e)))
      const got = expectOk(await ben(form(), h)).accreditations
      expect(got.map((e: any) => e.id)).toEqual(entries.map((e) => e.id))
      for (const [i, e] of got.entries()) {
        expect({ h, keys: Object.keys(e).sort() }).toEqual({ h, keys: ENTRY_KEYS })
        const want = entries[i]
        expect({ h, id: e.id, ...Object.fromEntries(STORED.map((k) => [k, e[k]])) }).toEqual({
          h,
          id: e.id,
          ...Object.fromEntries(STORED.map((k) => [k, want[k]])),
        })
        expect({ h, id: e.id, ...Object.fromEntries(IDENTITY.map((k) => [k, e[k]])) }).toEqual({
          h,
          id: e.id,
          ...Object.fromEntries(IDENTITY.map((k) => [k, want[k]])),
        })
      }
    }
  })

  it('A3 the identity fields are those of the model at the response block', async () => {
    const h = heights[heights.length - 1]
    const entries = await entriesAt(h, 8)
    fx.node.rule = ok(entries.map((e) => toNode(e)))
    const got = expectOk(await ben(form(), h)).accreditations
    const byId = new Map(d.views(h).map((v) => [v.id, v]))
    for (const e of got) {
      const v = byId.get(e.id)
      expect(v).toBeDefined()
      expect({ id: e.id, corporation_id: e.corporation_id, ecosystem_id: e.ecosystem_id }).toEqual({
        id: e.id,
        corporation_id: v?.corp,
        ecosystem_id: d.ecoOfSchema(e.schema_id),
      })
      const val = v?.st.validator_accreditation_id ? byId.get(v.st.validator_accreditation_id) : undefined
      expect({ id: e.id, vs: e.validator_vs_id, corp: e.validator_corporation_id }).toEqual({
        id: e.id,
        vs: val?.st.vs_id ?? null,
        corp: val?.corp ?? null,
      })
    }
  })

  it('X3 a null Timestamp and a null rate come back null whether the node leaves them out or sends null', async () => {
    const entries = await entriesAt(w.lastHeight, 12)
    for (const nulls of ['omit', 'null'] as const) {
      fx.node.rule = ok(entries.map((e) => toNode(e, nulls)))
      const got = expectOk(await ben(form())).accreditations
      for (const [i, e] of got.entries()) {
        for (const k of [
          'effective_from',
          'effective_until',
          'onboarding_exp',
          'vua_reward_rate',
          'validator_accreditation_id',
        ])
          expect({ nulls, id: e.id, k, v: e[k] }).toEqual({ nulls, id: e.id, k, v: entries[i][k] })
      }
    }
  })

  it('A3 an entry the indexer does not know at that block gets null identity fields, the node fields pass through', async () => {
    const later = [...w.ac.values()]
      .filter((r) => r.createdHeight > heights[0] && !r.genesis)
      .sort((a, b) => a.createdHeight - b.createdHeight)
    if (later.length === 0) return
    const row = later[0]
    const known = expectOk(await getAt(fx, `/v5/accreditation/get/${row.id}`)).accreditation
    const h = heights.find((x) => x < row.createdHeight) ?? heights[0]
    expect((await getAt(fx, `/v5/accreditation/get/${row.id}`, h)).status).toBe(404)
    fx.node.rule = ok([toNode(known)])
    const res = await ben(form(), h)
    const e = expectOk(res).accreditations[0]
    expect(e.id).toBe(row.id)
    expect(e.vs_id).toBe(known.vs_id)
    for (const k of IDENTITY) expect({ k, v: e[k] }).toEqual({ k, v: null })
  })

  it('X2 the entries come back in the order of the node, whole, with no filter or paging of the indexer', async () => {
    const entries = await entriesAt(w.lastHeight, 40)
    fx.node.rule = ok(entries.map((e) => toNode(e)))
    const body = expectOk(await ben(form()))
    expect(body.accreditations.map((e: any) => e.id)).toEqual(entries.map((e) => e.id))
    expect(Object.hasOwn(body, 'next_cursor')).toBe(false)
  })

  it('an empty answer of the node is [] and 200, not null, whether the node sends [] or leaves the field out', async () => {
    fx.node.rule = () => ({ status: 200, body: { accreditations: [] } })
    expect(expectOk(await ben(form())).accreditations).toEqual([])
    fx.node.rule = () => ({ status: 200, body: {} })
    expect(expectOk(await ben(form())).accreditations).toEqual([])
  })

  it('L2820 every entry carries resolved_names and none carries trust_data unless it is asked', async () => {
    const entries = await entriesAt(w.lastHeight, 6)
    fx.node.rule = ok(entries.map((e) => toNode(e)))
    const body = expectOk(await ben(form()))
    expect(Object.hasOwn(body, 'trust_data')).toBe(false)
    for (const e of body.accreditations)
      for (const k of ['trust_data', 'accreditation_state', 'active', 'barred', 'creation_path', 'tu'])
        expect({ id: e.id, k, has: Object.hasOwn(e, k) }).toEqual({ id: e.id, k, has: false })
    for (const e of body.accreditations)
      expect(Object.keys(e.resolved_names).sort()).toEqual([
        'controller_kind',
        'controller_name',
        'service_name',
        'trusted',
      ])
  })

  describe('errors', () => {
    const strict = () => {
      fx.node.rule = (q) => {
        const bad = formError(q)
        return bad === null
          ? { status: 200, body: { accreditations: [] } }
          : { status: 400, body: { code: 3, message: bad, details: [] } }
      }
    }

    it.each([
      ['no issuer reference', 'schema_id=1&verification=false'],
      ['two issuer references', 'schema_id=1&verification=false&issuer_accreditation_id=1&issuer_vs_id=2'],
      [
        'a verifier reference with verification=false',
        'schema_id=1&verification=false&issuer_accreditation_id=1&verifier_accreditation_id=2',
      ],
      [
        'a verifier service reference with verification=false',
        'schema_id=1&verification=false&issuer_accreditation_id=1&verifier_vs_id=2',
      ],
      [
        'two verifier references',
        'schema_id=1&verification=true&issuer_accreditation_id=1&verifier_accreditation_id=2&verifier_vs_id=3',
      ],
    ])('L2827 400 for a wrong reference form: %s', async (_, qs) => {
      strict()
      await alive(fx, `${P}?${form()}`)
      expectProblem(await ben(qs), 400)
    })

    it.each([
      ['schema_id missing', 'verification=false&issuer_accreditation_id=1'],
      ['verification missing', 'schema_id=1&issuer_accreditation_id=1'],
      ['schema_id not a number', 'schema_id=abc&verification=false&issuer_accreditation_id=1'],
      ['schema_id negative', 'schema_id=-1&verification=false&issuer_accreditation_id=1'],
      ['schema_id fractional', 'schema_id=1.5&verification=false&issuer_accreditation_id=1'],
      ['schema_id empty', 'schema_id=&verification=false&issuer_accreditation_id=1'],
      ['schema_id beyond uint64', 'schema_id=18446744073709551616&verification=false&issuer_accreditation_id=1'],
      ['verification not a boolean', 'schema_id=1&verification=maybe&issuer_accreditation_id=1'],
      ['verification a number', 'schema_id=1&verification=1&issuer_accreditation_id=1'],
      ['verification empty', 'schema_id=1&verification=&issuer_accreditation_id=1'],
      ['issuer_accreditation_id not a number', 'schema_id=1&verification=false&issuer_accreditation_id=x'],
      ['issuer_vs_id negative', 'schema_id=1&verification=false&issuer_vs_id=-2'],
      [
        'verifier_accreditation_id not a number',
        'schema_id=1&verification=true&issuer_accreditation_id=1&verifier_accreditation_id=x',
      ],
      ['verifier_vs_id fractional', 'schema_id=1&verification=true&issuer_accreditation_id=1&verifier_vs_id=1.5'],
      ['an unknown query parameter', `${form()}&foo=1`],
      ['include_deleted, which no entry here honours', `${form()}&include_deleted=true`],
    ])('400 for %s', async (_, qs) => {
      await alive(fx, `${P}?${form()}`)
      expectProblem(await ben(qs), 400)
    })

    it('A11 the trust parameters are served, the sections need trust_data, and a refusal does not ask the node', async () => {
      await alive(fx, `${P}?${form()}`)
      const n = fx.node.requests.length
      for (const q of [
        'trust_sections=services',
        'trust_data=summary&trust_service_types=LinkedDomains',
        'trust_data=x',
      ]) {
        expectProblem(await ben(`${form()}&${q}`), 400)
      }
      expect(fx.node.requests.length).toBe(n)
      for (const q of [
        'trust_data=summary',
        'trust_data=full&trust_sections=services&trust_service_types=LinkedDomains',
      ])
        expectOk(await ben(`${form()}&${q}`))
    })

    it('400 for an At-Block-Height above the last processed block, and the node is not asked', async () => {
      await alive(fx, `${P}?${form()}`)
      const n = fx.node.requests.length
      expectProblem(await ben(form(), w.lastHeight + 1), 400)
      expect(fx.node.requests.length).toBe(n)
    })

    it('X4 L2827 a node InvalidArgument is a 400 and a node NotFound is a 404 with the message of the node', async () => {
      await alive(fx, `${P}?${form()}`)
      for (const message of [
        'verifier accreditation 14 is not active',
        'accreditation 9 has role HOLDER, want ISSUER',
      ]) {
        fx.node.rule = () => ({ status: 400, body: { code: 3, message, details: [] } })
        expectProblem(await ben(form()), 400)
      }
      for (const message of [
        'credential schema 99 not found',
        'accreditation 77 not found',
        'verifiable service 12 not found',
      ]) {
        fx.node.rule = () => ({ status: 404, body: { code: 5, message, details: [] } })
        const res = await ben(form())
        expectProblem(res, 404)
        expect(res.json.detail).toContain(message)
      }
    })

    it('X4 the answer of the node is the answer of the indexer for a request the node accepts after a refusal', async () => {
      await alive(fx, `${P}?${form()}`)
      fx.node.rule = () => ({ status: 404, body: { code: 5, message: 'credential schema 99 not found', details: [] } })
      expectProblem(await ben(form()), 404)
      const entries = await entriesAt(w.lastHeight, 3)
      fx.node.rule = ok(entries.map((e) => toNode(e)))
      expect(expectOk(await ben(form())).accreditations.length).toBe(entries.length)
    })
  })

  describe('a node that cannot answer', () => {
    it('X5 L2821 the state at the block is pruned: accreditations is null and the status is 200', async () => {
      const entries = await entriesAt(w.lastHeight, 3)
      const lowest = heights[Math.floor(heights.length / 2)]
      fx.node.rule = prunedBelow(lowest, ok(entries.map((e) => toNode(e))))
      const high = expectOk(await ben(form(), w.lastHeight))
      expect(high.accreditations.length).toBe(entries.length)
      for (const h of heights.filter((x) => x < lowest)) {
        const body = expectOk(await ben(form(), h))
        expect({ h, accreditations: body.accreditations, block_height: body.block_height }).toEqual({
          h,
          accreditations: null,
          block_height: String(h),
        })
      }
      expect(expectOk(await ben(form(), lowest)).accreditations.length).toBe(entries.length)
    })

    it('L2821 the node fails: accreditations is null and the status is 200', async () => {
      fx.node.rule = () => ({ status: 500, body: { code: 13, message: 'internal error', details: [] } })
      const body = expectOk(await ben(form()))
      expect(body.accreditations).toBeNull()
      expect(body.block_height).toBe(String(w.lastHeight))
    })

    it('L2821 the node does not answer in time: accreditations is null and the status is 200', async () => {
      fx.node.hang = true
      try {
        expect(expectOk(await ben(form())).accreditations).toBeNull()
      } finally {
        fx.node.hang = false
      }
    })

    it('L2821 the node is unreachable: accreditations is null and the status is 200', async () => {
      const port = Number(new URL(fx.node.url).port)
      await fx.node.stop()
      try {
        const body = expectOk(await ben(form()))
        expect(body.accreditations).toBeNull()
        shape('FindBeneficiariesResponse', body)
      } finally {
        await fx.node.start(port)
      }
    })

    it('no node is configured: accreditations is null and the status is 200', async () => {
      const { startApi } = await import('./_harness')
      const bare = await startApi(fx.db)
      try {
        const res = await get(bare, `${P}?${form()}`)
        expect(expectOk(res).accreditations).toBeNull()
      } finally {
        await bare.close()
      }
    })
  })
})
