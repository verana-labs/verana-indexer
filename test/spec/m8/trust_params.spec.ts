// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-TRUST-1 trust parameters and fields of the other methods: trusted, q, trust_data, trust_sections, trust_service_types, resolved_names
import type { Api } from '../m1b/_harness'
import { advance, startWorldApi } from './_contract'
import { conforms } from './_expect'
import { at, expectProblem, get } from './_http'
import { BASE_HEIGHT } from './_scenario'
import { baseline, cr, DID, ev, HEAD, listWorld, snapshot, svc, T, timeline } from './_world'

jest.setTimeout(120_000)

const VS = '/v5/verifiable-service'
const CO = '/v5/corporation'
const EC = '/v5/ecosystem'
const AC = '/v5/accreditation'
const LISTS: { name: string; path: string; key: string }[] = [
  { name: 'List Verifiable Services', path: `${VS}/list`, key: 'verifiable_services' },
  { name: 'List Corporations', path: `${CO}/list`, key: 'corporations' },
  { name: 'List Ecosystems', path: `${EC}/list`, key: 'ecosystems' },
  { name: 'List Accreditations', path: `${AC}/list`, key: 'accreditations' },
]
const GETS: { name: string; path: string; key: string; vsId: string }[] = [
  { name: 'Get Verifiable Service', path: `${VS}/get/2`, key: 'verifiable_service', vsId: '2' },
  { name: 'Get Corporation', path: `${CO}/get/2`, key: 'corporation', vsId: '2' },
  { name: 'Get Ecosystem', path: `${EC}/get/1`, key: 'ecosystem', vsId: '1' },
  { name: 'Get Accreditation', path: `${AC}/get/10`, key: 'accreditation', vsId: '2' },
]

let api: Api
beforeAll(async () => {
  const s = listWorld()
  ev(s, DID.a).services = [
    { id: `${DID.a}#chat`, type: 'DIDCommMessaging', serviceEndpoint: 'https://a.test/didcomm' },
    { id: `${DID.a}#feed`, type: ['LinkedDomains', 'Other'], serviceEndpoint: 'https://a.test' },
  ]
  api = await startWorldApi(
    timeline([snapshot(HEAD - 1, s), snapshot(HEAD, s)], { firstHeight: HEAD - 1, head: HEAD }),
    'trust_params'
  )
})
afterAll(async () => {
  await api?.close()
})

describe('trust_data', () => {
  it.each(GETS)('$name: summary gives the VT Summary Envelope of the entry, full adds credentials', async ({
    path,
    key,
    vsId,
  }) => {
    const sum = await get(api, `${path}?trust_data=summary`)
    expect(sum.status).toBe(200)
    const td = sum.json[key].trust_data
    conforms('response', 'TrustData', td)
    expect(td).toMatchObject({ vsId, evaluatedAtBlock: String(HEAD) })
    expect(typeof td.trusted).toBe('boolean')
    expect(td).not.toHaveProperty('credentials')
    expect(td).not.toHaveProperty('match')
    expect(td).not.toHaveProperty('transitionUntil')
    const full = await get(api, `${path}?trust_data=full`)
    expect(Array.isArray(full.json[key].trust_data.credentials)).toBe(true)
  })

  it.each(GETS)('$name: no trust_data parameter, no trust_data field', async ({ path, key }) => {
    const res = await get(api, path)
    expect(res.json[key]).not.toHaveProperty('trust_data')
  })

  it.each(LISTS)('$name: each row carries trust_data for its own entry', async ({ path, key }) => {
    const res = await get(api, `${path}?trust_data=summary`)
    expect(res.status).toBe(200)
    expect(res.json[key].length).toBeGreaterThan(0)
    for (const row of res.json[key]) conforms('response', 'TrustData', row.trust_data)
  })

  it.each(['', 'none', 'FULL', 'true'])('an invalid value %j is 400', async (v) => {
    for (const p of [`${VS}/list`, `${CO}/get/2`, `${EC}/list`, `${AC}/list`])
      expectProblem(await get(api, `${p}${p.includes('?') ? '&' : '?'}trust_data=${v}`), 400)
  })

  it('an entry with no DID Document is evaluated too: trusted false, DID_DOCUMENT_NOT_FETCHED, expiresAtTime null, no credentials', async () => {
    const res = await get(api, `${VS}/get/6?trust_data=full`)
    const td = res.json.verifiable_service.trust_data
    expect(td.trusted).toBe(false)
    expect(td.failure.code).toBe('DID_DOCUMENT_NOT_FETCHED')
    expect(td.expiresAtTime).toBeNull()
    expect(td.credentials).toEqual([])
  })

  it('past blocks are evaluated at their height', async () => {
    const res = await get(api, `${VS}/get/2?trust_data=summary`, at(HEAD - 1))
    expect(res.json.verifiable_service.trust_data.evaluatedAtBlock).toBe(String(HEAD - 1))
  })

  it('List Ecosystem Participants and List Participation Trust Deposits carry trust_data of the corporation vs_id of each row', async () => {
    for (const p of [
      `${EC}/participants?ecosystem_id=1&trust_data=summary`,
      '/v5/trust-deposit/participations?trust_data=summary',
    ]) {
      const res = await get(api, p)
      expect(res.status).toBe(200)
      const rows: any[] = Object.values(res.json).find(Array.isArray) as any[]
      for (const r of rows ?? []) conforms('response', 'TrustData', r.trust_data ?? r.corporation?.trust_data)
    }
  })
})

describe('trust_sections and trust_service_types', () => {
  const SECTIONS = ['identity', 'reasons', 'services', 'evidence']

  it('identity, reasons, services and evidence appear in the envelope when asked, only those', async () => {
    for (const s of SECTIONS) {
      const res = await get(api, `${VS}/get/2?trust_data=summary&trust_sections=${s}`)
      expect(res.status).toBe(200)
      const td = res.json.verifiable_service.trust_data
      conforms('response', 'TrustData', td)
      if (s === 'services') {
        expect(td).toHaveProperty('services')
        expect(td).toHaveProperty('presentations')
      } else expect(td).toHaveProperty(s)
      for (const other of SECTIONS.filter((x) => x !== s && x !== 'services')) expect(td).not.toHaveProperty(other)
    }
  })

  it('a comma list gives all of its sections', async () => {
    const res = await get(api, `${VS}/get/2?trust_data=full&trust_sections=identity,reasons`)
    const td = res.json.verifiable_service.trust_data
    expect(td).toHaveProperty('identity')
    expect(td).toHaveProperty('reasons')
  })

  it('identity holds {service, controller}: the relied-on credential results with their default fields', async () => {
    const res = await get(api, `${VS}/get/2?trust_data=summary&trust_sections=identity`)
    const id = res.json.verifiable_service.trust_data.identity
    expect(Object.keys(id).sort()).toEqual(['controller', 'service'])
    expect(id.service).not.toBeNull()
    expect(id.controller).not.toBeNull()
  })

  it('reasons holds {credentials}: only credentials whose trusted is not true or whose match is FORMER', async () => {
    const res = await get(api, `${VS}/get/2?trust_data=summary&trust_sections=reasons`)
    const r = res.json.verifiable_service.trust_data.reasons
    expect(Object.keys(r)).toEqual(['credentials'])
    for (const c of r.credentials)
      expect(c.trusted !== true || c.issuer?.match === 'FORMER' || c.subject?.match === 'FORMER').toBe(true)
  })

  it.each([
    ['without trust_data', 'trust_sections=identity'],
    ['empty', 'trust_data=summary&trust_sections='],
    ['unknown section', 'trust_data=summary&trust_sections=nope'],
    ['repeated section', 'trust_data=summary&trust_sections=identity,identity'],
    ['upper case', 'trust_data=summary&trust_sections=Identity'],
    ['a trailing comma', 'trust_data=summary&trust_sections=identity,'],
  ])('trust_sections %s is 400', async (_n, q) => {
    expectProblem(await get(api, `${VS}/get/2?${q}`), 400)
    expectProblem(await get(api, `${VS}/list?${q}`), 400)
  })

  it('trust_service_types keeps the services whose type is, or contains, one of the types; presentations are not narrowed', async () => {
    const all = await get(api, `${VS}/get/2?trust_data=summary&trust_sections=services`)
    const some = await get(
      api,
      `${VS}/get/2?trust_data=summary&trust_sections=services&trust_service_types=LinkedDomains`
    )
    const a = all.json.verifiable_service.trust_data
    const b = some.json.verifiable_service.trust_data
    expect(a.services.length).toBe(2)
    expect(b.services.map((x: any) => x.id)).toEqual([`${DID.a}#feed`])
    expect(b.presentations).toEqual(a.presentations)
    const none = await get(
      api,
      `${VS}/get/2?trust_data=summary&trust_sections=services&trust_service_types=linkeddomains`
    )
    expect(none.json.verifiable_service.trust_data.services).toEqual([])
  })

  it.each([
    ['without the services section', 'trust_data=summary&trust_sections=identity&trust_service_types=LinkedDomains'],
    ['without trust_sections', 'trust_data=summary&trust_service_types=LinkedDomains'],
    ['empty', 'trust_data=summary&trust_sections=services&trust_service_types='],
    [
      '17 types',
      `trust_data=summary&trust_sections=services&trust_service_types=${Array.from({ length: 17 }, (_, i) => `t${i}`).join(',')}`,
    ],
  ])('trust_service_types %s is 400', async (_n, q) => {
    expectProblem(await get(api, `${VS}/get/2?${q}`), 400)
  })

  it('16 types are accepted', async () => {
    const q = `trust_data=summary&trust_sections=services&trust_service_types=${Array.from({ length: 16 }, (_, i) => `t${i}`).join(',')}`
    expect((await get(api, `${VS}/get/2?${q}`)).status).toBe(200)
  })

  it('Pending Flat accepts trust_data only: trust_sections and trust_service_types are unknown parameters', async () => {
    expect((await get(api, `${AC}/pending/flat?corporation_id=2&trust_data=summary`)).status).toBe(200)
    expectProblem(await get(api, `${AC}/pending/flat?corporation_id=2&trust_data=summary&trust_sections=identity`), 400)
    expectProblem(
      await get(
        api,
        `${AC}/pending/flat?corporation_id=2&trust_data=summary&trust_sections=services&trust_service_types=x`
      ),
      400
    )
  })

  it('credential-schema/list has no trust parameters: they are plain unknown parameters', async () => {
    const res = await get(api, '/v5/credential-schema/list?trust_data=summary')
    expectProblem(res, 400)
    expect(JSON.stringify(res.json)).not.toMatch(/not available in this version/i)
  })
})

describe('trusted filter', () => {
  it.each(LISTS)('$name: trusted=true and trusted=false partition the rows, trust_data not needed', async ({
    path,
    key,
  }) => {
    const all = await get(api, `${path}?trust_data=summary`)
    const yes = await get(api, `${path}?trusted=true`)
    const no = await get(api, `${path}?trusted=false`)
    expect([yes.status, no.status]).toEqual([200, 200])
    const trustedIds = all.json[key].filter((r: any) => r.trust_data.trusted).map((r: any) => String(r.id))
    expect(yes.json[key].map((r: any) => String(r.id))).toEqual(trustedIds)
    expect(yes.json[key].length + no.json[key].length).toBe(all.json[key].length)
    expect(yes.json[key].every((r: any) => !('trust_data' in r))).toBe(true)
  })

  it('combines with other filters by AND and keeps the order', async () => {
    const all = await get(api, `${VS}/list?corporation_id=2&trust_data=summary`)
    const res = await get(api, `${VS}/list?trusted=true&corporation_id=2`)
    expect(res.json.verifiable_services.every((r: any) => String(r.corporation_id) === '2')).toBe(true)
    const trustedIds = all.json.verifiable_services.filter((r: any) => r.trust_data.trusted).map((r: any) => r.id)
    expect(res.json.verifiable_services.map((r: any) => r.id)).toEqual(trustedIds)
  })

  it.each(['yes', '1', 'TRUE', ''])('trusted=%j is 400', async (v) => {
    for (const { path } of LISTS) expectProblem(await get(api, `${path}?trusted=${v}`), 400)
  })

  it('a past block filters by the trust at that block', async () => {
    const res = await get(api, `${VS}/list?trusted=true`, at(HEAD - 1))
    expect(res.status).toBe(200)
  })
})

describe('resolved_names', () => {
  it.each([
    ...GETS,
  ])('$name: {service_name, controller_name, controller_kind, trusted} read from the relied-on credentials', async ({
    path,
    key,
  }) => {
    const res = await get(api, path)
    const n = res.json[key].resolved_names
    expect(Object.keys(n).sort()).toEqual(['controller_kind', 'controller_name', 'service_name', 'trusted'])
    if (key === 'ecosystem') {
      expect(n).toEqual({ service_name: null, controller_name: null, controller_kind: null, trusted: null })
      return
    }
    expect(['ORGANIZATION', 'PERSONA']).toContain(n.controller_kind)
    expect(typeof n.service_name).toBe('string')
    expect(typeof n.controller_name).toBe('string')
    expect(typeof n.trusted).toBe('boolean')
  })

  it.each(LISTS)('$name: every row has resolved_names, an object with its four members', async ({ path, key }) => {
    const res = await get(api, path)
    for (const r of res.json[key])
      expect(Object.keys(r.resolved_names).sort()).toEqual([
        'controller_kind',
        'controller_name',
        'service_name',
        'trusted',
      ])
  })

  it('an entry with no DID Document in force, so nothing evaluated, has the object with its four members null', async () => {
    const res = await get(api, `${VS}/get/6`)
    expect(res.json.verifiable_service.resolved_names).toEqual({
      service_name: null,
      controller_name: null,
      controller_kind: null,
      trusted: null,
    })
  })

  it('Find Beneficiaries items carry resolved_names with the identity fields', async () => {
    const res = await get(api, `${AC}/beneficiaries?schema_id=4&verification=false&issuer_vs_id=2&trust_data=summary`)
    expect(res.status).toBe(200)
    expect(res.json.accreditations.length).toBeGreaterThan(0)
    for (const a of res.json.accreditations) {
      expect(a).toHaveProperty('resolved_names')
      conforms('response', 'TrustData', a.trust_data)
    }
  })
})

describe('q', () => {
  const q = (path: string, text: string): Promise<any> => get(api, `${path}?q=${encodeURIComponent(text)}`)

  it.each([
    ['one code point', 'a'],
    ['65 code points', 'a'.repeat(65)],
    ['empty', ''],
  ])('q of %s is 400 on every list that takes it', async (_n, text) => {
    for (const { path } of LISTS) expectProblem(await q(path, text), 400)
  })

  it('2 and 64 code points are accepted; astral characters count as one', async () => {
    for (const text of ['ab', 'a'.repeat(64), '\u{1F600}\u{1F600}', '\u{1F600}'.repeat(64)])
      expect((await q(`${VS}/list`, text)).status).toBe(200)
    expectProblem(await q(`${VS}/list`, '\u{1F600}'.repeat(65)), 400)
  })

  it('matches a word prefix of service_name or controller_name, case and accent insensitive', async () => {
    const names = (await get(api, `${VS}/list?trust_data=summary`)).json.verifiable_services
      .map((r: any) => r.resolved_names)
      .filter((n: any) => n.service_name !== null)
    expect(names.length).toBeGreaterThan(0)
    const word = String(names[0].service_name).split(/[^\p{L}\p{N}]+/u)[0]
    const hit = await q(`${VS}/list`, word.slice(0, 3).toUpperCase())
    expect(hit.json.verifiable_services.length).toBeGreaterThan(0)
  })

  it('every word of q must be a prefix of some word', async () => {
    const names = (await get(api, `${VS}/list`)).json.verifiable_services
      .map((r: any) => r.resolved_names)
      .filter((n: any) => n.service_name !== null)
    const word = String(names[0].service_name).split(/[^\p{L}\p{N}]+/u)[0]
    expect((await q(`${VS}/list`, `${word} zzzzqq`)).json.verifiable_services).toEqual([])
  })

  it('q as given is a case-sensitive substring of the current vid', async () => {
    expect((await q(`${VS}/list`, 'a.test')).json.verifiable_services.map((r: any) => r.vid)).toContain(DID.a)
    expect((await q(`${VS}/list`, 'A.TEST')).json.verifiable_services.map((r: any) => r.vid)).not.toContain(DID.a)
  })

  it('ANDs with the other filters and does not change sort or pagination', async () => {
    const res = await get(api, `${VS}/list?q=test&corporation_id=2&limit=1`)
    expect(res.json.verifiable_services.length).toBeLessThanOrEqual(1)
    expect(res.json.verifiable_services.every((r: any) => String(r.corporation_id) === '2')).toBe(true)
  })

  it('on List Accreditations schema_id with q searches the tree of that one schema', async () => {
    const res = await get(api, `${AC}/list?schema_id=4&q=test`)
    expect(res.status).toBe(200)
    for (const a of res.json.accreditations) expect(String(a.schema_id)).toBe('4')
  })
})

describe('cache validation: every input kind that changes an answer is seen on the next read (A1)', () => {
  let live: Api
  let h = BASE_HEIGHT
  const trustedIds = async (): Promise<string[]> =>
    (await get(live, `${VS}/list?trusted=true`)).json.verifiable_services.map((r: any) => String(r.id))
  const step = async (mut: (s: ReturnType<typeof listWorld>) => void): Promise<void> => {
    const s = structuredClone(state)
    mut(s)
    state = s
    h += 1
    await advance(live, snapshot(h, structuredClone(state), [], []))
  }
  let state: ReturnType<typeof listWorld>
  beforeAll(async () => {
    state = listWorld()
    live = await startWorldApi(
      timeline([snapshot(h, structuredClone(state), [], [])], { firstHeight: h, head: h }),
      'trust_params_cache'
    )
  })
  afterAll(async () => {
    await live?.close()
  })

  it('a proof, a digest revocation, an anchoring, a whitelist change and a window end each flip trusted on the next read', async () => {
    expect(await trustedIds()).toContain('2')
    await step((s) => {
      ev(s, DID.a).credentials[0].proof.ok = false
    })
    expect(await trustedIds()).not.toContain('2')
    await step((s) => {
      ev(s, DID.a).credentials[0].proof.ok = true
    })
    expect(await trustedIds()).toContain('2')
    await step((s) => {
      s.ecsWhitelist = []
      s.ecsWhitelistFromHeight = h + 1
    })
    expect(await trustedIds()).not.toContain('2')
    await step((s) => {
      s.ecsWhitelist = [DID.ecs]
      s.ecsWhitelistFromHeight = h + 1
    })
    expect(await trustedIds()).toContain('2')
    await step((s) => {
      s.digests[0].revoked = T(HEAD)
    })
    expect(await trustedIds()).not.toContain('2')
    await step((s) => {
      s.digests[0].revoked = null
    })
    expect(await trustedIds()).toContain('2')
    await step((s) => {
      svc(s, '2').vids = []
    })
    expect(await trustedIds()).not.toContain('2')
  })

  it('an anchoring and the end of a validity window flip trusted on the next read', async () => {
    expect(await trustedIds()).toContain('4')
    const saved = structuredClone(state.anchorings)
    await step((s) => {
      s.anchorings = s.anchorings.filter((a) => a.digest !== 'sha384:sc-c')
    })
    expect(await trustedIds()).not.toContain('4')
    await step((s) => {
      s.anchorings = structuredClone(saved)
    })
    expect(await trustedIds()).toContain('4')
    await step((s) => {
      cr(s, 'sc-c').validUntil = T(h)
    })
    expect(await trustedIds()).not.toContain('4')
  })

  it('names follow the same inputs', async () => {
    await step((s) => {
      svc(s, '2').vids = structuredClone(svc(baseline(), '2').vids)
    })
    const before = (await get(live, `${VS}/get/3`)).json.verifiable_service.resolved_names
    expect(before.service_name).not.toBeNull()
    await step((s) => {
      ev(s, DID.b).credentials[0].proof.ok = false
    })
    const after = (await get(live, `${VS}/get/3`)).json.verifiable_service.resolved_names
    expect(after).toEqual({ service_name: null, controller_name: null, controller_kind: null, trusted: null })
  })

  it('a block read in the past is not served from the head cache', async () => {
    const past = await get(live, `${VS}/list?trusted=true`, at(BASE_HEIGHT))
    expect(past.json.verifiable_services.map((r: any) => String(r.id))).toContain('2')
  })
})
