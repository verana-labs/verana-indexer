// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-EX-QRY-3 Get Exchange References (spec L4191-4265). Trust parameters are not part of this method.
import { Buffer } from 'node:buffer'
import { anchoringJson, expectLike, joinsAt, vidRef } from './_expected'
import {
  alive,
  at,
  close,
  enc,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  type Ids,
  idsOf,
  open,
  shape,
  vsAt,
} from './_fixture'
import { ANCHORING, type ExRec } from './_model'
import { DATASETS, parseNs } from './_recording'

jest.setTimeout(600_000)

interface Acc {
  id: string
  vs_id: string
  schema_id: string
  role: string
  deleted: boolean
  end_reason: string | null
  effective_from: string | null
  effective_until: string | null
}

describe.each(DATASETS)('exchange references $name', (ds) => {
  let fx: Fx
  let ids: Ids
  const accCache = new Map<number, Acc[]>()
  const stateCache = new Map<string, string>()

  beforeAll(async () => {
    fx = await open(ds, 'refs')
    await alive(fx, '/v5/exchange-record/list')
    ids = await idsOf(fx)
  }, 600_000)
  afterAll(() => close(fx))

  // Every accreditation entry at a block, by walking the consecutive ids
  async function accsAt(h: number): Promise<Acc[]> {
    const hit = accCache.get(h)
    if (hit) return hit
    const out: Acc[] = []
    for (let id = 1; id < 5000; id++) {
      const res = await get(fx.api, `/v5/accreditation/get/${id}`, at(h))
      if (res.status !== 200) break
      out.push(res.json.accreditation)
    }
    accCache.set(h, out)
    return out
  }

  // The accreditation_state of an entry from its stored fields and the bar of its participation (L1066-1085)
  async function stateOf(a: Acc, h: number): Promise<string> {
    const k = `${a.id}@${h}`
    const hit = stateCache.get(k)
    if (hit) return hit
    const t = fx.m.timeNs(h)
    let s: string
    if (a.deleted) s = a.end_reason as string
    else if (a.effective_from === null) s = 'PENDING'
    else if (a.effective_until !== null && parseNs(a.effective_until) <= t) s = 'EXPIRED'
    else {
      const res = await get(
        fx.api,
        `/v5/trust-deposit/participation?vs_id=${a.vs_id}&schema_id=${a.schema_id}&role=${a.role}`,
        at(h)
      )
      const d = res.status === 200 ? res.json.participation_trust_deposit : null
      const barred = d !== null && (d.excluded === true || /[1-9]/.test(d.unrepaid_slash ?? '0'))
      if (barred) s = 'BARRED'
      else if (parseNs(a.effective_from) > t) s = 'FUTURE'
      else s = 'ACTIVE'
    }
    stateCache.set(k, s)
    return s
  }

  const earliest = (digest: string, issuer: string, schema: string, h: number): ExRec | undefined =>
    fx.m.recs.find(
      (r) =>
        r.kind === 'ISSUANCE' &&
        r.height <= h &&
        r.credentialDigest === digest &&
        r.payerVs === issuer &&
        r.schema === schema
    )

  async function expected(h: number, schema: string, issuer: string, verifier: string | null, digest: string | null) {
    const t = fx.m.timeNs(h)
    const cs = fx.schemas.get(schema)
    const accs = await accsAt(h)
    const j = await joinsAt(fx, h, [schema])
    const out: Record<string, any> = {
      schema_id: schema,
      credential_anchoring: cs.credential_anchoring,
      issuer: vidRef(j, issuer),
    }
    let anchoring: ExRec | undefined
    if (digest !== null) anchoring = earliest(digest, issuer, schema, h)
    let ref: { acc: string | null; vs: string | null; source: string; entry: Acc | null }
    const anchored = anchoring?.issuerAcc ? accs.find((a) => a.id === anchoring?.issuerAcc) : undefined
    if (
      digest !== null &&
      [ANCHORING.digest, ANCHORING.revocable].includes(cs.credential_anchoring) &&
      anchoring?.issuerAcc &&
      anchored &&
      !anchored.deleted
    ) {
      ref = { acc: anchored.id, vs: null, source: 'ANCHORED_ENTRY', entry: anchored }
    } else {
      const eff = accs.filter(
        (a) =>
          a.vs_id === issuer &&
          a.schema_id === schema &&
          a.role === 'ISSUER' &&
          !a.deleted &&
          a.effective_from !== null &&
          parseNs(a.effective_from) <= t
      )
      let pick: Acc | undefined
      for (const a of eff) if ((await stateOf(a, h)) === 'ACTIVE') pick ??= a
      pick ??= eff[0]
      ref = pick
        ? { acc: pick.id, vs: null, source: 'EFFECTIVE_ENTRY', entry: pick }
        : { acc: null, vs: issuer, source: 'SERVICE_ENTRY', entry: null }
    }
    out.issuer_accreditation_id = ref.acc
    out.issuer_vs_id = ref.vs
    out.issuer_reference_source = ref.source
    out.issuer_accreditation_state = ref.entry ? await stateOf(ref.entry, h) : null
    out.anchoring = anchoring ? anchoringJson(fx, anchoring, await joinsAt(fx, anchoring.height), ids) : null
    out.verifier = verifier === null ? null : vidRef(j, verifier)
    out.verifier_accreditation_id = null
    out.verifier_vs_id = null
    out.verifier_reference_source = null
    if (verifier !== null) {
      const act: Acc[] = []
      for (const a of accs.filter(
        (x) => x.vs_id === verifier && x.schema_id === schema && x.role === 'VERIFIER' && !x.deleted
      ))
        if ((await stateOf(a, h)) === 'ACTIVE') act.push(a)
      if (act.length > 0) {
        out.verifier_accreditation_id = act[0].id
        out.verifier_reference_source = 'ACTIVE_ENTRY'
      } else if (
        ['VERIFIER_ONBOARDING_MODE_OPEN', 'VERIFIER_ONBOARDING_MODE_CREDENTIAL'].includes(cs.verifier_onboarding_mode)
      ) {
        out.verifier_vs_id = verifier
        out.verifier_reference_source = 'SERVICE_ENTRY'
      }
    }
    return out
  }

  const url = (schema: string, issuer: string, verifier: string | null, digest: string | null, extra = '') =>
    `/v5/exchange-record/references?schema_id=${schema}&issuer_vs_id=${issuer}${verifier ? `&verifier_vs_id=${verifier}` : ''}${digest ? `&credential_digest=${enc(digest)}` : ''}${extra}`

  async function cases(): Promise<[string, string, string | null, string | null][]> {
    const out: [string, string, string | null, string | null][] = []
    const accs = await accsAt(fx.m.lastHeight)
    for (const s of new Set(fx.m.recs.map((r) => r.schema))) {
      const issuers = new Set<string>([
        ...fx.m.recs.filter((r) => r.schema === s).map((r) => r.issuerEntry as string),
        ...accs.filter((a) => a.schema_id === s && a.role === 'ISSUER').map((a) => a.vs_id),
      ])
      const verifiers = new Set<string>([
        ...fx.m.recs.filter((r) => r.schema === s && r.verifierEntry).map((r) => r.verifierEntry as string),
        ...accs.filter((a) => a.schema_id === s && a.role === 'VERIFIER').map((a) => a.vs_id),
      ])
      for (const i of [...issuers].slice(0, 3)) {
        out.push([s, i, null, null])
        for (const v of [...verifiers].slice(0, 2)) out.push([s, i, v, null])
        const d = fx.m.recs.find((r) => r.schema === s && r.payerVs === i && r.credentialDigest)?.credentialDigest
        if (d) {
          out.push([s, i, null, d])
          out.push([s, i, [...verifiers][0] ?? null, d])
        }
        out.push([s, i, null, Buffer.alloc(48, 9).toString('base64')])
      }
    }
    return out
  }

  // A case of the dataset, or a schema and a service of it when it holds no exchange record; null when it has none
  async function anyCase(): Promise<[string, string, string | null, string | null] | null> {
    const first = (await cases())[0]
    if (first) return first
    const schema = [...fx.schemas.keys()][0]
    const service = [...(await vsAt(fx, fx.m.lastHeight)).keys()][0]
    return schema === undefined || service === undefined ? null : [schema, service, null, null]
  }

  it('the response is {references, block_height} and the object has the registry fields (L4222)', async () => {
    const found = await anyCase()
    if (found === null) return expectProblem(await getAt(fx, url('1', '1', null, null)), 404)
    const [s, i, v, d] = found
    const body = expectOk(await getAt(fx, url(s, i, v, d)))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'references'])
    expect(body.block_height).toBe(String(fx.m.lastHeight))
    shape('ExchangeReferences', body.references, ['anchoring'])
  })

  it('every case answers the issuer and verifier reference the rules give, at the last block and at probe blocks (L4208-4262)', async () => {
    const heights = [
      ...new Set([
        fx.m.lastHeight,
        ...fx.m.segStarts.filter((x) => x > fx.m.firstHeight),
        ...fx.m.recs.map((r) => r.height).slice(-2),
      ]),
    ]
    for (const h of heights) {
      for (const [s, i, v, d] of (await cases()).slice(0, 14)) {
        if (!fx.schemas.has(s)) continue
        const res = await getAt(fx, url(s, i, v, d), h)
        const vs = await vsAt(fx, h)
        if (!vs.has(i) || (v && !vs.has(v))) {
          expect([200, 404]).toContain(res.status)
          continue
        }
        const body = expectOk(res)
        expect(body.block_height).toBe(String(h))
        expectLike(body.references, await expected(h, s, i, v, d), `${s}/${i}/${v}/${d}@${h}`)
      }
    }
  })

  it('rule 1 needs a digest: without one, or under NO_DIGEST, the issuer reference is never ANCHORED_ENTRY', async () => {
    for (const [s, i, v] of (await cases()).filter((c) => c[3] === null)) {
      const r = expectOk(await getAt(fx, url(s, i, v, null))).references
      expect(r.issuer_reference_source).not.toBe('ANCHORED_ENTRY')
      expect(r.anchoring).toBeNull()
    }
  })

  it('issuer_accreditation_id is set for ANCHORED_ENTRY and EFFECTIVE_ENTRY, issuer_vs_id for SERVICE_ENTRY, never both', async () => {
    for (const [s, i, v, d] of (await cases()).slice(0, 20)) {
      const r = expectOk(await getAt(fx, url(s, i, v, d))).references
      expect((r.issuer_accreditation_id === null) !== (r.issuer_vs_id === null)).toBe(true)
      expect(r.issuer_vs_id !== null).toBe(r.issuer_reference_source === 'SERVICE_ENTRY')
      expect(r.issuer_accreditation_state === null).toBe(r.issuer_reference_source === 'SERVICE_ENTRY')
      if (r.verifier === null) {
        expect([r.verifier_accreditation_id, r.verifier_vs_id, r.verifier_reference_source]).toEqual([null, null, null])
      }
    }
  })

  it('issuer_vid and verifier_vid resolve through the DID lookup at the response block to the same references as the entry ids', async () => {
    const vs = await vsAt(fx, fx.m.lastHeight)
    for (const [s, i, v, d] of (await cases()).slice(0, 8)) {
      const byId = expectOk(await getAt(fx, url(s, i, v, d))).references
      const vid = vs.get(i)?.vid
      const vvid = v ? vs.get(v)?.vid : null
      const q = `/v5/exchange-record/references?schema_id=${s}&issuer_vid=${enc(vid)}${vvid ? `&verifier_vid=${enc(vvid)}` : ''}${d ? `&credential_digest=${enc(d)}` : ''}`
      const res = await getAt(fx, q)
      if (res.status === 200) expect(res.json.references).toEqual(byId)
      else expect(res.status).toBe(404)
    }
  })

  it('404 when the schema, an issuer entry, a verifier entry or a vid is not found', async () => {
    const [s, i] = (await anyCase()) ?? ['1', '1']
    expectProblem(await getAt(fx, url('999999', i, null, null)), 404)
    expectProblem(await getAt(fx, url(s, '999999', null, null)), 404)
    expectProblem(await getAt(fx, url(s, i, '999999', null)), 404)
    expectProblem(
      await getAt(fx, `/v5/exchange-record/references?schema_id=${s}&issuer_vid=${enc('did:web:nobody.invalid')}`),
      404
    )
    expectProblem(
      await getAt(
        fx,
        `/v5/exchange-record/references?schema_id=${s}&issuer_vs_id=${i}&verifier_vid=${enc('did:web:nobody.invalid')}`
      ),
      404
    )
  })

  it('400 when schema_id is missing, both or neither issuer keys are given, both verifier keys, or a value is malformed', async () => {
    const [s, i] = (await anyCase()) ?? ['1', '1']
    const base = '/v5/exchange-record/references'
    const bad = [
      `${base}`,
      `${base}?issuer_vs_id=${i}`,
      `${base}?schema_id=${s}`,
      `${base}?schema_id=${s}&issuer_vs_id=${i}&issuer_vid=${enc('did:web:a.example')}`,
      `${base}?schema_id=${s}&issuer_vs_id=${i}&verifier_vs_id=1&verifier_vid=${enc('did:web:a.example')}`,
      `${base}?schema_id=x&issuer_vs_id=${i}`,
      `${base}?schema_id=${s}&issuer_vs_id=x`,
      `${base}?schema_id=${s}&issuer_vs_id=${i}&credential_digest=${enc('!!')}`,
      `${base}?schema_id=${s}&issuer_vs_id=${i}&nonsense=1`,
      `${base}?schema_id=${s}&issuer_vs_id=${i}&limit=1`,
    ]
    for (const q of bad) expectProblem(await getAt(fx, q), 400)
  })
})
