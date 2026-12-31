// Subscribe Changes selector semantics (spec L6544-6556): dids U vsAccounts, corporationId, schemaIds, includeIssuers,
// and the block (B or B-1) at which each part is evaluated
import { type Pair, type Selector, type State, selectPairs } from './_contract'
import { ACC, baseline, cr, DID, ev, listWorld, point, svc, T } from './_world'

jest.setTimeout(60_000)

const key = (p: Pair): string => `${p.did}|${p.vsId}`
const sel = async (prev: State | null, cur: State, selector: Selector, h = 100): Promise<string[]> =>
  (await selectPairs(prev ? point(prev, { height: h - 1 }) : null, point(cur, { height: h }), selector)).map(key).sort()
const set = (...p: [string, string][]): string[] => p.map(([d, v]) => `${d}|${v}`).sort()

const A = DID.a
const B = DID.b
const C = DID.c
const DNEW = 'did:web:d.test'
const DOLD = 'did:web:d-old.test'

describe('no selector: every indexed DID', () => {
  it('every identifier of every entry, former ones within their window included', async () => {
    const w = listWorld()
    expect(await sel(w, w, {})).toEqual(
      set([DID.ecs, '1'], [A, '2'], [B, '3'], [C, '4'], [DNEW, '5'], [DOLD, '5'], [DOLD, '6'])
    )
  })
})

describe('dids, vsAccounts and corporationId', () => {
  const w = listWorld()
  it('dids brings the pairs of the DID and one hop down the validation tree', async () => {
    expect(await sel(w, w, { dids: [A] })).toEqual(set([A, '2'], [C, '4']))
  })
  it('vsAccounts brings every identifier of the entries holding the account, and one hop', async () => {
    expect(await sel(w, w, { vsAccounts: [ACC.d] })).toEqual(set([DNEW, '5'], [DOLD, '5']))
    expect(await sel(w, w, { vsAccounts: [ACC.a] })).toEqual(set([A, '2'], [C, '4']))
  })
  it('dids and vsAccounts are a union; corporationId intersects it; alone it selects its entries and the hop', async () => {
    expect(await sel(w, w, { dids: [A, B], vsAccounts: [ACC.d] })).toEqual(
      set([A, '2'], [B, '3'], [C, '4'], [DNEW, '5'], [DOLD, '5'])
    )
    expect(await sel(w, w, { dids: [A, B], vsAccounts: [ACC.d], corporationId: '3' })).toEqual(
      set([B, '3'], [C, '4'], [DNEW, '5'], [DOLD, '5'])
    )
    expect(await sel(w, w, { corporationId: '3' })).toEqual(set([B, '3'], [C, '4'], [DNEW, '5'], [DOLD, '5']))
  })
  it('a DID of two entries brings both pairs', async () => {
    expect(await sel(w, w, { dids: [DOLD] })).toEqual(set([DOLD, '5'], [DOLD, '6']))
  })
  it('an empty list is a given field that matches no DID', async () => {
    expect(await sel(w, w, { dids: [] })).toEqual([])
    expect(await sel(w, w, { vsAccounts: [] })).toEqual([])
    expect(await sel(w, w, { dids: [], vsAccounts: [], corporationId: '3' })).toEqual([])
    expect(await sel(w, w, { dids: [], vsAccounts: [ACC.d] })).toEqual(set([DNEW, '5'], [DOLD, '5']))
  })
  it('a former identifier within its window is selected by dids', async () => {
    expect(await sel(w, w, { dids: [DOLD], corporationId: '3' })).toEqual(set([DOLD, '5']))
  })
})

describe('the block at which each part is evaluated', () => {
  it('vsAccounts: an account held at B-1 or at B selects the entry', async () => {
    const prev = listWorld()
    const cur = listWorld()
    svc(cur, '2').vsAccount = null
    expect(await sel(prev, cur, { vsAccounts: [ACC.a] })).toEqual(set([A, '2'], [C, '4']))
    const prev2 = listWorld()
    svc(prev2, '2').vsAccount = null
    expect(await sel(prev2, listWorld(), { vsAccounts: [ACC.a] })).toEqual(set([A, '2'], [C, '4']))
  })
  it('vsAccounts: an account set and cleared within one block matches no selector', async () => {
    const prev = listWorld()
    const cur = listWorld()
    svc(prev, '2').vsAccount = null
    svc(cur, '2').vsAccount = null
    expect(await sel(prev, cur, { vsAccounts: [ACC.a] })).toEqual([])
  })
  it('dids and the one hop are read at B or at B-1: a validation that ended at B still brings the child', async () => {
    const prev = listWorld()
    const cur = listWorld()
    cur.accreditations = cur.accreditations.filter((a) => a.id !== '11' && a.id !== '12')
    expect(await sel(prev, cur, { dids: [A] })).toEqual(set([A, '2'], [C, '4']))
  })
  it('...and one that ended before B-1 brings no one', async () => {
    const cur = listWorld()
    cur.accreditations = cur.accreditations.filter((a) => a.id !== '11' && a.id !== '12')
    expect(await sel(cur, cur, { dids: [A] })).toEqual(set([A, '2']))
  })
  it('...and a validation that began at B brings it', async () => {
    const prev = listWorld()
    prev.accreditations = prev.accreditations.filter((a) => a.id !== '11' && a.id !== '12')
    expect(await sel(prev, listWorld(), { dids: [A] })).toEqual(set([A, '2'], [C, '4']))
  })
  it('a deleted entry holds nothing: a deleted validated entry brings no one hop', async () => {
    const cur = listWorld()
    const x = cur.accreditations.find((a) => a.id === '11')
    if (x) Object.assign(x, { deleted: true, endReason: 'REVOKED', accreditationState: 'REVOKED', recognized: false })
    expect(await sel(cur, cur, { dids: [A] })).toEqual(set([A, '2']))
  })
})

describe('schemaIds', () => {
  const w = baseline()
  it('adds the current identifier of every entry whose own evaluation holds a result it presents of those schemas', async () => {
    expect(await sel(w, w, { schemaIds: ['1'] })).toEqual(set([A, '2'], [B, '3'], [C, '4']))
    expect(await sel(w, w, { schemaIds: ['2'] })).toEqual(set([A, '2'], [C, '4']))
    expect(await sel(w, w, { schemaIds: ['4'] })).toEqual([])
  })
  it('credentials that fail are listed too (credentialTrusted false)', async () => {
    const s = baseline()
    cr(s, 'sc-a').proof.ok = false
    expect(await sel(s, s, { schemaIds: ['1'] })).toEqual(set([A, '2'], [B, '3'], [C, '4']))
  })
  it('the schema of a result is derived at the block, at B or at B-1', async () => {
    const prev = baseline()
    const cur = baseline()
    for (const e of cur.evaluations) e.credentials = e.credentials.filter((c) => !c.vtjscUrl?.endsWith('/1.json'))
    expect(await sel(prev, cur, { schemaIds: ['1'] })).toEqual(set([A, '2'], [B, '3'], [C, '4']))
    expect(await sel(cur, cur, { schemaIds: ['1'] })).toEqual([])
  })
  it('schemaIds adds its DIDs to the result of dids, vsAccounts and corporationId: a union, never an intersection', async () => {
    const w = listWorld()
    expect(await sel(w, w, { corporationId: '3', schemaIds: ['2'] })).toEqual(
      set([A, '2'], [B, '3'], [C, '4'], [DNEW, '5'], [DOLD, '5'])
    )
    expect(await sel(w, w, { dids: [DID.ecs], corporationId: '3', schemaIds: ['2'] })).toEqual(set([A, '2'], [C, '4']))
    expect(await sel(w, w, { dids: [B], corporationId: '3', schemaIds: ['4'] })).toEqual(set([B, '3']))
  })
  it('schemaIds: [] alone follows none; with dids it adds its DIDs to the union', async () => {
    expect(await sel(w, w, { schemaIds: [] })).toEqual([])
    expect(await sel(w, w, { dids: [DID.ecs], schemaIds: ['2'] })).toEqual(set([DID.ecs, '1'], [A, '2'], [C, '4']))
  })
  it('a former identifier that presents is not listed: only the current identifier of the entry', async () => {
    const s = baseline()
    svc(s, '3').vids = [
      { vid: B, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
    ]
    const copy = structuredClone(ev(s, B))
    copy.did = 'did:web:b2.test'
    s.evaluations.push(copy)
    const got = await sel(s, s, { schemaIds: ['1'] })
    expect(got).toContain(key({ did: 'did:web:b2.test', vsId: '3' }))
    expect(got).not.toContain(key({ did: B, vsId: '3' }))
  })
})

describe('includeIssuers', () => {
  const w = baseline()
  it('adds the pairs of R(d): the issuers of the credentials the trust relies on', async () => {
    expect(await sel(w, w, { dids: [B], includeIssuers: true })).toEqual(set([B, '3'], [A, '2']))
    expect(await sel(w, w, { dids: [B] })).toEqual(set([B, '3']))
    expect(await sel(w, w, { dids: [A], includeIssuers: true })).toEqual(set([A, '2']))
  })
  it('follows issuers transitively, without a depth limit', async () => {
    const s = baseline()
    // C identity credential issued by B: R(C) then reaches B and A
    const e = ev(s, C)
    const oc = e.credentials.find((c) => c.key === 'oc-c')
    if (oc) {
      oc.issuerDid = B
      oc.proof = { ok: true, verificationMethod: `${B}#k1`, key: `${B}#k1` }
    }
    const a = s.anchorings.find((x) => x.digest === oc?.digests?.sha384)
    if (a) Object.assign(a, { payerVsId: '3', issuerVsId: '3' })
    expect(await sel(s, s, { dids: [C], includeIssuers: true })).toEqual(set([C, '4'], [B, '3'], [A, '2']))
  })
  it('adds nothing to an empty set', async () => {
    expect(await sel(w, w, { dids: [], includeIssuers: true })).toEqual([])
  })
  it('does not add the Ecosystem DID', async () => {
    expect(await sel(w, w, { dids: [A], includeIssuers: true })).not.toContain(key({ did: DID.ecs, vsId: '1' }))
  })
  it('a rotated issuer: its former identifier is still selected at the rotation (R(d) at B or B-1)', async () => {
    const prev = baseline()
    const cur = baseline()
    svc(cur, '2').vids = [
      { vid: A, acquiredHeight: 10, replacedHeight: 100, transitionUntil: T(200) },
      { vid: 'did:web:a2.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null },
    ]
    const copy = structuredClone(ev(cur, A))
    copy.did = 'did:web:a2.test'
    cur.evaluations.push(copy)
    const got = await sel(prev, cur, { dids: [B], includeIssuers: true })
    expect(got).toContain(key({ did: A, vsId: '2' }))
    expect(got).toContain(key({ did: 'did:web:a2.test', vsId: '2' }))
  })
})

describe('snapshot mode (List Indexed DIDs): no block before', () => {
  it('vsAccounts is read at the snapshot block only', async () => {
    const cur = listWorld()
    svc(cur, '2').vsAccount = null
    const got = (await selectPairs(null, point(cur), { vsAccounts: [ACC.a] })).map(key)
    expect(got).toEqual([])
  })
})
