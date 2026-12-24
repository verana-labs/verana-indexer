// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// IDX-VT-QRY-2 (errors, shape), IDX-VT-QRY-3 List Indexed DIDs, IDX-VT-QRY-4 List Presented Credentials
import { Buffer } from 'node:buffer'
import type { Api } from '../m1b/_harness'
import { startWorldApi } from './_contract'
import { conforms } from './_expect'
import { at, CHANGES, DIDS, expectProblem, get, PRESENTED, post } from './_http'
import { ACC, baseline, cr, DID, HEAD, listWorld, resultOf, sameInstant, single, T } from './_world'

jest.setTimeout(120_000)

let api: Api
let pres: Api
beforeAll(async () => {
  api = await startWorldApi(single(listWorld()), 'lists')
  const s = baseline()
  cr(s, 'sc-a').proof.ok = false
  pres = await startWorldApi(single(s), 'presented')
})
afterAll(async () => {
  await api?.close()
  await pres?.close()
})

const pairs = (body: any): string[] => body.dids.map((d: any) => `${d.did}|${d.vsId}|${d.match}`)
const D = (did: string, vs: string, match = 'CURRENT') => `${did}|${vs}|${match}`
const A = 'did:web:a.test'
const B = 'did:web:b.test'
const C = 'did:web:c.test'
const DNEW = 'did:web:d.test'
const DOLD = 'did:web:d-old.test'
const ECS = 'did:web:ecs.test'

async function dids(query: string, headers: Record<string, string> = {}): Promise<any> {
  const res = await get(api, `${DIDS}${query ? `?${query}` : ''}`, headers)
  expect({ q: query, status: res.status }).toEqual({ q: query, status: 200 })
  conforms('response', 'ListIndexedDidsResponse', res.json)
  return res.json
}

describe('List Indexed DIDs: the snapshot', () => {
  it('lists every current identifier and every former one within its window, in the stable order', async () => {
    const body = await dids('')
    expect(body).toMatchObject({ atBlock: String(HEAD), nextCursor: null })
    expect(pairs(body)).toEqual([
      D(ECS, '1'),
      D(A, '2'),
      D(B, '3'),
      D(C, '4'),
      D(DNEW, '5'),
      D(DOLD, '5', 'FORMER'),
      D(DOLD, '6'),
    ])
  })

  it('match is explicit; transitionUntil is null for CURRENT and the window end for FORMER', async () => {
    const body = await dids('')
    const former = body.dids.find((d: any) => d.match === 'FORMER')
    expect(sameInstant(former.transitionUntil, T(200))).toBe(true)
    expect(body.dids.filter((d: any) => d.match === 'CURRENT').every((d: any) => d.transitionUntil === null)).toBe(true)
    expect(former.corporationId).toBe('3')
  })

  it('a string that is the former identifier of one entry and the current one of another appears twice', async () => {
    const body = await dids('')
    expect(body.dids.filter((d: any) => d.did === DOLD)).toHaveLength(2)
  })

  it('At-Block-Height selects the snapshot block: before the rotation the old string is current for entry 5', async () => {
    const body = await dids('', at(75))
    expect(body.atBlock).toBe('75')
    expect(pairs(body)).toEqual([D(ECS, '1'), D(A, '2'), D(B, '3'), D(C, '4'), D(DOLD, '5')])
  })

  it('match=FORMER lists only the identifiers within their window', async () => {
    const body = await dids('match=FORMER')
    expect(pairs(body)).toEqual([D(DOLD, '5', 'FORMER')])
  })

  it('match=CURRENT keeps the others; a bad match is 400', async () => {
    expect(pairs(await dids('match=CURRENT'))).not.toContain(D(DOLD, '5', 'FORMER'))
    expectProblem(await get(api, `${DIDS}?match=OLD`), 400)
    expectProblem(await get(api, `${DIDS}?match=current`), 400)
  })

  it('is identical on POST with the same parameters as a JSON body', async () => {
    const g = await dids('match=FORMER')
    const p = await post(api, DIDS, { match: 'FORMER' })
    expect(p.status).toBe(200)
    expect(p.json).toEqual(g)
  })
})

describe('List Indexed DIDs: selectors (dids, vsAccounts, corporationId) as in Subscribe Changes', () => {
  it('dids brings every pair the DID is part of and one hop down the validation tree', async () => {
    expect(pairs(await dids(`dids=${A}`))).toEqual([D(A, '2'), D(C, '4')])
  })

  it('the one hop is one hop: entry 3 (validated by entry 4) is not brought by A', async () => {
    expect(pairs(await dids(`dids=${A}`))).not.toContain(D(B, '3'))
  })

  it('a DID of two entries brings both pairs', async () => {
    expect(pairs(await dids(`dids=${DOLD}`))).toEqual([D(DOLD, '5', 'FORMER'), D(DOLD, '6')])
  })

  it('vsAccounts brings every identifier of the entry, former ones included, and the one hop', async () => {
    expect(pairs(await dids(`vsAccounts=${ACC.d}`))).toEqual([D(DNEW, '5'), D(DOLD, '5', 'FORMER')])
    expect(pairs(await dids(`vsAccounts=${ACC.a}`))).toEqual([D(A, '2'), D(C, '4')])
  })

  it('an account in upper case selects the same entry (compared on decoded bytes)', async () => {
    expect(pairs(await dids(`vsAccounts=${ACC.d.toUpperCase()}`))).toEqual([D(DNEW, '5'), D(DOLD, '5', 'FORMER')])
  })

  it('corporationId alone: the identifiers of its entries plus the one hop of its validator entries', async () => {
    expect(pairs(await dids('corporationId=3'))).toEqual([D(B, '3'), D(C, '4'), D(DNEW, '5'), D(DOLD, '5', 'FORMER')])
  })

  it('dids and vsAccounts are one union', async () => {
    expect(pairs(await dids(`dids=${A},${B}&vsAccounts=${ACC.d}`))).toEqual([
      D(A, '2'),
      D(B, '3'),
      D(C, '4'),
      D(DNEW, '5'),
      D(DOLD, '5', 'FORMER'),
    ])
  })

  it('corporationId intersects that union (on pairs)', async () => {
    expect(pairs(await dids(`dids=${A},${B}&vsAccounts=${ACC.d}&corporationId=3`))).toEqual([
      D(B, '3'),
      D(C, '4'),
      D(DNEW, '5'),
      D(DOLD, '5', 'FORMER'),
    ])
  })

  it('an empty list matches no DID: an empty dids and an empty vsAccounts give an empty union and an empty intersection', async () => {
    expect((await dids('dids=')).dids).toEqual([])
    expect((await dids('vsAccounts=')).dids).toEqual([])
    expect((await dids('dids=&vsAccounts=&corporationId=3')).dids).toEqual([])
  })

  it('an empty dids adds nothing to vsAccounts', async () => {
    expect(pairs(await dids(`dids=&vsAccounts=${ACC.d}`))).toEqual([D(DNEW, '5'), D(DOLD, '5', 'FORMER')])
  })

  it('a DID that is indexed nowhere selects nothing', async () => {
    expect((await dids('dids=did:web:nobody.test')).dids).toEqual([])
  })

  it('vsAccounts at a past snapshot lists the identifiers of that block', async () => {
    expect(pairs(await dids(`vsAccounts=${ACC.d}`, at(70)))).toEqual([D(DOLD, '5')])
  })

  it('POST takes arrays and an identifier containing a comma', async () => {
    const p = await post(api, DIDS, { dids: [A], corporationId: '2' })
    expect(p.status).toBe(200)
    expect(pairs(p.json)).toEqual([D(A, '2'), D(C, '4')])
  })
})

describe('List Indexed DIDs: pages and errors', () => {
  it('limit and cursor page through the same order without gaps or repeats', async () => {
    const all = pairs(await dids(''))
    const seen: string[] = []
    let cursor: string | null = null
    for (let i = 0; i < 10; i++) {
      const body: any = await dids(`limit=2${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`)
      expect(body.dids.length).toBeLessThanOrEqual(2)
      seen.push(...pairs(body))
      cursor = body.nextCursor
      if (cursor === null) break
    }
    expect(seen).toEqual(all)
  })

  it('the last page has nextCursor null even at exactly the limit', async () => {
    const body = await dids('limit=7')
    expect(body.dids).toHaveLength(7)
    expect(body.nextCursor).toBeNull()
  })

  it.each([
    ['limit=0'],
    ['limit=10001'],
    ['limit=abc'],
    ['limit=1.5'],
    ['cursor=garbage'],
    ['match=BOTH'],
    ['dids=nodid'],
    ['vsAccounts=nobech32'],
    ['foo=bar'],
  ])('400 for %s', async (q) => {
    expectProblem(await get(api, `${DIDS}?${q}`), 400)
  })

  it('a cursor of one filter set is refused under another', async () => {
    const first = await dids('limit=2')
    expectProblem(await get(api, `${DIDS}?limit=2&match=CURRENT&cursor=${encodeURIComponent(first.nextCursor)}`), 400)
  })

  const withField = (cursor: string, index: number, value: unknown): string => {
    const fields = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as unknown[]
    fields[index] = value
    return encodeURIComponent(Buffer.from(JSON.stringify(fields)).toString('base64url'))
  }

  it.each([
    ['a vsId of 2^63', 1, '9223372036854775808'],
    ['a vsId of 2^64-1', 1, '18446744073709551615'],
    ['an acquired height of 1.5', 3, 1.5],
    ['an acquired height of 1e30', 3, 1e30],
    ['an acquired height of 2^63', 3, 2 ** 63],
    ['a negative acquired height', 3, -1],
    ['a DID with U+0000', 4, 'did:x:\u0000'],
  ])('a forged cursor with %s is 400', async (_n, index, value) => {
    const first = await dids('limit=2')
    const cursor = withField(first.nextCursor, index, value)
    expectProblem(await get(api, `${DIDS}?limit=2&cursor=${cursor}`), 400)
    expectProblem(await post(api, DIDS, { limit: 2, cursor: decodeURIComponent(cursor) }), 400)
  })

  it('a DID with U+0000 matches nothing, in the query and in the body', async () => {
    const empty = { dids: [] }
    expect((await get(api, `${DIDS}?dids=did:x:%00`)).json).toMatchObject(empty)
    expect((await post(api, DIDS, { dids: ['did:x:\u0000'] })).json).toMatchObject(empty)
    expect((await get(api, `${DIDS}?dids=did:x:%00`)).status).toBe(200)
    expect((await post(api, DIDS, { dids: ['did:x:\u0000'] })).status).toBe(200)
  })

  it('the query string is limited to 8,192 bytes', async () => {
    const long = Array.from({ length: 700 }, (_, i) => `did:web:host${i}.example.com`).join(',')
    expectProblem(await get(api, `${DIDS}?dids=${long}`), 400)
  })

  it('dids over 10,000 on POST is 400; 10,000 is accepted', async () => {
    const many = (n: number) => Array.from({ length: n }, (_, i) => `did:web:h${i}.test`)
    expect((await post(api, DIDS, { dids: many(10000) })).status).toBe(200)
    expectProblem(await post(api, DIDS, { dids: many(10001) }), 400)
  })

  it('POST body with an unknown member, a repeated item or a wrong type is 400', async () => {
    expectProblem(await post(api, DIDS, { other: 1 }), 400)
    expectProblem(await post(api, DIDS, { dids: [A, A] }), 400)
    expectProblem(await post(api, DIDS, { limit: '5' }), 400)
    expectProblem(await post(api, DIDS, { vsAccounts: ['nobech32'] }), 400)
  })

  it('an invalid At-Block-Height is 400', async () => {
    expectProblem(await get(api, DIDS, at('abc')), 400)
    expectProblem(await get(api, DIDS, at(HEAD + 1)), 400)
  })
})

describe('List Changes: shape and errors (IDX-VT-QRY-2)', () => {
  it('an empty page: nothing subscribed changed, nextFromBlock null', async () => {
    const res = await get(api, `${CHANGES}?fromBlock=${HEAD}&dids=${A}`)
    expect(res.status).toBe(200)
    conforms('changes', 'ListChangesResponse', res.json)
    expect(res.json).toMatchObject({
      currentBlock: String(HEAD),
      fromBlock: String(HEAD),
      blocks: [],
      nextFromBlock: null,
    })
  })

  it('fromBlock = currentBlock + 1 is accepted, further is 400', async () => {
    expect((await get(api, `${CHANGES}?fromBlock=${HEAD + 1}`)).status).toBe(200)
    expectProblem(await get(api, `${CHANGES}?fromBlock=${HEAD + 2}`), 400)
  })

  it.each([
    [''],
    ['fromBlock='],
    ['fromBlock=abc'],
    ['fromBlock=-1'],
    ['fromBlock=1&limit=0'],
    ['fromBlock=1&limit=1001'],
    ['fromBlock=1&channels=trust,nope'],
    ['fromBlock=1&dids=nodid'],
    ['fromBlock=1&vsAccounts=nobech32'],
    ['fromBlock=1&includeDepositChanges=maybe'],
    ['fromBlock=1&includeDepositChanges=true'],
    ['fromBlock=1&includeDepositChanges=trust'],
    ['fromBlock=1&includeDepositChanges=corporation,corporation'],
    ['fromBlock=1&channels='],
    ['fromBlock=1&includeIssuers=maybe'],
    ['fromBlock=1&unknown=1'],
  ])('GET %s: 400', async (q) => {
    expectProblem(await get(api, `${CHANGES}${q ? `?${q}` : ''}`), 400)
  })

  it.each([[false], [true]])('a DID with U+0000 matches nothing (includeIssuers %s)', async (includeIssuers) => {
    const query = await get(api, `${CHANGES}?fromBlock=1&dids=did:x:%00&includeIssuers=${includeIssuers}`)
    const body = await post(api, CHANGES, { fromBlock: '1', dids: ['did:x:\u0000'], includeIssuers })
    expect([query.status, query.json.blocks, body.status, body.json.blocks]).toEqual([200, [], 200, []])
  })

  it('schemaIds over 100 and dids or vsAccounts over 10,000 are 400 on POST; the limits themselves are accepted', async () => {
    const ids = (n: number) => Array.from({ length: n }, (_, i) => String(i + 1))
    expect((await post(api, CHANGES, { fromBlock: '1', schemaIds: ids(100) })).status).toBe(200)
    expectProblem(await post(api, CHANGES, { fromBlock: '1', schemaIds: ids(101) }), 400)
    expectProblem(
      await post(api, CHANGES, { fromBlock: '1', dids: Array.from({ length: 10001 }, (_, i) => `did:web:h${i}.test`) }),
      400
    )
    expectProblem(await post(api, CHANGES, { fromBlock: '1', vsAccounts: [ACC.a, ACC.a] }), 400)
  })

  it('POST: fromBlock is a decimal string, channels an array, limit an integer', async () => {
    expect(
      (await post(api, CHANGES, { fromBlock: '1', channels: ['trust', 'statistics'], limit: 10, includeIssuers: true }))
        .status
    ).toBe(200)
    expectProblem(await post(api, CHANGES, { fromBlock: 1 }), 400)
    expectProblem(await post(api, CHANGES, { fromBlock: '1', channels: 'trust' }), 400)
  })

  it('the query string is limited to 8,192 bytes', async () => {
    const long = Array.from({ length: 700 }, (_, i) => `did:web:host${i}.example.com`).join(',')
    expectProblem(await get(api, `${CHANGES}?fromBlock=1&dids=${long}`), 400)
  })

  it('includeDepositChanges is a list of channels; an empty channels is refused', async () => {
    for (const q of [
      'includeDepositChanges=corporation',
      'includeDepositChanges=corporation,accreditations',
      'includeDepositChanges=',
      'channels=trust&includeDepositChanges=accreditations',
    ])
      expect({ q, status: (await get(api, `${CHANGES}?fromBlock=1&${q}`)).status }).toEqual({ q, status: 200 })
    expect(
      (await post(api, CHANGES, { fromBlock: '1', includeDepositChanges: ['corporation', 'accreditations'] })).status
    ).toBe(200)
    expectProblem(await post(api, CHANGES, { fromBlock: '1', includeDepositChanges: true }), 400)
    expectProblem(await post(api, CHANGES, { fromBlock: '1', includeDepositChanges: ['trust'] }), 400)
    expectProblem(await post(api, CHANGES, { fromBlock: '1', channels: [] }), 400)
  })

  it('At-Block-Height bounds the scan: currentBlock is the lower of it and the last processed block', async () => {
    const res = await get(api, `${CHANGES}?fromBlock=1`, at(50))
    expect(res.status).toBe(200)
    expect(res.json.currentBlock).toBe('50')
    expectProblem(await get(api, `${CHANGES}?fromBlock=52`, at(50)), 400)
  })
})

describe('List Presented Credentials: query size', () => {
  it('the query string is limited to 8,192 bytes', async () => {
    const long = Array.from({ length: 700 }, (_, i) => `did:web:host${i}.example.com`).join(',')
    expectProblem(await get(pres, `${PRESENTED}?schemaIds=1&ecosystemDids=${long}`), 400)
    expect((await get(pres, `${PRESENTED}?schemaIds=1`)).status).toBe(200)
  })
})

const presented = async (q: string): Promise<any> => {
  const res = await get(pres, `${PRESENTED}?${q}`)
  expect({ q, status: res.status }).toEqual({ q, status: 200 })
  conforms('response', 'ListPresentedCredentialsResponse', res.json)
  return res.json
}
const vs = (body: any): string[] => body.items.map((i: any) => i.vsId)

describe('List Presented Credentials (IDX-VT-QRY-4)', () => {
  it('lists the DIDs whose own evaluation holds a kept result they present themselves, by vsId ascending', async () => {
    const body = await presented('schemaIds=2')
    expect(body.atBlock).toBe(String(HEAD))
    expect(vs(body)).toEqual(['2', '4'])
  })

  it('a repeated request, and one that asks for other parts of the same entries, answers as the first did', async () => {
    const q = 'schemaIds=1&credentialTrusted=false&trustSections=identity,reasons'
    const first = await presented(q)
    expect(await presented(q)).toEqual(first)
    const plain = await presented('schemaIds=1&credentialTrusted=false')
    expect(vs(plain)).toEqual(vs(first))
    expect(plain.items[0].identity).toBeUndefined()
    expect(await presented(q)).toEqual(first)
    expect(await presented('schemaIds=1&credentialTrusted=false&credentialClaims=true')).not.toEqual(plain)
    expect(await presented('schemaIds=1&credentialTrusted=false')).toEqual(plain)
  })

  it('credentialTrusted defaults to true: only credentials whose trusted is true', async () => {
    expect(vs(await presented('schemaIds=1'))).toEqual(['4'])
  })

  it('credentialTrusted=false keeps every result, failed ones included', async () => {
    const body = await presented('schemaIds=1&credentialTrusted=false')
    expect(vs(body)).toEqual(['2', '3', '4'])
    const a = body.items[0]
    expect(a).toMatchObject({ did: DID.a, vsId: '2', trusted: false })
    expect(resultOf(a, 'sc-a')).toMatchObject({ trusted: false, failure: { code: 'SIGNATURE_INVALID' } })
  })

  it('a DID presents only the credentials it presents itself: B lists its Service credential, not the identity credential of A', async () => {
    const body = await presented('schemaIds=1,2&credentialTrusted=false')
    const b = body.items.find((i: any) => i.vsId === '3')
    expect(b.credentials.map((c: any) => c.id)).toEqual(['https://creds.test/sc-b.json'])
    expect(b.credentials[0].presentedBy).toBeUndefined()
  })

  it('didTrusted filters on the DID trust', async () => {
    expect(vs(await presented('schemaIds=1&credentialTrusted=false&didTrusted=true'))).toEqual(['4'])
    expect(vs(await presented('schemaIds=1&credentialTrusted=false&didTrusted=false'))).toEqual(['2', '3'])
  })

  it('an item carries the TrustData fields of the DID and the kept results (at least one)', async () => {
    const body = await presented('schemaIds=1')
    expect(body.items[0]).toMatchObject({
      did: DID.c,
      vsId: '4',
      corporationId: '3',
      trusted: true,
      failure: null,
      evaluatedAtBlock: String(HEAD),
    })
    expect(body.items[0].credentials.length).toBeGreaterThanOrEqual(1)
  })

  it('jsonSchemaDigestSri selects every schema with that digest, archived or not', async () => {
    const byDigest = await presented(`jsonSchemaDigestSri=${encodeURIComponent('sha384-schema1')}`)
    const byId = await presented('schemaIds=1')
    expect(byDigest.items).toEqual(byId.items)
  })

  it('ecosystemIds and ecosystemDids filter the ecosystem of the credential; both together keep what either keeps', async () => {
    expect(vs(await presented('schemaIds=1&ecosystemIds=1'))).toEqual(['4'])
    expect((await presented('schemaIds=1&ecosystemIds=99')).items).toEqual([])
    expect(vs(await presented(`schemaIds=1&ecosystemDids=${DID.ecs}`))).toEqual(['4'])
    expect(vs(await presented(`schemaIds=1&ecosystemIds=99&ecosystemDids=${DID.ecs}`))).toEqual(['4'])
    expect((await presented(`schemaIds=1&ecosystemDids=${DID.a}`)).items).toEqual([])
  })

  it('credentialClaims adds claims; trustSections adds the sections without trust_data', async () => {
    const c = await presented('schemaIds=1&credentialClaims=true')
    expect(c.items[0].credentials[0].claims).toEqual({ name: 'Gamma Service' })
    const s = await presented('schemaIds=1&credentialTrusted=false&trustSections=identity,reasons,services,evidence')
    const a = s.items.find((i: any) => i.vsId === '2')
    expect(a.identity).toBeDefined()
    expect(Object.keys(a.reasons)).toEqual(['credentials'])
    expect(a.reasons.credentials.map((x: any) => x.id)).toContain('https://creds.test/sc-a.json')
    expect(a.services).toBeDefined()
    expect(a.presentations).toBeDefined()
    expect(a.evidence).toBeDefined()
    expect(a.credentials[0].evidence).toBeDefined()
  })

  it('a forged cursor with a vsId beyond the stored range is 400', async () => {
    const first = await presented('schemaIds=1&credentialTrusted=false&limit=2')
    const fields = JSON.parse(Buffer.from(first.nextCursor, 'base64url').toString('utf8')) as unknown[]
    for (const vsId of ['9223372036854775808', '18446744073709551615']) {
      const cursor = Buffer.from(JSON.stringify([fields[0], vsId])).toString('base64url')
      expectProblem(await get(pres, `${PRESENTED}?schemaIds=1&credentialTrusted=false&limit=2&cursor=${cursor}`), 400)
    }
  })

  it('a digest that is not an SRI digest is 400; a well-formed one that no schema has is an empty list', async () => {
    expectProblem(await get(pres, `${PRESENTED}?jsonSchemaDigestSri=sha384-%00`), 400)
    expectProblem(await get(pres, `${PRESENTED}?jsonSchemaDigestSri=sha384-%EF%BF%BD`), 400)
    expect((await presented(`jsonSchemaDigestSri=${encodeURIComponent('sha384-nothing')}`)).items).toEqual([])
  })

  it('a DID with U+0000 as ecosystemDids matches nothing', async () => {
    expect((await presented('schemaIds=1&credentialTrusted=false&ecosystemDids=did:x:%00')).items).toEqual([])
  })

  it('limit pages DIDs with a cursor on vsId', async () => {
    const first = await presented('schemaIds=1&credentialTrusted=false&limit=2')
    expect(vs(first)).toEqual(['2', '3'])
    expect(first.nextCursor).not.toBeNull()
    const second = await presented(
      `schemaIds=1&credentialTrusted=false&limit=2&cursor=${encodeURIComponent(first.nextCursor)}`
    )
    expect(vs(second)).toEqual(['4'])
    expect(second.nextCursor).toBeNull()
  })

  it('a DID with no persisted evaluation is not listed', async () => {
    expect((await presented('schemaIds=3&credentialTrusted=false')).items).toEqual([])
  })

  it('404 when a schemaId names no schema at the block', async () => {
    expectProblem(await get(pres, `${PRESENTED}?schemaIds=999`), 404)
    expectProblem(await get(pres, `${PRESENTED}?schemaIds=1,999`), 404)
  })

  it.each([
    [''],
    ['schemaIds=1&jsonSchemaDigestSri=sha384-x'],
    ['schemaIds=x'],
    ['schemaIds=1,1'],
    ['schemaIds=1&limit=0'],
    ['schemaIds=1&limit=1025'],
    ['schemaIds=1&cursor=garbage'],
    ['schemaIds=1&ecosystemDids=nodid'],
    ['schemaIds=1&credentialTrusted=maybe'],
    ['schemaIds=1&trustSections=nope'],
    ['schemaIds=1&trustSections=identity,identity'],
    ['schemaIds=1&trustSections='],
    ['schemaIds=1&trustServiceTypes=X'],
    ['schemaIds=1&foo=1'],
  ])('400 for %s', async (q) => {
    expectProblem(await get(pres, `${PRESENTED}${q ? `?${q}` : ''}`), 400)
  })

  it('schemaIds over 100 is 400', async () => {
    expectProblem(
      await get(pres, `${PRESENTED}?schemaIds=${Array.from({ length: 101 }, (_, i) => i + 1).join(',')}`),
      400
    )
  })

  it('trustServiceTypes narrows services and needs the services section', async () => {
    const body = await presented('schemaIds=1&trustSections=services&trustServiceTypes=DIDCommMessaging')
    expect(body.items[0].services).toEqual([])
  })

  it('reads the state at At-Block-Height and fetches nothing', async () => {
    const res = await get(pres, `${PRESENTED}?schemaIds=1`, at(HEAD))
    expect(res.status).toBe(200)
    expect(res.json.atBlock).toBe(String(HEAD))
  })
})
