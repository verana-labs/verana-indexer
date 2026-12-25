// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-CS-QRY-3 Render JSON Schema (L2446-2460)
import '../m1b/_env'
import { expectOk, get } from '../m1b/_http'
import { close, type Fx, getAt, LAST, openFull, openGenesis, rawBytes } from './_fixture'
import { digestSri, jcsOfText, jsonSchemaId } from './_jcs'

jest.setTimeout(240_000)

let fx: Fx
let gx: Fx

beforeAll(async () => {
  fx = await openFull('cs_js')
  gx = await openGenesis('cs_js_g')
})
afterAll(async () => {
  await close(fx)
  await close(gx)
})

const js = (id: string | number, h?: number, f: Fx = fx) =>
  rawBytes(f.api, `/v5/credential-schema/js/${id}`, h === undefined ? {} : { 'At-Block-Height': String(h) })
const stored = (id: string, h = LAST): string => {
  const s = fx.w.schemaAt(id, h)
  if (!s) throw new Error(`no schema ${id} at ${h}`)
  return s.json_schema
}
const problem = (res: { status: number; headers: Headers }, status: number): void => {
  expect(res.status).toBe(status)
  expect(res.headers.get('content-type') ?? '').toMatch(/^application\/problem\+json/)
}

describe('CS-QRY-3 the body (A28, L2452-2456)', () => {
  it('is the stored json_schema byte for byte, with Content-Type exactly application/schema+json', async () => {
    const res = await js(1)
    expect(res.status).toBe(200)
    expect(res.headers.get('content-type')).toBe('application/schema+json')
    expect(res.bytes.toString('utf8')).toBe(stored('1'))
  })

  it('is not wrapped: no envelope, no block_height in the body', async () => {
    const res = await js(1)
    expect(res.status).toBe(200)
    const doc = JSON.parse(res.bytes.toString('utf8'))
    expect(doc.block_height).toBeUndefined()
    expect(doc.schema).toBeUndefined()
    expect(doc.$id).toBe(jsonSchemaId('vna-idx5-1', '1'))
  })

  it('every schema of the recording: bytes equal the stored string, which is canonical and carries the own $id', async () => {
    for (const id of fx.w.schemaIds()) {
      const res = await js(id)
      expect(res.status).toBe(200)
      const text = res.bytes.toString('utf8')
      expect(text).toBe(stored(id))
      expect(jcsOfText(text)).toBe(text)
      expect(JSON.parse(text).$id).toBe(jsonSchemaId('vna-idx5-1', id))
    }
  })

  it('the stored bytes hash to the digest of the schema as GET serves it', async () => {
    for (const id of ['1', '7', '40']) {
      const s = expectOk(await getAt(fx, `/v5/credential-schema/get/${id}`)).schema
      expect((await js(id)).bytes.toString('utf8')).toBe(s.json_schema)
      expect(s.json_schema_digest_sri).toBe(digestSri(s.json_schema))
    }
  })

  it('the second segment alone serves the genesis transform: re-id with its own vpr id, canonical, byte exact', async () => {
    for (const id of ['1', '19', '60']) {
      const res = await js(id, 919, gx)
      expect(res.status).toBe(200)
      const text = res.bytes.toString('utf8')
      expect(text).toBe(gx.w.schemaAt(id, 919)?.json_schema)
      expect(JSON.parse(text).$id).toBe(jsonSchemaId('vna-idx5-2', id))
      expect(jcsOfText(text)).toBe(text)
    }
  })
})

describe('CS-QRY-3 At-Block-Height (Q1, Q5)', () => {
  it.each([
    141, 142, 262, 824, 918, 919, 961,
  ])('at %i: 404 before the creation block, the same stored bytes after it', async (h) => {
    expect((await js(1, 142)).status).toBe(200)
    for (const id of fx.w.schemaIds()) {
      const res = await js(id, h)
      if (!fx.w.schemaAt(id, h)) {
        problem(res, 404)
        continue
      }
      expect(res.status).toBe(200)
      expect(res.bytes.toString('utf8')).toBe(stored(id, h))
    }
  })

  it('archiving a schema keeps it served (17 at 262, 25 at 824)', async () => {
    for (const [id, h] of [
      ['17', 262],
      ['25', 824],
    ] as const) {
      expect((await js(id, h - 1)).bytes.toString('utf8')).toBe((await js(id, h)).bytes.toString('utf8'))
      expect((await js(id, h)).status).toBe(200)
    }
  })

  it('does not echo the height in the body, and 400 above the last block or for height 0', async () => {
    expect((await js(1, LAST)).bytes.toString('utf8')).toBe(stored('1'))
    problem(await js(1, LAST + 1), 400)
    problem(await js(1, 0), 400)
  })

  it.each(['abc', '-1', '1.5', ''])('400 for At-Block-Height %j', async (v) => {
    expect((await js(1)).status).toBe(200)
    problem(await rawBytes(fx.api, '/v5/credential-schema/js/1', { 'At-Block-Height': v }), 400)
  })
})

describe('CS-QRY-3 errors (L2458, Q8)', () => {
  it('404 for an unknown id, as a problem document', async () => {
    expect((await js(1)).status).toBe(200)
    problem(await js(9999), 404)
    problem(await js(89), 404)
  })

  it.each(['0', 'abc', '-1', '1.5', '01x'])('400 for the id %s', async (id) => {
    expect((await js(1)).status).toBe(200)
    problem(await js(id), 400)
  })

  it('400 for an unknown query parameter', async () => {
    expect((await js(1)).status).toBe(200)
    problem(await rawBytes(fx.api, '/v5/credential-schema/js/1?x=1'), 400)
  })

  it('the route is not shadowed: get and js answer for the same id', async () => {
    expectOk(await get(fx.api, '/v5/credential-schema/get/1'))
    expect((await js(1)).status).toBe(200)
  })
})
