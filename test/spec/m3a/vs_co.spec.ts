// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// VS-QRY-1/-2 `ecosystem_ids` (L1451, L1581) and CO-QRY-1/-2 `controlled_ecosystem_ids` (L1772) from M3a on
import '../m1b/_env'
import { expectOk } from '../m1b/_http'
import { close, enc, type Fx, getAt, LAST, openFull, versionHeights } from './_fixture'

jest.setTimeout(480_000)

let fx: Fx

beforeAll(async () => {
  fx = await openFull('vs_co')
})
afterAll(async () => {
  await close(fx)
})

const num = (a: string, b: string): number => Number(a) - Number(b)
const heights = (): number[] =>
  [...new Set(fx.w.ecoIds().flatMap((id) => versionHeights(fx.w.ecos.get(id))))].sort((a, b) => a - b)
// ecosystems whose vs_id is the entry at h, ascending numeric (A22)
const ecosOf = (vs: string, h: number): string[] =>
  fx.w
    .ecoIds()
    .filter((id) => fx.w.ecoAt(id, h)?.vs_id === vs)
    .sort(num)
// ecosystems whose vs_id entry the corporation owns at h
const controlled = (corp: string, h: number): string[] =>
  fx.w
    .ecoIds()
    .filter((id) => {
      const e = fx.w.ecoAt(id, h)
      return e !== undefined && fx.w.ownerOf(e.vs_id) === corp
    })
    .sort(num)

const vsList = async (q = '', h?: number) =>
  expectOk(await getAt(fx, `/v5/verifiable-service/list?limit=1024${q ? `&${q}` : ''}`, h)).verifiable_services as any[]
const coList = async (q = '', h?: number) =>
  expectOk(await getAt(fx, `/v5/corporation/list?limit=1024${q ? `&${q}` : ''}`, h)).corporations as any[]

describe('VS-QRY-1/-2 ecosystem_ids (E23, A22)', () => {
  it('the entry of an ecosystem lists it; an entry of none lists []', async () => {
    const e = expectOk(await getAt(fx, '/v5/verifiable-service/get/83')).verifiable_service
    expect(e.ecosystem_ids).toEqual(ecosOf('83', LAST))
    expect(e.ecosystem_ids).toEqual(['2'])
    const none = (await vsList()).find((v) => ecosOf(v.id, LAST).length === 0)
    expect(expectOk(await getAt(fx, `/v5/verifiable-service/get/${none.id}`)).verifiable_service.ecosystem_ids).toEqual(
      []
    )
  })

  it('every entry of the list, at every height where an ecosystem changes, is the model, ids ascending numeric', async () => {
    let seen = 0
    for (const h of heights()) {
      for (const v of await vsList('', h)) {
        expect(v.ecosystem_ids).toEqual(ecosOf(v.id, h))
        if (v.ecosystem_ids.length > 0) seen++
      }
    }
    expect(seen).toBeGreaterThan(50)
  })

  it('a move follows the update of ecosystem 1 (90): entry 13 loses it, entry 14 gains it, and the get agrees', async () => {
    for (const [h, a, b] of [
      [89, ['1'], []],
      [90, [], ['1']],
      [961, [], ['1']],
    ] as const) {
      expect(expectOk(await getAt(fx, '/v5/verifiable-service/get/13', h)).verifiable_service.ecosystem_ids).toEqual(a)
      expect(expectOk(await getAt(fx, '/v5/verifiable-service/get/14', h)).verifiable_service.ecosystem_ids).toEqual(b)
    }
  })

  it('an entry that is the vs_id of several ecosystems lists them all, ascending (when the recording has one)', async () => {
    const multi = (await vsList()).filter((v) => ecosOf(v.id, LAST).length > 1)
    for (const v of multi) expect(v.ecosystem_ids).toEqual(ecosOf(v.id, LAST))
  })

  it('the get by vid carries the field too', async () => {
    const vid = fx.w.vidAt('83', LAST) as string
    const body = expectOk(await getAt(fx, `/v5/verifiable-service/get?vid=${enc(vid)}`))
    expect(body.verifiable_service.ecosystem_ids).toEqual(['2'])
  })
})

describe('VS-QRY-2 schema_id and ecosystem_id are served from M5a1 (L1581, A22)', () => {
  it('ecosystem_id keeps the entry of the ecosystem, whatever the participations', async () => {
    const eco = ecosOf('83', LAST)[0]
    const got = expectOk(await getAt(fx, `/v5/verifiable-service/list?ecosystem_id=${eco}&limit=1024`))
    expect(got.verifiable_services.map((v: any) => v.id)).toContain('83')
  })

  it('schema_id answers a list', async () => {
    expectOk(await getAt(fx, '/v5/verifiable-service/list?schema_id=1'))
  })
})

describe('CO-QRY-1/-2 controlled_ecosystem_ids (E24, A22)', () => {
  it('every corporation, at every height where an ecosystem changes, controls the ecosystems whose entry it owns', async () => {
    let seen = 0
    for (const h of heights()) {
      for (const c of await coList('', h)) {
        expect(c.controlled_ecosystem_ids).toEqual(controlled(c.id, h))
        if (c.controlled_ecosystem_ids.length > 0) seen++
      }
    }
    expect(seen).toBeGreaterThan(10)
  })

  it('the get agrees with the list, ids ascending numeric', async () => {
    for (const c of (await coList()).filter((x) => controlled(x.id, LAST).length > 0).slice(0, 6)) {
      const got = expectOk(await getAt(fx, `/v5/corporation/get/${c.id}`)).corporation
      expect(got.controlled_ecosystem_ids).toEqual(controlled(c.id, LAST))
    }
    const none = (await coList()).find((x) => controlled(x.id, LAST).length === 0)
    if (none)
      expect(expectOk(await getAt(fx, `/v5/corporation/get/${none.id}`)).corporation.controlled_ecosystem_ids).toEqual(
        []
      )
  })

  it('the owner of entry 13 controls ecosystem 1 before the update (89) and the owner of entry 14 after it (90)', async () => {
    const o13 = fx.w.ownerOf('13') as string
    const o14 = fx.w.ownerOf('14') as string
    expect(expectOk(await getAt(fx, `/v5/corporation/get/${o13}`, 89)).corporation.controlled_ecosystem_ids).toContain(
      '1'
    )
    expect(expectOk(await getAt(fx, `/v5/corporation/get/${o14}`, 90)).corporation.controlled_ecosystem_ids).toContain(
      '1'
    )
    if (o13 !== o14)
      expect(
        expectOk(await getAt(fx, `/v5/corporation/get/${o13}`, 90)).corporation.controlled_ecosystem_ids
      ).not.toContain('1')
  })
})
