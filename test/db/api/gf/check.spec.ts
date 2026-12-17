import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { checkAcceptance } from '../../../../src/modules/gf/acceptance_rows'
import { blockTime, type GfWorld, HEIGHTS, iso, isoBlock, openGfWorld, sec } from '../../../helper/gf_world'
import { buildScenario, DEADLINE_ECOSYSTEM } from './scenario'
import { shape } from './shape'

jest.setTimeout(180000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  await buildScenario(w)
}, 180000)
afterAll(async () => w?.close())

const P = '/v5/governance-framework/check-acceptance'
const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const url = (e: number, c: number, when?: string) =>
  `${P}?ecosystem_id=${e}&corporation_id=${c}${when === undefined ? '' : `&at=${encodeURIComponent(when)}`}`
const check = async (e: number, c: number, when?: string, h?: number) =>
  (await w.get(url(e, c, when), h === undefined ? {} : at(h))).json
const verdict = (b: Record<string, unknown>) => [
  b.evaluated_height,
  b.accepted,
  b.in_grace,
  b.passes,
  b.version_in_force,
]

describe('GF-QRY-6 check acceptance', () => {
  test('AC17 the answer at a response block: every field of the registry, without the bar fields', async () => {
    const reply = await w.get(url(1, 2), at(12))
    expect(reply.status).toBe(200)
    expect(reply.json).toEqual({
      block_height: '12',
      ecosystem_id: '1',
      corporation_id: '2',
      at: isoBlock(12),
      evaluated_height: '12',
      controller_corporation_id: '1',
      is_controller: false,
      version_in_force: 1,
      version_in_force_gfv_id: '10',
      active_since: iso(sec(2)),
      acceptance_deadline: null,
      accepted_version: 1,
      accepted_at: iso(sec(8)),
      accepted: true,
      in_grace: false,
      passes: true,
    })
    shape('CheckAcceptance', reply.json)
    expect(Object.hasOwn(reply.json, 'barred_in_ecosystem')).toBe(false)
    expect(Object.hasOwn(reply.json, 'may_act')).toBe(false)
  })

  test('AC16 a former version passes inside the grace of the activation and no longer after it', async () => {
    const stale = await check(1, 2, undefined, 16)
    expect(stale).toMatchObject({
      version_in_force: 2,
      version_in_force_gfv_id: '11',
      active_since: iso(sec(15)),
      acceptance_deadline: iso(DEADLINE_ECOSYSTEM),
      accepted_version: 1,
      accepted: false,
      in_grace: true,
      passes: true,
    })
    expect(verdict(await check(1, 2, undefined, 20))).toEqual(['20', false, true, true, 2])
    expect(verdict(await check(1, 2, undefined, 21))).toEqual(['21', false, false, false, 2])
    expect(verdict(await check(1, 2, undefined, 25))).toEqual(['25', true, false, true, 2])
  })

  test('AC16 the grace is judged at t: a time on the deadline is out although its block is before it', async () => {
    // the deadline is second 205; the last block at or before it is 20 (200.5)
    expect(verdict(await check(1, 2, iso(DEADLINE_ECOSYSTEM - 1_000_000_000n)))).toEqual(['20', false, true, true, 2])
    expect(verdict(await check(1, 2, iso(DEADLINE_ECOSYSTEM)))).toEqual(['20', false, false, false, 2])
    expect(verdict(await check(1, 3, iso(DEADLINE_ECOSYSTEM)))).toEqual(['20', true, false, true, 2])
  })

  test('AC16 step 3 an acceptance that does not exist yet at H is not counted', async () => {
    // t = second 160 selects block 15; corporation 3 accepts at 18
    const none = await check(1, 3, iso(sec(16)))
    expect(none).toMatchObject({
      evaluated_height: '15',
      accepted_version: null,
      accepted_at: null,
      accepted: false,
      in_grace: false,
      passes: false,
    })
    expect(verdict(await check(1, 2, iso(sec(16))))).toEqual(['15', false, true, true, 2])
  })

  test('AC16 step 1 the controller accepts nothing and passes', async () => {
    const controller = await check(1, 1)
    expect(controller).toMatchObject({
      controller_corporation_id: '1',
      is_controller: true,
      accepted_version: null,
      accepted_at: null,
      accepted: false,
      in_grace: false,
      passes: true,
    })
  })

  test('A6 without at the answer is the response block and at echoes its time with the fraction', async () => {
    for (const h of [12, 25, 41, 50]) {
      const body = await check(1, 2, undefined, h)
      expect([body.at, body.evaluated_height, body.block_height]).toEqual([isoBlock(h), String(h), String(h)])
    }
    expect((await check(1, 2)).evaluated_height).toBe('50')
  })

  test('A6 an explicit at is truncated to the second, echoed whole, and selects the last block at or before it', async () => {
    const whole = await check(1, 2, iso(sec(25)))
    expect([whole.at, whole.evaluated_height]).toEqual([iso(sec(25)), '24'])
    for (const fraction of ['.000Z', '.5Z', '.999Z', '.999999999Z']) {
      expect(await check(1, 2, iso(sec(25)).replace('Z', fraction))).toEqual(whole)
    }
    // the block time itself carries a fraction: truncated first, so the block before it answers
    const own = await check(1, 2, isoBlock(25), 25)
    expect([own.at, own.evaluated_height, own.block_height]).toEqual([iso(sec(25)), '24', '25'])
  })

  test('A6 a time in the gap between two segments is answered by the last block of the first', async () => {
    const gap = await check(1, 2, iso(sec(35)))
    expect([gap.evaluated_height, gap.at]).toEqual(['30', iso(sec(35))])
    const second = await check(1, 2, iso(sec(41)))
    expect(second.evaluated_height).toBe('30')
    expect((await check(1, 2, iso(sec(42)))).evaluated_height).toBe('41')
  })

  test('A6 AC17 404 before the first block, before the ecosystem or the corporation, and for unknown ones', async () => {
    expect((await w.get(url(1, 2, iso(sec(1))))).status).toBe(404)
    expect((await w.get(url(1, 2, iso(sec(2))))).status).toBe(404)
    expect((await w.get(url(1, 2, iso(sec(3))))).status).toBe(200)
    expect((await w.get(url(999, 2))).status).toBe(404)
    expect((await w.get(url(1, 999))).status).toBe(404)
    expect((await w.get(url(1, 2), at(1))).status).toBe(404)
  })

  test('A2 an ecosystem whose version in force has no row is 404', async () => {
    expect((await w.get(url(2, 3))).status).toBe(404)
    expect((await w.get(url(2, 2))).status).toBe(404)
  })

  test('AC15 at later than the response block is 400, up to its truncated time is 200', async () => {
    expect((await w.get(url(1, 2, iso(sec(25))), at(25))).status).toBe(200)
    expect((await w.get(url(1, 2, iso(sec(26))), at(25))).status).toBe(400)
    expect((await w.get(url(1, 2, iso(sec(500))), at(25))).status).toBe(400)
    expect((await w.get(url(1, 2, iso(blockTime(50) + 2_000_000_000n)))).status).toBe(400)
  })

  test('AC15 at is an RFC 3339 time in UTC', async () => {
    for (const v of [
      '2026-12-15T19:46:08+01:00',
      '2026-12-15',
      '2026-12-15T19:46:08',
      'abc',
      '1',
      '',
      '2026-13-45T19:46:08Z',
    ])
      expect({
        v,
        status: (await w.get(`${P}?ecosystem_id=1&corporation_id=2&at=${encodeURIComponent(v)}`)).status,
      }).toEqual({ v, status: 400 })
  })

  test('Q7 both ids are required and well formed; no other parameter', async () => {
    for (const q of [
      '',
      'ecosystem_id=1',
      'corporation_id=2',
      'ecosystem_id=x&corporation_id=2',
      'ecosystem_id=1&corporation_id=-1',
      'ecosystem_id=1&corporation_id=2&limit=1',
      'ecosystem_id=1&corporation_id=2&version=1',
    ])
      expect({ q, status: (await w.get(q === '' ? P : `${P}?${q}`)).status }).toEqual({ q, status: 400 })
  })

  test('AC19 the same pair answers differently as the response block moves back in history', async () => {
    const seen = new Set<string>()
    for (const h of [1, 7, 8, 14, 15, 20, 21, 25]) {
      const reply = await w.get(url(1, 2), at(h))
      seen.add(
        `${reply.status}:${reply.json.accepted_version ?? ''}:${reply.json.version_in_force ?? ''}:${reply.json.passes ?? ''}`
      )
    }
    expect([...seen].sort()).toEqual(
      ['200:1:1:true', '200:1:2:false', '200:1:2:true', '200:2:2:true', '404:::', '200::1:false'].sort()
    )
  })

  test('AC16 every pair at every second equals the core on the rows of the block the time selects', async () => {
    const times: bigint[] = []
    for (let s = 0; s <= 50; s++) times.push(sec(s))
    for (const t of times) {
      const selected = HEIGHTS.filter((h) => blockTime(h) <= t).pop()
      for (const c of [1, 2, 3]) {
        const reply = await w.get(url(1, c, iso(t)))
        const want = selected === undefined ? null : await checkAcceptance(w.t.store, w.t.db, 1, c, t, selected)
        if (want === null) {
          expect({ t: iso(t), c, status: reply.status }).toEqual({ t: iso(t), c, status: 404 })
          continue
        }
        expect(reply.status).toBe(200)
        expect(reply.json).toMatchObject({
          evaluated_height: String(selected),
          is_controller: want.isController,
          version_in_force: want.versionInForce,
          accepted_version: want.acceptedVersion,
          accepted: want.accepted,
          in_grace: want.inGrace,
          passes: want.passes,
        })
      }
    }
  })
})
