import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { withoutM6 } from '../../../helper/m5a1_fields'
import { expectRegistryShape, type ShapeOptions } from '../../../helper/registry_shape'
import { holdersAt, nsOf, type OracleRow, readVsOracle, type VsOracle } from '../../../helper/vs_oracle'
import type { ApiFixture } from '../harness'
import { openVsFixture } from './fixture'

// the fee allowance of a VS account is served from M4 on
const SHAPE: ShapeOptions = { milestone: 'M5a1', optional: ['fee_allowance'] }

const fixtures = path.join(__dirname, '..', '..', '..', 'fixtures', 'v5')
const files = ['seg1-cut.jsonl.gz', 'seg1-gap.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(fixtures, f))

jest.setTimeout(120000)

const SVC = '/v5/verifiable-service'
const asAt = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })

let fx: ApiFixture
let oracle: VsOracle

beforeAll(async () => {
  oracle = await readVsOracle(files)
  fx = await openVsFixture()
}, 180000)
afterAll(async () => {
  await fx?.close()
})

// the rotation the recording holds: entry 16 at block 114 with a 60 s window
const rotated = (): OracleRow => {
  const row = oracle.rows.find((r) => r.vsId === 16 && r.replacedHeight !== null)
  if (!row) throw new Error('the recording has no rotation of entry 16')
  return row
}
// last block of the recording inside the window of a row, and the first one past it
const windowEdges = (row: OracleRow): { last: number; past: number } => {
  const until = row.transitionUntil as bigint
  const heights = [...oracle.blockTimes.keys()].sort((a, b) => a - b).filter((h) => h >= (row.replacedHeight as number))
  const inside = heights.filter((h) => (oracle.blockTimes.get(h) as bigint) < until)
  const last = inside[inside.length - 1]
  return { last, past: heights[heights.indexOf(last) + 1] }
}

const currentVid = (id: number): string => {
  const open = oracle.rows.filter((r) => r.vsId === id && r.replacedHeight === null)
  return open[open.length - 1].vid
}

describe('VS-QRY-1 get by id', () => {
  test('every entry at the tip matches the recording', async () => {
    expect(oracle.entries.size).toBeGreaterThan(140)
    for (const [id, e] of oracle.entries) {
      const reply = await fx.get(`${SVC}/get/${id}`)
      expect(reply.status).toBe(200)
      const s = reply.json.verifiable_service
      expect({ id: s.id, corporation_id: s.corporation_id, vid: s.vid, vs_account: s.vs_account }).toEqual({
        id: String(id),
        corporation_id: String(e.corporationId),
        vid: currentVid(id),
        vs_account: e.vsAccount,
      })
      expectRegistryShape('VerifiableService', withoutM6('VerifiableService', s), SHAPE)
    }
  })

  test('the entry rotated at block 114 shows the old vid before and the new one from the block on', async () => {
    const row = rotated()
    const before = (await fx.get(`${SVC}/get/16`, asAt((row.replacedHeight as number) - 1))).json.verifiable_service
    const after = (await fx.get(`${SVC}/get/16`, asAt(row.replacedHeight as number))).json.verifiable_service
    expect(before.vid).toBe(row.vid)
    expect(before.former_vids).toEqual([])
    expect(after.vid).toBe(currentVid(16))
    expect(after.former_vids).toHaveLength(1)
    expect(after.former_vids[0]).toMatchObject({ vid: row.vid, acquired_height: String(row.acquiredHeight) })
    expect(after.modified > before.modified).toBe(true)
  })

  test('an entry does not exist before its block; the former vid ends with its window', async () => {
    expect((await fx.get(`${SVC}/get/16`, asAt(100))).status).toBe(404)
    const { last, past } = windowEdges(rotated())
    expect((await fx.get(`${SVC}/get/16`, asAt(last))).json.verifiable_service.former_vids).toHaveLength(1)
    expect((await fx.get(`${SVC}/get/16`, asAt(past))).json.verifiable_service.former_vids).toEqual([])
  })

  test('the creation fee of a registration is a uvna coin, a genesis entry has none', async () => {
    expect((await fx.get(`${SVC}/get/16`)).json.verifiable_service.creation_fee).toEqual({
      denom: 'uvna',
      amount: '5000000',
    })
    expect((await fx.get(`${SVC}/get/1`)).json.verifiable_service.creation_fee).toBeNull()
  })

  test('unknown and malformed ids', async () => {
    expect((await fx.get(`${SVC}/get/99999`)).status).toBe(404)
    expect((await fx.get(`${SVC}/get/abc`)).status).toBe(400)
    expect((await fx.get(`${SVC}/get/16?trust_data=true`)).status).toBe(400)
  })
})

describe('VS-QRY-1 get by vid, current and former holders', () => {
  test('every identifier at the tip has the holders of the recording', async () => {
    const tip = oracle.tip
    for (const vid of new Set(oracle.rows.map((r) => r.vid))) {
      const want = holdersAt(oracle, vid, tip)
      const reply = await fx.get(`${SVC}/get?vid=${encodeURIComponent(vid)}`)
      if (!want.current && want.former.length === 0) {
        expect(reply.status).toBe(404)
        continue
      }
      expect(reply.status).toBe(200)
      expect(reply.json.verifiable_service?.id ?? null).toBe(want.current ? String(want.current.vsId) : null)
      expect(reply.json.former_holders.map((h: { vs_id: string }) => h.vs_id)).toEqual(
        want.former.map((r) => String(r.vsId))
      )
    }
  })

  test('around the rotation: current, former inside the window, nothing after it', async () => {
    const row = rotated()
    const url = `${SVC}/get?vid=${encodeURIComponent(row.vid)}`
    const { last, past } = windowEdges(row)
    const rotation = row.replacedHeight as number
    const heights = [row.acquiredHeight, rotation - 1, rotation, last, past, oracle.tip]
    for (const h of heights) {
      const want = holdersAt(oracle, row.vid, h)
      const reply = await fx.get(url, asAt(h))
      const body = reply.json
      if (!want.current && want.former.length === 0) {
        expect(reply.status).toBe(404)
        continue
      }
      expect(reply.status).toBe(200)
      expect(body.verifiable_service?.id ?? null).toBe(want.current ? '16' : null)
      expect(body.former_holders.length).toBe(want.former.length)
      for (const holder of body.former_holders) {
        expect(holder).toMatchObject({
          vs_id: '16',
          vid: row.vid,
          current_vid: currentVid(16),
          match: 'FORMER',
          replaced_height: String(rotation),
        })
        expectRegistryShape('VidMatch', holder, { milestone: 'M2' })
      }
    }
    // the window follows block time: the last block inside it is before the end, the next one at or after it
    const until = row.transitionUntil as bigint
    expect((oracle.blockTimes.get(last) as bigint) < until).toBe(true)
    expect((oracle.blockTimes.get(past) as bigint) >= until).toBe(true)
    expect(nsOf('2026-12-15T19:33:19Z')).toBe(until)
  })

  test('the vid parameter is required and takes nothing else but what the route lists', async () => {
    expect((await fx.get(`${SVC}/get`)).status).toBe(400)
    expect((await fx.get(`${SVC}/get?vid=did:x&trust_sections=true`)).status).toBe(400)
    expect((await fx.get(`${SVC}/get?vid=did:example:nobody-has-this`)).status).toBe(404)
  })
})

describe('VS-QRY-5 identifier history', () => {
  test('the rows of an entry follow the recording, in acquisition order', async () => {
    const rowsOf = (id: number) => oracle.rows.filter((r) => r.vsId === id)
    for (const id of [1, 16, 98, 145]) {
      const reply = await fx.get(`${SVC}/identifier-history?vs_id=${id}`)
      expect(reply.status).toBe(200)
      const want = rowsOf(id)
      expect(reply.json.rows.map((r: { vid: string }) => r.vid)).toEqual(want.map((r) => r.vid))
      for (const [i, r] of reply.json.rows.entries()) {
        expect(r.current).toBe(want[i].replacedHeight === null)
        expect(r.acquired_height).toBe(String(want[i].acquiredHeight))
        expect(r.replaced_height).toBe(want[i].replacedHeight === null ? null : String(want[i].replacedHeight))
        expectRegistryShape('IdentifierHistoryRow', r, { milestone: 'M2' })
      }
    }
  })

  test('window_open follows the block time, and a block before the rotation shows the row unreplaced', async () => {
    const row = rotated()
    const { last, past } = windowEdges(row)
    const at = async (h: number) =>
      (await fx.get(`${SVC}/identifier-history?vs_id=16`, asAt(h))).json.rows as {
        vid: string
        current: boolean
        window_open: boolean
        replaced_at: string | null
        transition_until: string | null
      }[]
    const inside = (await at(last)).find((r) => r.vid === row.vid)
    expect(inside).toMatchObject({ current: false, window_open: true })
    const after = (await at(past)).find((r) => r.vid === row.vid)
    expect(after).toMatchObject({ current: false, window_open: false })
    const before = (await at((row.replacedHeight as number) - 1)).find((r) => r.vid === row.vid)
    expect(before).toMatchObject({ current: true, window_open: false, replaced_at: null, transition_until: null })
    expect((await at((row.replacedHeight as number) - 1)).length).toBe(1)
  })

  test('a row closed with no window serves a null transition_until, is not open and is no former holder', async () => {
    const vid = 'did:example:closed-at-genesis'
    const height = oracle.tip
    await fx.t.db('vid_history').insert({
      vs_id: '16',
      vid,
      acquired_at: '1',
      acquired_height: '1',
      replaced_at: '5',
      replaced_height: '5',
    })
    try {
      const rows = (await fx.get(`${SVC}/identifier-history?vs_id=16`, asAt(height))).json.rows as {
        vid: string
        current: boolean
        window_open: boolean
        replaced_height: string | null
        transition_until: string | null
      }[]
      expect(rows.find((r) => r.vid === vid)).toMatchObject({
        current: false,
        window_open: false,
        replaced_height: '5',
        transition_until: null,
      })
      expect((await fx.get(`${SVC}/get?vid=${encodeURIComponent(vid)}`, asAt(height))).status).toBe(404)
    } finally {
      await fx.t.db('vid_history').where({ vid }).del()
    }
  })

  test('by vid, one of vid and vs_id', async () => {
    const row = rotated()
    const reply = await fx.get(`${SVC}/identifier-history?vid=${encodeURIComponent(row.vid)}`)
    expect(reply.status).toBe(200)
    expect(reply.json.rows.every((r: { vid: string }) => r.vid === row.vid)).toBe(true)
    expect((await fx.get(`${SVC}/identifier-history`)).status).toBe(400)
    expect((await fx.get(`${SVC}/identifier-history?vid=a&vs_id=1`)).status).toBe(400)
    expect((await fx.get(`${SVC}/identifier-history?vs_id=99999`)).status).toBe(404)
  })

  test('a vs_id above int64 matches no row', async () => {
    expect((await fx.get(`${SVC}/identifier-history?vs_id=18446744073709551615`)).status).toBe(404)
  })

  test('a vs_id past 2^53 is not rounded to a neighbour', async () => {
    const vid = 'did:example:past-2-53'
    await fx.t.db('vid_history').insert({ vs_id: '9007199254740992', vid, acquired_at: '1', acquired_height: '1' })
    try {
      expect((await fx.get(`${SVC}/identifier-history?vs_id=9007199254740993`)).status).toBe(404)
    } finally {
      await fx.t.db('vid_history').where({ vid }).del()
    }
  })
})

describe('VS-QRY-2 list', () => {
  const ids = (reply: { json: { verifiable_services: { id: string }[] } }): number[] =>
    reply.json.verifiable_services.map((s) => Number(s.id))

  test('default order is -id; pages by max_id cover every entry once', async () => {
    const seen: number[] = []
    let max: number | undefined
    for (;;) {
      const reply = await fx.get(`${SVC}/list?limit=40${max === undefined ? '' : `&max_id=${max}`}`)
      expect(reply.status).toBe(200)
      const page = ids(reply)
      if (page.length === 0) break
      seen.push(...page)
      max = page[page.length - 1]
    }
    expect(seen).toEqual([...oracle.entries.keys()].sort((a, b) => b - a))
  })

  test('corporation_id and vs_account filters', async () => {
    const corp = 13
    const want = [...oracle.entries.values()].filter((e) => e.corporationId === corp).map((e) => e.id)
    expect(ids(await fx.get(`${SVC}/list?corporation_id=${corp}&sort=id&limit=1024`))).toEqual(
      want.sort((a, b) => a - b)
    )
    const account = oracle.entries.get(18)?.vsAccount as string
    const byAccount = [...oracle.entries.values()].filter((e) => e.vsAccount === account).map((e) => e.id)
    expect(ids(await fx.get(`${SVC}/list?vs_account=${account}&sort=id&limit=1024`))).toEqual(
      byAccount.sort((a, b) => a - b)
    )
  })

  test('vid, include_former and vid_prefix', async () => {
    const row = rotated()
    const vid = encodeURIComponent(row.vid)
    expect(ids(await fx.get(`${SVC}/list?vid=${vid}`))).toEqual([])
    const { last, past } = windowEdges(row)
    expect(ids(await fx.get(`${SVC}/list?vid=${vid}&include_former=true`, asAt(last)))).toEqual([16])
    expect(ids(await fx.get(`${SVC}/list?vid=${vid}&include_former=true`, asAt(past)))).toEqual([])
    expect(ids(await fx.get(`${SVC}/list?vid=${encodeURIComponent(currentVid(16))}`))).toEqual([16])
    expect((await fx.get(`${SVC}/list?include_former=true`)).status).toBe(400)
    const prefix = 'did:example:corp-a-'
    const want = [...oracle.entries.keys()].filter((id) => currentVid(id).startsWith(prefix)).sort((a, b) => b - a)
    expect(want.length).toBeGreaterThan(0)
    expect(ids(await fx.get(`${SVC}/list?vid_prefix=${prefix}&limit=1024`))).toEqual(want)
    expect(ids(await fx.get(`${SVC}/list?vid_prefix=${encodeURIComponent('did:%')}`))).toEqual([])
  })

  test('msg_type is one of the enum names', async () => {
    const reply = await fx.get(`${SVC}/list?msg_type=MSG_TYPE_STORE_DIGEST&limit=1024`)
    expect(reply.status).toBe(200)
    expect(reply.json.verifiable_services.length).toBeGreaterThan(0)
    for (const s of reply.json.verifiable_services) expect(s.msg_types).toContain('MSG_TYPE_STORE_DIGEST')
    expect((await fx.get(`${SVC}/list?msg_type=STORE_DIGEST`)).status).toBe(400)
  })

  test('modified_after keeps the entries modified after the time', async () => {
    const all = (await fx.get(`${SVC}/list?limit=1024`)).json.verifiable_services as { id: string; modified: string }[]
    const cut = all.map((s) => s.modified).sort()[Math.floor(all.length / 2)]
    const reply = await fx.get(`${SVC}/list?limit=1024&modified_after=${encodeURIComponent(cut)}`)
    const want = all.filter((s) => s.modified > cut).map((s) => s.id)
    expect(reply.json.verifiable_services.map((s: { id: string }) => s.id)).toEqual(want)
    expect(want.length).toBeGreaterThan(0)
    expect(want.length).toBeLessThan(all.length)
  })

  test('modified_after past the largest stored time is an empty list, not an error', async () => {
    const reply = await fx.get(`${SVC}/list?modified_after=2999-01-01T00:00:00Z`)
    expect({ status: reply.status, list: reply.json.verifiable_services }).toEqual({ status: 200, list: [] })
  })

  test('modified_after before the smallest stored time lists every entry, not an error', async () => {
    const all = (await fx.get(`${SVC}/list?limit=1024`)).json.verifiable_services as { id: string }[]
    const reply = await fx.get(`${SVC}/list?limit=1024&modified_after=0001-01-01T00:00:00Z`)
    expect({ status: reply.status, ids: reply.json.verifiable_services.map((s: { id: string }) => s.id) }).toEqual({
      status: 200,
      ids: all.map((s) => s.id),
    })
  })

  test('the trust parameters are served and their bad values refused', async () => {
    expect((await fx.get(`${SVC}/list?trusted=true`)).status).toBe(200)
    expect((await fx.get(`${SVC}/list?trust_data=summary`)).status).toBe(200)
    for (const q of ['q=a', 'trust_data=true', 'trusted=1']) expect((await fx.get(`${SVC}/list?${q}`)).status).toBe(400)
  })

  test('objects at a past block are the ones of that block', async () => {
    const page = (await fx.get(`${SVC}/list?limit=1024`, asAt(114))).json
    expect(page.block_height).toBe('114')
    const got = page.verifiable_services.map((s: { id: string }) => Number(s.id)).sort((a: number, b: number) => a - b)
    const want = [...oracle.entries.values()].filter((e) => e.createdHeight <= 114).map((e) => e.id)
    expect(got).toEqual(want.sort((a, b) => a - b))
    expectRegistryShape('VerifiableService', withoutM6('VerifiableService', page.verifiable_services[0]), SHAPE)
  })
})

describe('VS-QRY-3 history', () => {
  test('the items of an entry in id order; the rotation changes vid and modified, with the previous value', async () => {
    const reply = await fx.get(`${SVC}/history/16?sort=id&limit=1024`)
    expect(reply.status).toBe(200)
    expect(reply.json.entity_type).toBe('VERIFIABLE_SERVICE')
    expect(reply.json.entity_key).toBe('16')
    const items = reply.json.activity as {
      event: { type: string }
      height: string
      changes: Record<string, unknown>
      previous: Record<string, unknown>
    }[]
    expect(items.map((i) => i.event.type)).toEqual([
      'set_vs_account_authorization',
      'register_verifiable_service',
      'set_vs_account_authorization',
      'update_verifiable_service',
      'revoke_vs_account_authorization',
      'update_verifiable_service',
      'rotate_verifiable_identifier',
    ])
    const rotate = items[6]
    // a rotation keeps the former vid in reserve (L1473)
    expect(Object.keys(rotate.changes).sort()).toEqual(['modified', 'reserved_vid', 'vid'])
    expect(rotate.changes.reserved_vid).toBe(rotated().vid)
    expect(rotate.changes.vid).toBe(currentVid(16))
    expect(rotate.previous.vid).toBe(rotated().vid)
    expect(rotate.height).toBe(String(rotated().replacedHeight))
    for (const i of items) expectRegistryShape('ActivityItem', i, { milestone: 'M2' })
  })

  test('before its first item the entry is unknown; at a past block later items are left out', async () => {
    expect((await fx.get(`${SVC}/history/16`, asAt(100))).status).toBe(404)
    const reply = await fx.get(`${SVC}/history/16?sort=id`, asAt(109))
    expect(reply.json.activity).toHaveLength(4)
  })
})

describe('VS-QRY-1 reserved_vid', () => {
  test('get by vid does not find an entry by the identifier it reserves', async () => {
    const vid = 'did:example:reserved-only'
    await fx.t.db('verifiable_service_v').where('entry_id', 16).update({ reserved_vid: vid })
    expect((await fx.get(`${SVC}/get?vid=${vid}`)).status).toBe(404)
  })
})
