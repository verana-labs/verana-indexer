// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
import path from 'node:path'
import { afterAll, beforeAll, describe, expect, jest, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { slotKey, slotsPresent } from '../../../../src/modules/de/slots'
import { MSG_TYPE_NAMES, msgTypeUrls } from '../../../../src/modules/de/values'
import { M0_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type ApiFixture, openApiFixture } from '../harness'

jest.setTimeout(180000)

const FG = '/v5/delegation/fee-grants'
const FP = '/v5/delegation/fee-payments'
const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))

let fx: ApiFixture
let last: number

type Row = Record<string, any>

beforeAll(async () => {
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  last = Number((await fx.t.db('indexer_state').first('processed_height')).processed_height)
}, 180000)
afterAll(async () => {
  await fx?.close()
})

const at = (h: number): Record<string, string> => ({ 'at-block-height': String(h) })
const list = async (path_: string, query = '', h?: number): Promise<Row[]> => {
  const field = path_ === FG ? 'fee_grants' : 'fee_payments'
  const res = await fx.get(`${path_}?${[query, 'limit=1024'].filter(Boolean).join('&')}`, h ? at(h) : {})
  expect(res.status).toBe(200)
  return res.json[field]
}
const ids = (rows: Row[]) => rows.map((r) => r.id)

describe('DE-QRY-3 List Fee Grants', () => {
  test('Q1 answers { fee_grants, block_height }, newest first, each object with the registry fields', async () => {
    const res = await fx.get(`${FG}?limit=1024`)
    expect(res.status).toBe(200)
    expect(Object.keys(res.json).sort()).toEqual(['block_height', 'fee_grants'])
    expect(res.json.block_height).toBe(String(last))
    const rows: Row[] = res.json.fee_grants
    expect(rows.length).toBeGreaterThan(5)
    const nums = rows.map((r) => Number(r.id))
    expect(nums).toEqual([...nums].sort((a, b) => b - a))
    for (const r of rows) expectRegistryShape('FeeGrant', r, { milestone: 'M4', closed: true })
  })

  test('Q2 only live rows are listed unless include_deleted is true, and a deleted row reports no allowance', async () => {
    const live = await list(FG)
    const all = await list(FG, 'include_deleted=true')
    expect(all.length).toBeGreaterThan(live.length)
    expect(live.every((r) => r.deleted === false)).toBe(true)
    expect(ids(all).filter((id) => ids(live).includes(id))).toEqual(ids(live))
    for (const r of all.filter((x) => x.deleted)) {
      expect(r.allowance_present).toBe(false)
      expect(r.available_fee_spend).toBeNull()
      expect(r.allowance).toBeNull()
      expect(['REVOKED', 'REPLACED', 'GENESIS_REMOVED']).toContain(r.end_reason)
    }
  })

  test('Q3 kind decides the derived fields', async () => {
    for (const r of await list(FG, 'include_deleted=true')) {
      expect(r.vs_ids === undefined || Array.isArray(r.vs_ids)).toBe(true)
      if (r.kind === 'SPONSORSHIP') {
        expect(r.msg_types).toEqual([])
        expect(Array.isArray(r.allowed_msg_type_urls)).toBe(true)
        expect(r.sponsored_corporation_id).not.toBeNull()
      } else {
        expect(r.allowed_msg_type_urls).toBeNull()
        expect(r.sponsored_corporation_id).toBeNull()
      }
      if (r.kind !== 'VS_ACCOUNT') expect(r.vs_ids).toEqual([])
    }
  })

  test('Q4 granter is the policy address of the grantor and the grantee is lower case', async () => {
    const corporations = new Map(
      (await fx.t.db('corporation_v').whereNull('valid_to').select('entry_id', 'policy_address')).map(
        (r: Row) => [String(r.entry_id), String(r.policy_address).toLowerCase()] as const
      )
    )
    for (const r of await list(FG, 'include_deleted=true')) {
      expect(r.granter).toBe(corporations.get(r.grantor_corporation_id))
      expect(r.grantee).toBe(r.grantee.toLowerCase())
    }
  })

  test('Q5 allowance_present is the slot of the grantor policy and the grantee at the response block, false when deleted', async () => {
    for (const h of [last, Math.floor(last / 2), 109]) {
      const rows = await list(FG, 'include_deleted=true', h)
      const present = await slotsPresent(
        fx.t.db,
        rows.filter((r) => r.granter !== '').map((r) => ({ granter: r.granter, grantee: r.grantee })),
        h
      )
      for (const r of rows)
        expect({ id: r.id, h, p: r.allowance_present }).toEqual({
          id: r.id,
          h,
          p: !r.deleted && present.has(slotKey(r.granter, r.grantee)),
        })
    }
  })

  test('Q6 allowance_present and only_active filter the derived flags', async () => {
    const live = await list(FG)
    const yes = await list(FG, 'allowance_present=true')
    const no = await list(FG, 'allowance_present=false')
    expect(ids(yes)).toEqual(ids(live.filter((r) => r.allowance_present)))
    expect(ids(no)).toEqual(ids(live.filter((r) => !r.allowance_present)))
    const active = await list(FG, 'only_active=true')
    expect(ids(active)).toEqual(ids(live.filter((r) => !r.expired && r.allowance_present)))
    expect(ids(await list(FG, 'only_active=false'))).toEqual(ids(live))
    const deletedNo = await list(FG, 'allowance_present=false&include_deleted=true')
    expect(deletedNo.some((r) => r.deleted)).toBe(true)
  })

  test('Q7 kind, grantor_corporation_id and grantee filters, upper case grantee accepted', async () => {
    const all = await list(FG, 'include_deleted=true')
    for (const kind of ['DELEGATE', 'VS_ACCOUNT', 'SPONSORSHIP'])
      expect(ids(await list(FG, `kind=${kind}&include_deleted=true`))).toEqual(ids(all.filter((r) => r.kind === kind)))
    const sample = all[0]
    expect(ids(await list(FG, `grantor_corporation_id=${sample.grantor_corporation_id}&include_deleted=true`))).toEqual(
      ids(all.filter((r) => r.grantor_corporation_id === sample.grantor_corporation_id))
    )
    const byGrantee = ids(all.filter((r) => r.grantee === sample.grantee))
    expect(ids(await list(FG, `grantee=${sample.grantee}&include_deleted=true`))).toEqual(byGrantee)
    expect(ids(await list(FG, `grantee=${sample.grantee.toUpperCase()}&include_deleted=true`))).toEqual(byGrantee)
  })

  test('Q8 msg_type keeps grants whose msg_types contains it, a SPONSORSHIP grant when it allows every url of the type', async () => {
    const all = await list(FG, 'include_deleted=true')
    const named = [...new Set(all.flatMap((r) => r.msg_types as string[]))]
    expect(named.length).toBeGreaterThan(0)
    for (const name of named.slice(0, 3)) {
      const got = await list(FG, `msg_type=${name}&include_deleted=true`)
      for (const r of all.filter((x) => x.kind !== 'SPONSORSHIP'))
        expect(got.some((g) => g.id === r.id)).toBe(r.msg_types.includes(name))
    }
    const sponsorship = all.find((r) => r.kind === 'SPONSORSHIP' && r.allowed_msg_type_urls.length > 0)
    expect(sponsorship).toBeDefined()
    if (!sponsorship) return
    const allowed: string[] = sponsorship.allowed_msg_type_urls
    for (const name of MSG_TYPE_NAMES.slice(0, 12)) {
      const urls = msgTypeUrls(name)
      const matches = urls.length > 0 && urls.every((u) => allowed.includes(u))
      const got = await list(FG, `msg_type=${name}&include_deleted=true`)
      expect({ name, hit: got.some((g) => g.id === sponsorship.id) }).toEqual({ name, hit: matches })
    }
  })

  test('Q9 modified_after keeps the grants with an item strictly after the instant', async () => {
    const items = (await fx.t
      .db('activity_items')
      .where('entity_type', 'FEE_GRANT')
      .orderBy('id')
      .select('entity_key', 'time_ns', 'height')) as Row[]
    expect(items.length).toBeGreaterThan(3)
    const pick = items[Math.floor(items.length / 2)]
    const iso = (ns: string): string => {
      const n = BigInt(ns)
      const ms = Number(n / 1_000_000n)
      return `${new Date(ms).toISOString().slice(0, 19)}.${(n % 1_000_000_000n).toString().padStart(9, '0')}Z`
    }
    const all = await list(FG, 'include_deleted=true')
    for (const bump of [-1n, 0n]) {
      const t = BigInt(pick.time_ns) + bump
      const want = new Set(items.filter((i) => BigInt(i.time_ns) > t).map((i) => i.entity_key))
      const got = await list(FG, `modified_after=${encodeURIComponent(iso(t.toString()))}&include_deleted=true`)
      expect(ids(got)).toEqual(ids(all.filter((r) => want.has(`${r.grantor_corporation_id}/${r.grantee}`))))
    }
  })

  test('Q10 the response block decides: a grant ended later shows as live, one created later is absent', async () => {
    const all = await list(FG, 'include_deleted=true')
    const replaced = all.find((r) => r.deleted)
    expect(replaced).toBeDefined()
    const h = Number(replaced?.deleted_height)
    const before = await list(FG, 'include_deleted=true', h - 1)
    expect(before.find((r) => r.id === replaced?.id)?.deleted).toBe(false)
    expect(before.some((r) => Number(r.granted_height) >= h)).toBe(false)
    expect((await list(FG, 'include_deleted=true', h)).find((r) => r.id === replaced?.id)?.deleted).toBe(true)
  })

  test('Q11 a node that is not configured leaves allowance and available_fee_spend null, with HTTP 200', async () => {
    for (const r of await list(FG)) {
      expect(r.allowance).toBeNull()
      expect(r.available_fee_spend).toBeNull()
    }
  })

  test.each([
    'kind=OTHER',
    'kind=delegate',
    'msg_type=MSG_TYPE_NOT_A_TYPE',
    'grantee=abc',
    'grantee=cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq',
    'grantor_corporation_id=abc',
    'vs_id=-1',
    'allowance_present=maybe',
    'only_active=2',
    'include_deleted=yes',
    'modified_after=yesterday',
    'unknown=1',
  ])('Q12 400 for %s', async (q) => {
    expect((await fx.get(`${FG}?${q}`)).status).toBe(400)
  })
})

describe('DE-QRY-7 List Fee Payments', () => {
  test('Q20 the rows are the fee_payment table up to the response block, newest first, with the registry fields', async () => {
    const rows = await list(FP)
    const table = (await fx.t.db('fee_payment').where('height', '<=', String(last)).orderBy('id', 'desc')) as Row[]
    expect(rows.length).toBeGreaterThan(0)
    expect(ids(rows)).toEqual(table.map((r) => String(r.id)).slice(0, rows.length))
    for (const r of rows) expectRegistryShape('FeePayment', r, { milestone: 'M4', closed: true })
    const row = rows[0]
    const src = table[0]
    expect(row).toMatchObject({
      height: String(src.height),
      fee_payer: src.fee_payer,
      fee_granter: src.fee_granter,
      grantee: src.grantee,
      sponsor_paid: src.sponsor_paid,
      failed: src.failed,
    })
  })

  test('Q21 every row names a fee granter, and tx_hash is upper case', async () => {
    for (const r of await list(FP)) {
      expect(r.fee_granter).not.toBe('')
      expect(r.tx_hash).toBe(r.tx_hash.toUpperCase())
      expect(r.fee).toEqual(expect.any(Array))
    }
  })

  test('Q22 fee_payer, grantee and corporation filters keep the matching rows', async () => {
    const all = await list(FP)
    const sample = all[Math.floor(all.length / 2)]
    expect(ids(await list(FP, `fee_payer=${sample.fee_payer.toUpperCase()}`))).toEqual(
      ids(all.filter((r) => r.fee_payer === sample.fee_payer))
    )
    expect(ids(await list(FP, `grantee=${sample.grantee}`))).toEqual(
      ids(all.filter((r) => r.grantee === sample.grantee))
    )
    for (const f of ['payer_corporation_id', 'granter_corporation_id', 'sponsor_corporation_id']) {
      const value = all.find((r) => r[f] !== null)?.[f]
      if (value === undefined) continue
      expect(ids(await list(FP, `${f}=${value}`))).toEqual(ids(all.filter((r) => r[f] === value)))
    }
  })

  test('Q23 min_time is inclusive and max_time exclusive on the block time', async () => {
    const all = await list(FP)
    const times = [...new Set(all.map((r) => r.time as string))].sort()
    expect(times.length).toBeGreaterThan(2)
    const mid = times[Math.floor(times.length / 2)]
    expect(ids(await list(FP, `min_time=${encodeURIComponent(mid)}`))).toEqual(ids(all.filter((r) => r.time >= mid)))
    expect(ids(await list(FP, `max_time=${encodeURIComponent(mid)}`))).toEqual(ids(all.filter((r) => r.time < mid)))
    expect(ids(await list(FP, `min_time=${encodeURIComponent(mid)}&max_time=${encodeURIComponent(mid)}`))).toEqual([])
  })

  test('Q24 At-Block-Height keeps the rows of the blocks at or before it', async () => {
    const all = await list(FP)
    const h = Number(all[Math.floor(all.length / 2)].height)
    expect(ids(await list(FP, '', h))).toEqual(ids(all.filter((r) => Number(r.height) <= h)))
  })

  test('Q25 a failed transaction keeps its row with failed true', async () => {
    const failed = (await fx.t.db('fee_payment').where('failed', true).first()) as Row | undefined
    if (!failed) return
    expect((await list(FP)).find((r) => r.id === String(failed.id))?.failed).toBe(true)
  })

  test.each([
    'fee_payer=abc',
    'grantee=abc',
    'payer_corporation_id=x',
    'min_time=1',
    'max_time=yesterday',
    'limit=0',
  ])('Q26 400 for %s', async (q) => {
    expect((await fx.get(`${FP}?${q}`)).status).toBe(400)
  })
})

describe('VerifiableService fee_allowance', () => {
  test('Q30 the live VS_ACCOUNT grant of the corporation and vs_account, null with no vs_account or no live grant', async () => {
    const res = await fx.get('/v5/verifiable-service/list?limit=1024')
    expect(res.status).toBe(200)
    const services: Row[] = res.json.verifiable_services
    const grants = await list(FG, 'kind=VS_ACCOUNT')
    let withGrant = 0
    for (const v of services) {
      expect(Object.hasOwn(v, 'fee_allowance')).toBe(true)
      const grant = grants.find(
        (g) => g.grantor_corporation_id === v.corporation_id && g.grantee === v.vs_account.toLowerCase()
      )
      if (v.vs_account === '' || !grant) {
        expect(v.fee_allowance).toBeNull()
        continue
      }
      withGrant++
      expect(v.fee_allowance).toEqual(grant)
    }
    expect(withGrant).toBeGreaterThan(0)
  })
})
