import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M5B_DIR, M6_DIR } from '../../../helper/recordings'
import { expectRegistryShape } from '../../../helper/registry_shape'
import { type StatsRowText, statsRows } from '../../../helper/stats_fixture'
import { type ApiFixture, openApiFixture } from '../harness'

const M7 = { milestone: 'M7', closed: true } as const
const METRICS = [
  'accreditations',
  'participations',
  'tu',
  'fiat_value',
  'corporations',
  'verifiable_services',
  'active_ecosystems',
  'archived_ecosystems',
  'active_schemas',
  'archived_schemas',
  'issued',
  'verified',
  'ecosystem_slash_events',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
  'network_slash_events',
  'network_slashed_tu',
  'network_repaid_tu',
]
const DECIMAL = new Set([
  'tu',
  'fiat_value',
  'ecosystem_slashed_tu',
  'ecosystem_repaid_tu',
  'network_slashed_tu',
  'network_repaid_tu',
])
const ROLES = ['ecosystem', 'issuer_grantor', 'issuer', 'verifier_grantor', 'verifier', 'holder']
const HOUR = BigInt(3_600_000_000_000)
const KEY_METRICS = ['tu', 'ecosystem_slash_events', 'ecosystem_slashed_tu', 'ecosystem_repaid_tu']

const DATASETS = [
  ['m6', M6_DIR],
  ['m5b', M5B_DIR],
] as const

for (const [dataset, dir] of DATASETS) {
  describe(dataset, () => {
    let fx: ApiFixture
    let rows: StatsRowText[]
    let last: number
    let first: number

    beforeAll(async () => {
      fx = await openApiFixture({
        routes: await loadRoutes(),
        registry: await loadRegistry(),
        files: ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => `${dir}/${f}`),
      })
      rows = await statsRows(fx.t.db)
      const state = await fx.t.db('indexer_state').where('id', 1).first()
      last = Number(state.processed_height)
      first = Number((await fx.t.db('segments').min('initial_height as h').first())?.h)
    }, 600000)
    afterAll(async () => {
      await fx.close()
    })

    const at = (h: number) => ({ 'At-Block-Height': String(h) })
    const iso = (ns: bigint, sub = false): string => {
      const base = new Date(Number(ns / BigInt(1_000_000))).toISOString()
      const frac = ns % BigInt(1_000_000_000)
      return sub && frac !== BigInt(0)
        ? `${base.slice(0, 19)}.${frac
            .toString()
            .padStart(9, '0')
            .replace(/(000)+$/, '')}Z`
        : `${base.slice(0, 19)}Z`
    }
    const dec = (v: bigint): string => {
      const digits = (v < BigInt(0) ? -v : v).toString().padStart(19, '0')
      return `${v < BigInt(0) ? '-' : ''}${digits.slice(0, -18)}.${digits.slice(-18)}`
    }
    const value = (m: string, v: string): number | string => (DECIMAL.has(m) ? dec(BigInt(v)) : Number(v))
    const spread = <T>(xs: T[], n: number): T[] =>
      xs.length <= n
        ? xs
        : Array.from(new Set(Array.from({ length: n }, (_, i) => xs[Math.floor((i * (xs.length - 1)) / (n - 1))])))

    function entryOf(r: StatsRowText): Record<string, unknown> {
      const out: Record<string, unknown> = {
        id: r.id,
        granularity: r.granularity,
        timestamp: iso(BigInt(r.bucket_ns)),
        entity_type: r.entity_type,
        entity_id: r.entity_type === 'GLOBAL' ? null : r.entity_id,
      }
      for (const m of METRICS) {
        out[`cumulative_${m}`] = value(m, r[`c_${m}`] as string)
        out[`delta_${m}`] = value(m, r[`d_${m}`] as string)
      }
      return out
    }
    const keyQuery = (r: StatsRowText): string =>
      `granularity=${r.granularity}&timestamp=${encodeURIComponent(iso(BigInt(r.bucket_ns)))}&entity_type=${r.entity_type}${
        r.entity_type === 'GLOBAL' ? '' : `&entity_id=${r.entity_id}`
      }`
    const kindOf = (r: StatsRowText): string => r.entity_type
    const sample = (n: number): StatsRowText[] => {
      const kinds = [...new Set(rows.map(kindOf))]
      return kinds.flatMap((k) =>
        spread(
          rows.filter((r) => kindOf(r) === k),
          n
        )
      )
    }

    // The metric log as of a height, read straight from the table
    async function logValue(kind: string, id: string, metric: string, h: number): Promise<bigint> {
      const row = await fx.t
        .db('entity_metric_changes')
        .where({ kind, id, metric })
        .where('height', '<=', h)
        .orderBy('height', 'desc')
        .first(fx.t.db.raw('value::text AS value'))
      return row ? BigInt(row.value) : BigInt(0)
    }

    describe('Get Stats', () => {
      test('the replay left rows of every scope', () => {
        expect(new Set(rows.map(kindOf)).size).toBeGreaterThanOrEqual(5)
      })

      test('by id and by natural key give the stored row, with counters as numbers and decimals as 18-digit strings', async () => {
        for (const r of sample(12)) {
          const byId = await fx.get(`/v5/stats/get?id=${r.id}`)
          expect(byId.status).toBe(200)
          expect(byId.json.block_height).toBe(String(last))
          expect(byId.json.stats).toEqual(entryOf(r))
          expectRegistryShape('StatsEntry', byId.json.stats, M7)
          const byKey = await fx.get(`/v5/stats/get?${keyQuery(r)}`)
          expect(byKey.json).toEqual(byId.json)
        }
      })

      test('a past block shows the bucket as of that block, and the id does not change', async () => {
        const hourRows = rows.filter((r) => r.entity_type === 'GLOBAL' && r.granularity === 'HOUR')
        const wide = hourRows.filter((r) => Number(r.last_change_height) - Number(r.first_height) >= 2)
        expect(wide.length).toBeGreaterThan(0)
        for (const r of wide) {
          const h = Math.floor((Number(r.first_height) + Number(r.last_change_height)) / 2)
          const res = await fx.get(`/v5/stats/get?id=${r.id}`, at(h))
          expect(res.status).toBe(200)
          expect(res.json.block_height).toBe(String(h))
          expect(res.json.stats.id).toBe(r.id)
          const earlier = rows
            .filter(
              (p) => p.granularity === 'HOUR' && p.entity_type === 'GLOBAL' && BigInt(p.bucket_ns) < BigInt(r.bucket_ns)
            )
            .sort((a, b) => Number(BigInt(b.bucket_ns) - BigInt(a.bucket_ns)))[0]
          for (const m of METRICS.filter((x) => x !== 'fiat_value')) {
            const cumulative = await logValue('GLOBAL', '0', m, h)
            expect(res.json.stats[`cumulative_${m}`]).toEqual(value(m, cumulative.toString()))
            const before = earlier ? BigInt(earlier[`c_${m}`] as string) : BigInt(0)
            expect(res.json.stats[`delta_${m}`]).toEqual(value(m, (cumulative - before).toString()))
          }
        }
      })

      test('row ids are unique and follow the order of creation: block, granularity, entity type, entity id', async () => {
        const kinds = ['GLOBAL', 'ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'ACCREDITATION', 'CORPORATION', 'VERIFIABLE_SERVICE']
        const grans = ['HOUR', 'DAY', 'MONTH']
        const order = [...rows].sort(
          (a, b) =>
            Number(a.first_height) - Number(b.first_height) ||
            grans.indexOf(a.granularity) - grans.indexOf(b.granularity) ||
            kinds.indexOf(a.entity_type) - kinds.indexOf(b.entity_type) ||
            Number(a.entity_id) - Number(b.entity_id)
        )
        for (let i = 1; i < order.length; i++) expect(Number(order[i].id)).toBeGreaterThan(Number(order[i - 1].id))
      })

      test('a row does not exist before its first change', async () => {
        const r = rows.find((x) => Number(x.first_height) > first) as StatsRowText
        expect((await fx.get(`/v5/stats/get?id=${r.id}`, at(Number(r.first_height) - 1))).status).toBe(404)
        expect((await fx.get(`/v5/stats/get?id=${r.id}`, at(Number(r.first_height)))).status).toBe(200)
        expect((await fx.get(`/v5/stats/get?${keyQuery(r)}`, at(Number(r.first_height) - 1))).status).toBe(404)
      })

      test('404 for an unknown id, an unaligned time and an entity that has no row; the zero fraction is the same key', async () => {
        const r = rows.find((x) => x.entity_type === 'GLOBAL' && x.granularity === 'HOUR') as StatsRowText
        const t = BigInt(r.bucket_ns)
        const q = (ts: string, g = 'HOUR') => `granularity=${g}&timestamp=${encodeURIComponent(ts)}&entity_type=GLOBAL`
        expect((await fx.get('/v5/stats/get?id=99999999')).status).toBe(404)
        expect((await fx.get(`/v5/stats/get?${q(iso(t + HOUR / BigInt(2)))}`)).status).toBe(404)
        const day = t - (t % (HOUR * BigInt(24)))
        expect((await fx.get(`/v5/stats/get?${q(iso(day + HOUR), 'DAY')}`)).status).toBe(404)
        expect((await fx.get(`/v5/stats/get?${q(iso(t - HOUR * BigInt(900)))}`)).status).toBe(404)
        expect(
          (
            await fx.get(
              `/v5/stats/get?granularity=HOUR&timestamp=${encodeURIComponent(iso(t))}&entity_type=ECOSYSTEM&entity_id=999999`
            )
          ).status
        ).toBe(404)
        expect((await fx.get('/v5/stats/get?id=18446744073709551615')).status).toBe(404)
        const zero = await fx.get(`/v5/stats/get?${q(iso(t).replace('Z', '.000Z'))}`)
        expect(zero.json.stats).toEqual(entryOf(r))
      })

      test('400 for a missing key, a mixed id and key, a contradiction and malformed values', async () => {
        const r = rows.find((x) => x.entity_type === 'GLOBAL' && x.granularity === 'HOUR') as StatsRowText
        const ts = encodeURIComponent(iso(BigInt(r.bucket_ns)))
        for (const q of [
          '',
          'granularity=HOUR',
          `granularity=HOUR&timestamp=${ts}`,
          `granularity=HOUR&timestamp=${ts}&entity_type=ECOSYSTEM`,
          `granularity=HOUR&timestamp=${ts}&entity_type=GLOBAL&entity_id=1`,
          `id=${r.id}&granularity=HOUR`,
          `id=${r.id}&entity_type=GLOBAL`,
          `granularity=hour&timestamp=${ts}&entity_type=GLOBAL`,
          `granularity=HOUR&timestamp=${encodeURIComponent('2026-12-16T10:00:00+01:00')}&entity_type=GLOBAL`,
          'id=01',
          'id=x',
          `id=${r.id}&foo=1`,
        ]) {
          const res = await fx.get(`/v5/stats/get?${q}`)
          expect([q, res.status]).toEqual([q, 400])
        }
      })
    })

    describe('Get Stats Range', () => {
      const span = (kind: string): { from: bigint; until: bigint } => {
        const times = rows.filter((r) => r.entity_type === kind).map((r) => BigInt(r.bucket_ns))
        const lo = times.reduce((a, b) => (a < b ? a : b))
        const hi = times.reduce((a, b) => (a > b ? a : b))
        return { from: lo - (lo % HOUR), until: hi - (hi % HOUR) + HOUR }
      }
      const q = (kind: string, from: bigint, until: bigint, extra = ''): string =>
        `entity_type=${kind}&timestamp_from=${encodeURIComponent(iso(from, true))}&timestamp_until=${encodeURIComponent(iso(until, true))}${extra}`

      test('an explicit granularity returns the stored rows of the range in time order, with the sum of their deltas', async () => {
        const { from, until } = span('GLOBAL')
        for (const g of ['HOUR', 'DAY', 'MONTH']) {
          const res = await fx.get(`/v5/stats/stats?${q('GLOBAL', from, until, `&granularity=${g}`)}`)
          expect(res.status).toBe(200)
          expectRegistryShape('StatsResponse', res.json, { ...M7, optional: ['buckets', 'total'] })
          const want = rows
            .filter(
              (r) =>
                r.entity_type === 'GLOBAL' &&
                r.granularity === g &&
                BigInt(r.bucket_ns) >= from &&
                BigInt(r.bucket_ns) < until
            )
            .sort((a, b) => Number(BigInt(a.bucket_ns) - BigInt(b.bucket_ns)))
          expect(res.json.granularity).toBe(g)
          expect(res.json.entity_ids).toEqual([])
          expect(res.json.result_type).toBe('BUCKETS_AND_TOTAL')
          expect(res.json.timestamp_from).toBe(iso(from, true))
          expect(res.json.buckets).toEqual(want.map(entryOf))
          const total: Record<string, unknown> = {}
          for (const m of METRICS) {
            total[`delta_${m}`] = value(
              m,
              want.reduce((s, r) => s + BigInt(r[`d_${m}`] as string), BigInt(0)).toString()
            )
          }
          expect(res.json.total).toEqual({ global: total })
        }
      })

      test('a range from the origin totals the last cumulative of every level metric', async () => {
        const { from, until } = span('GLOBAL')
        const res = await fx.get(`/v5/stats/stats?${q('GLOBAL', from, until)}`)
        for (const m of ['accreditations', 'participations', 'tu', 'issued', 'verified']) {
          const lastValue = await logValue('GLOBAL', '0', m, last)
          expect(res.json.total.global[`delta_${m}`]).toEqual(value(m, lastValue.toString()))
        }
      })

      test('the granularity is null when the tiling mixes several, and the single one when it uses one', async () => {
        const { from } = span('GLOBAL')
        const day = from - (from % (HOUR * BigInt(24)))
        const mixed = await fx.get(
          `/v5/stats/stats?${q('GLOBAL', day + HOUR * BigInt(2), day + HOUR * BigInt(24) * BigInt(3))}`
        )
        expect(mixed.json.granularity).toBeNull()
        const hours = await fx.get(`/v5/stats/stats?${q('GLOBAL', from, from + HOUR * BigInt(3))}`)
        expect(hours.json.granularity).toBe('HOUR')
        const days = await fx.get(`/v5/stats/stats?${q('GLOBAL', day, day + HOUR * BigInt(48))}`)
        expect(days.json.granularity).toBe('DAY')
      })

      test('result_type picks buckets, total or both; entity_ids keep their order once and total is keyed by id', async () => {
        const eco = [...new Set(rows.filter((r) => r.entity_type === 'CORPORATION').map((r) => r.entity_id))]
        expect(eco.length).toBeGreaterThanOrEqual(2)
        const { from, until } = span('CORPORATION')
        const ids = [eco[1], eco[0], eco[1]]
        const both = await fx.get(`/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${ids.join(',')}`)}`)
        expect(both.status).toBe(200)
        expect(both.json.entity_ids).toEqual([eco[1], eco[0]])
        expect(Object.keys(both.json.total).sort()).toEqual([eco[0], eco[1]].sort())
        const order = both.json.buckets.map((b: { entity_id: string }) => b.entity_id)
        expect(order.indexOf(eco[0])).toBeGreaterThan(order.lastIndexOf(eco[1]))
        const only = await fx.get(
          `/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${eco[0]}&result_type=TOTAL`)}`
        )
        expect('buckets' in only.json).toBe(false)
        expect(only.json.total[eco[0]]).toEqual(both.json.total[eco[0]])
        const buckets = await fx.get(
          `/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${eco[0]}&result_type=BUCKETS`)}`
        )
        expect('total' in buckets.json).toBe(false)
      })

      test('a range before the origin or after the block is 200 with no buckets and zero totals', async () => {
        const { from, until } = span('GLOBAL')
        const day = HOUR * BigInt(24)
        for (const [f, u] of [
          [from - day * BigInt(40), from - day],
          [until + day, until + day * BigInt(3)],
        ]) {
          const res = await fx.get(`/v5/stats/stats?${q('GLOBAL', f, u)}`)
          expect(res.status).toBe(200)
          expect(res.json.buckets).toEqual([])
          expect(res.json.total.global.delta_tu).toBe('0.000000000000000000')
          expect(res.json.total.global.delta_issued).toBe(0)
        }
      })

      test('a bound outside the int8 nanosecond range answers with the totals of the buckets that exist', async () => {
        const { from, until } = span('GLOBAL')
        const plain = await fx.get(`/v5/stats/stats?${q('GLOBAL', from, until)}&result_type=TOTAL`)
        expect(plain.status).toBe(200)
        const far = '2263-01-01T00:00:00Z'
        const wide = await fx.get(
          `/v5/stats/stats?entity_type=GLOBAL&timestamp_from=${encodeURIComponent(iso(from, true))}&timestamp_until=${encodeURIComponent(far)}&result_type=TOTAL`
        )
        expect(wide.status).toBe(200)
        expect(wide.json.timestamp_until).toBe(far)
        expect(wide.json.total).toEqual(plain.json.total)
        const both = await fx.get(
          `/v5/stats/stats?entity_type=GLOBAL&timestamp_from=${encodeURIComponent(iso(from, true))}&timestamp_until=${encodeURIComponent(far)}`
        )
        expect(both.status).toBe(200)
        expect(both.json.total).toEqual(plain.json.total)
        const early = '0001-01-01T00:00:00Z'
        const zero = await fx.get(
          `/v5/stats/stats?entity_type=GLOBAL&timestamp_from=${encodeURIComponent(early)}&timestamp_until=${encodeURIComponent(iso(until, true))}&result_type=TOTAL`
        )
        expect(zero.status).toBe(200)
        expect(zero.json.timestamp_from).toBe(early)
        expect(zero.json.total).toEqual(plain.json.total)
      })

      test('a past block holds only the changes up to it', async () => {
        const { from, until } = span('GLOBAL')
        for (const h of spread(
          rows.filter((r) => r.entity_type === 'GLOBAL').map((r) => Number(r.last_change_height)),
          5
        )) {
          const res = await fx.get(`/v5/stats/stats?${q('GLOBAL', from, until, '&result_type=TOTAL')}`, at(h))
          expect(res.json.block_height).toBe(String(h))
          for (const m of ['accreditations', 'participations', 'tu', 'issued']) {
            expect(res.json.total.global[`delta_${m}`]).toEqual(
              value(m, (await logValue('GLOBAL', '0', m, h)).toString())
            )
          }
        }
      })

      test('404 when an id names no entity at the response block, 400 for the malformed requests', async () => {
        const { from, until } = span('CORPORATION')
        const real = rows.find((r) => r.entity_type === 'CORPORATION') as StatsRowText
        expect((await fx.get(`/v5/stats/stats?${q('CORPORATION', from, until, '&entity_ids=99999999')}`)).status).toBe(
          404
        )
        expect(
          (await fx.get(`/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${real.entity_id},99999999`)}`))
            .status
        ).toBe(404)
        const created = Number(
          (await fx.t.db('corporation_v').where('entry_id', real.entity_id).min('valid_from as h').first())?.h
        )
        if (created > first) {
          expect(
            (
              await fx.get(
                `/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${real.entity_id}`)}`,
                at(created - 1)
              )
            ).status
          ).toBe(404)
        }
        for (const extra of [`&timestamp_until=${encodeURIComponent(iso(from))}`, '&entity_ids=1', '']) {
          const bad = `entity_type=GLOBAL&timestamp_from=${encodeURIComponent(iso(from))}&timestamp_until=${encodeURIComponent(iso(until))}${extra}`
          const res = await fx.get(
            `/v5/stats/stats?${extra === '' ? bad.replace('entity_type=GLOBAL', 'entity_type=ECOSYSTEM') : bad}`
          )
          expect([extra, res.status]).toEqual([extra, 400])
        }
        for (const x of ['&granularity=hour', '&result_type=total', '&limit=1', '&sort=id', '&entity_ids=x']) {
          const res = await fx.get(
            `/v5/stats/stats?${q('CORPORATION', from, until, `&entity_ids=${real.entity_id}${x}`)}`
          )
          expect([x, res.status]).toEqual([x, 400])
        }
      })
    })

    describe('Get Stats Snapshot and Count Accreditations', () => {
      const entities = (): { kind: string; id: string }[] => {
        const out = new Map<string, { kind: string; id: string }>()
        for (const r of rows) out.set(`${r.entity_type}/${r.entity_id}`, { kind: r.entity_type, id: r.entity_id })
        return spread([...out.values()], 40)
      }
      const heights = (): number[] =>
        spread(
          [
            ...new Set(
              rows.flatMap((r) => [Number(r.first_height), Number(r.last_change_height)]).filter((h) => h >= first)
            ),
          ].sort((a, b) => a - b),
          6
        )
      const query = (e: { kind: string; id: string }): string =>
        `entity_type=${e.kind}${e.kind === 'GLOBAL' ? '' : `&entity_id=${e.id}`}`

      async function expected(e: { kind: string; id: string }, h: number): Promise<Record<string, unknown>> {
        const out: Record<string, unknown> = {}
        const fields = [
          ...['accreditations', 'participations'].flatMap((f) => [f, ...ROLES.map((r) => `${f}_${r}`)]),
          ...METRICS.filter((m) => !['accreditations', 'participations'].includes(m)),
        ]
        let key: string | undefined
        if (e.kind === 'ACCREDITATION') {
          const a = await fx.t
            .db('accreditation_v')
            .where('entry_id', e.id)
            .where('valid_from', '<=', h)
            .orderBy('valid_from', 'desc')
            .first()
          key = (
            await fx.t
              .db('participation_metric_keys')
              .where({ vs_id: a.vs_id, schema_id: a.schema_id, role: a.role })
              .first('id')
          )?.id
        }
        for (const f of fields) {
          const viaKey = e.kind === 'ACCREDITATION' && KEY_METRICS.includes(f)
          const v = viaKey
            ? key === undefined
              ? BigInt(0)
              : await logValue('PARTICIPATION_KEY', String(key), f, h)
            : await logValue(e.kind, e.kind === 'GLOBAL' ? '0' : e.id, f, h)
          out[f] = value(f, v.toString())
        }
        return out
      }

      test('every metric and role field equals the log at the block, at the last and at earlier blocks', async () => {
        let checked = 0
        for (const e of entities()) {
          for (const h of heights()) {
            if (e.kind !== 'GLOBAL') {
              const created = Number(
                (await fx.t.db(`${TABLE[e.kind]}`).where('entry_id', e.id).min('valid_from as h').first())?.h
              )
              if (created > h) continue
            }
            const res = await fx.get(`/v5/stats/snapshot?${query(e)}`, at(h))
            expect([e, h, res.status]).toEqual([e, h, 200])
            expectRegistryShape('StatsSnapshot', res.json, M7)
            const { block_height, timestamp, entity_type, entity_id, ...rest } = res.json
            expect(block_height).toBe(String(h))
            expect(entity_type).toBe(e.kind)
            expect(entity_id).toBe(e.kind === 'GLOBAL' ? null : e.id)
            const time = BigInt((await fx.t.db('blocks').where('height', h).first('time_ns')).time_ns)
            expect(timestamp).toBe(iso(time, true))
            expect(rest).toEqual(await expected(e, h))
            checked++
          }
        }
        expect(checked).toBeGreaterThan(30)
      })

      test('a deleted accreditation is still an entity, and entries of one participation read the same key metrics', async () => {
        const deleted = (await fx.t.db('accreditation_v').whereNotNull('end_reason').distinct('entry_id')) as {
          entry_id: string
        }[]
        for (const d of deleted.slice(0, 3)) {
          const e = { kind: 'ACCREDITATION', id: String(d.entry_id) }
          const res = await fx.get(`/v5/stats/snapshot?${query(e)}`)
          expect(res.status).toBe(200)
          const { block_height, timestamp, entity_type, entity_id, ...rest } = res.json
          expect(rest).toEqual(await expected(e, last))
          expect((await fx.get(`/v5/stats/count-accreditations?${query(e)}`)).status).toBe(200)
        }
        const shared = (
          await fx.t.db.raw(
            `SELECT array_agg(entry_id::text) AS ids FROM (
             SELECT DISTINCT ON (entry_id) entry_id, vs_id, schema_id, role FROM accreditation_v ORDER BY entry_id, valid_from DESC
           ) a GROUP BY vs_id, schema_id, role HAVING count(*) > 1`
          )
        ).rows as { ids: string[] }[]
        for (const group of shared.slice(0, 5)) {
          const bodies = []
          for (const id of group.ids)
            bodies.push((await fx.get(`/v5/stats/snapshot?entity_type=ACCREDITATION&entity_id=${id}`)).json)
          for (const b of bodies) {
            for (const m of KEY_METRICS) expect(b[m]).toEqual(bodies[0][m])
          }
        }
      })

      test('the default entity type is GLOBAL, and a snapshot agrees with the latest bucket of each granularity (S2)', async () => {
        const plain = await fx.get('/v5/stats/snapshot')
        expect(plain.json).toEqual((await fx.get('/v5/stats/snapshot?entity_type=GLOBAL')).json)
        for (const h of heights()) {
          const snap = (await fx.get('/v5/stats/snapshot', at(h))).json
          for (const g of ['HOUR', 'DAY', 'MONTH']) {
            const stats = (await fx.get(`/v5/stats/get?${keyQuery(latestBucket(g, h))}`, at(h))).json.stats
            for (const m of METRICS) expect([g, h, m, snap[m]]).toEqual([g, h, m, stats[`cumulative_${m}`]])
          }
        }
      })

      function latestBucket(g: string, h: number): StatsRowText {
        return rows
          .filter((r) => r.entity_type === 'GLOBAL' && r.granularity === g && Number(r.first_height) <= h)
          .sort((a, b) => Number(BigInt(b.bucket_ns) - BigInt(a.bucket_ns)))[0]
      }

      test('the count of every role equals the snapshot field', async () => {
        for (const e of entities().slice(0, 14)) {
          for (const h of [first, last]) {
            const snap = await fx.get(`/v5/stats/snapshot?${query(e)}`, at(h))
            if (snap.status === 404) continue
            for (const role of ['ANY', ...ROLES.map((r) => r.toUpperCase())]) {
              const res = await fx.get(`/v5/stats/count-accreditations?${query(e)}&role=${role}`, at(h))
              expect(res.status).toBe(200)
              expectRegistryShape('CountAccreditations', res.json, M7)
              expect(res.json).toEqual({
                block_height: String(h),
                entity_type: e.kind,
                entity_id: e.kind === 'GLOBAL' ? null : e.id,
                role,
                accreditations: snap.json[role === 'ANY' ? 'accreditations' : `accreditations_${role.toLowerCase()}`],
              })
            }
          }
        }
        expect((await fx.get('/v5/stats/count-accreditations?entity_type=GLOBAL')).json.role).toBe('ANY')
      })

      const TABLE: Record<string, string> = {
        ECOSYSTEM: 'ecosystem_v',
        CREDENTIAL_SCHEMA: 'credential_schema_v',
        ACCREDITATION: 'accreditation_v',
        CORPORATION: 'corporation_v',
        VERIFIABLE_SERVICE: 'verifiable_service_v',
      }

      test('an entity is 404 before the block that creates it and 200 from it, and 404 when it never existed', async () => {
        for (const kind of Object.keys(TABLE)) {
          const row = await fx.t
            .db(TABLE[kind])
            .where('valid_from', '>', first)
            .orderBy('valid_from')
            .first('entry_id', 'valid_from')
          if (row) {
            const h = Number(row.valid_from)
            for (const path of ['snapshot', 'count-accreditations']) {
              const url = `/v5/stats/${path}?entity_type=${kind}&entity_id=${row.entry_id}`
              expect([path, kind, (await fx.get(url, at(h - 1))).status]).toEqual([path, kind, 404])
              expect([path, kind, (await fx.get(url, at(h))).status]).toEqual([path, kind, 200])
            }
          }
          for (const path of ['snapshot', 'count-accreditations']) {
            expect((await fx.get(`/v5/stats/${path}?entity_type=${kind}&entity_id=99999999`)).status).toBe(404)
            expect((await fx.get(`/v5/stats/${path}?entity_type=${kind}&entity_id=18446744073709551615`)).status).toBe(
              404
            )
          }
        }
      })

      test('400 for a contradiction between type and id, an unknown role or parameter, a malformed id', async () => {
        for (const path of ['snapshot', 'count-accreditations']) {
          for (const q of [
            'entity_type=GLOBAL&entity_id=1',
            'entity_type=ECOSYSTEM',
            'entity_type=ECOSYSTEM&entity_id=',
            'entity_type=ECOSYSTEM&entity_id=01',
            'entity_type=global',
            'entity_type=GLOBAL&foo=1',
          ]) {
            expect([path, q, (await fx.get(`/v5/stats/${path}?${q}`)).status]).toEqual([path, q, 400])
          }
        }
        for (const q of ['role=ANY', 'entity_id=1', ''])
          expect((await fx.get(`/v5/stats/snapshot?${q}`)).status).toBe(q === '' ? 200 : 400)
        for (const role of ['issuer', '1', 'ALL', '']) {
          expect((await fx.get(`/v5/stats/count-accreditations?entity_type=GLOBAL&role=${role}`)).status).toBe(400)
        }
        expect((await fx.get('/v5/stats/count-accreditations')).status).toBe(400)
      })
    })

    describe('List Most Active Entities', () => {
      const ranked = ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'VERIFIABLE_SERVICE', 'CORPORATION']

      async function firstHour(): Promise<bigint> {
        const t = BigInt((await fx.t.db('blocks').where('height', first).first('time_ns')).time_ns)
        return t - (t % HOUR)
      }
      async function lastEnd(h = last): Promise<bigint> {
        const t = BigInt((await fx.t.db('blocks').where('height', h).first('time_ns')).time_ns)
        return t - (t % HOUR) + HOUR
      }

      // Sum of the HOUR rows of the entity type, which is what a one-hour range tiles to
      const byHour = (kind: string, from: bigint, until: bigint) => {
        const sums = new Map<string, { issued: number; verified: number }>()
        for (const r of rows.filter((x) => x.entity_type === kind && x.granularity === 'HOUR')) {
          const t = BigInt(r.bucket_ns)
          if (t < from || t >= until) continue
          const s = sums.get(r.entity_id) ?? { issued: 0, verified: 0 }
          s.issued += Number(r.d_issued)
          s.verified += Number(r.d_verified)
          sums.set(r.entity_id, s)
        }
        return [...sums.entries()]
          .filter(([, s]) => s.issued + s.verified > 0)
          .sort((a, b) => b[1].issued + b[1].verified - (a[1].issued + a[1].verified) || Number(a[0]) - Number(b[0]))
          .map(([id, s]) => ({ entity_id: id, issued: s.issued, verified: s.verified, total: s.issued + s.verified }))
      }

      test('one-hour ranges rank the entities by the sum of their deltas, ties by id, and leave out zero sums', async () => {
        const times = [...new Set(rows.filter((r) => r.granularity === 'HOUR').map((r) => BigInt(r.bucket_ns)))]
        let seen = 0
        for (const t of times) {
          for (const kind of ranked) {
            const res = await fx.get(
              `/v5/stats/most-active?entity_type=${kind}&limit=100&timestamp_from=${encodeURIComponent(iso(t))}&timestamp_until=${encodeURIComponent(iso(t + HOUR))}`
            )
            expect(res.status).toBe(200)
            expectRegistryShape('MostActiveEntities', res.json, M7)
            expect(res.json.timestamp_from).toBe(iso(t))
            expect(res.json.timestamp_until).toBe(iso(t + HOUR))
            expect(res.json.entities).toEqual(byHour(kind, t, t + HOUR))
            seen += res.json.entities.length
          }
        }
        expect(seen > 0).toBe(dataset === 'm6')
      })

      test('the defaults run from the hour of the origin to the end of the hour of the block, and limit cuts the list', async () => {
        const from = await firstHour()
        for (const kind of ranked) {
          const res = await fx.get(`/v5/stats/most-active?entity_type=${kind}&limit=100`)
          expect(res.json.timestamp_from).toBe(iso(from))
          expect(res.json.timestamp_until).toBe(iso(await lastEnd()))
          const totals = res.json.entities.map((e: { total: number }) => e.total)
          expect([...totals].sort((a, b) => b - a)).toEqual(totals)
          const one = await fx.get(`/v5/stats/most-active?entity_type=${kind}&limit=1`)
          expect(one.json.entities).toEqual(res.json.entities.slice(0, 1))
          const dflt = await fx.get(`/v5/stats/most-active?entity_type=${kind}`)
          expect(dflt.json.entities).toEqual(res.json.entities.slice(0, 6))
        }
        const corp = await fx.get('/v5/stats/most-active?entity_type=CORPORATION&limit=100')
        expect(corp.json.entities.length > 0).toBe(dataset === 'm6')
      })

      test('a past block ranks what had been issued by then', async () => {
        const hs = spread(
          rows
            .filter((r) => r.entity_type === 'CORPORATION' && Number(r.d_issued) > 0)
            .map((r) => Number(r.last_change_height))
            .sort((a, b) => a - b),
          4
        )
        let prev = -1
        for (const h of hs) {
          const res = await fx.get('/v5/stats/most-active?entity_type=CORPORATION&limit=100', at(h))
          expect(res.json.block_height).toBe(String(h))
          expect(res.json.timestamp_until).toBe(iso(await lastEnd(h)))
          const sum = res.json.entities.reduce((s: number, e: { total: number }) => s + e.total, 0)
          expect(sum).toBe(
            Number(await logValue('GLOBAL', '0', 'issued', h)) + Number(await logValue('GLOBAL', '0', 'verified', h))
          )
          expect(sum).toBeGreaterThanOrEqual(prev)
          prev = sum
        }
      })

      test('a bound outside the int8 nanosecond range ranks what exists', async () => {
        const from = await firstHour()
        const until = await lastEnd()
        const url = (f: string, u: string) =>
          `/v5/stats/most-active?entity_type=CORPORATION&limit=100&timestamp_from=${encodeURIComponent(f)}&timestamp_until=${encodeURIComponent(u)}`
        const plain = await fx.get(url(iso(from, true), iso(until, true)))
        expect(plain.status).toBe(200)
        const wide = await fx.get(url(iso(from, true), '9999-01-01T00:00:00Z'))
        expect(wide.status).toBe(200)
        expect(wide.json.entities).toEqual(plain.json.entities)
        const early = await fx.get(url('0001-01-01T00:00:00Z', iso(until, true)))
        expect(early.status).toBe(200)
        expect(early.json.entities).toEqual(plain.json.entities)
      })

      test('400 for a missing or other type, a range off the hour or reversed, a limit out of range, a paging key', async () => {
        const from = await firstHour()
        const t = (x: bigint) => encodeURIComponent(iso(x, true))
        for (const q of [
          '',
          'entity_type=GLOBAL',
          'entity_type=ACCREDITATION',
          'entity_type=corporation',
          `entity_type=CORPORATION&timestamp_from=${t(from + HOUR / BigInt(2))}`,
          `entity_type=CORPORATION&timestamp_until=${t(from + HOUR + BigInt(1))}`,
          `entity_type=CORPORATION&timestamp_from=${t(from + HOUR)}&timestamp_until=${t(from)}`,
          `entity_type=CORPORATION&timestamp_from=${t(from)}&timestamp_until=${t(from)}`,
          `entity_type=CORPORATION&timestamp_from=${encodeURIComponent('2026-12-16')}`,
          'entity_type=CORPORATION&limit=0',
          'entity_type=CORPORATION&limit=101',
          'entity_type=CORPORATION&limit=x',
          'entity_type=CORPORATION&sort=-id',
          'entity_type=CORPORATION&min_id=1',
          'entity_type=CORPORATION&max_id=1',
          'entity_type=CORPORATION&cursor=a',
        ]) {
          const res = await fx.get(`/v5/stats/most-active?${q}`)
          expect([q, res.status]).toEqual([q, 400])
        }
      })
    })
  })
}
