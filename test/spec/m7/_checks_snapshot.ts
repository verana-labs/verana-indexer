// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// STATS-QRY-3 Count Accreditations and STATS-QRY-4 Get Stats Snapshot, as suites over one dataset
import { expect, it } from '@jest/globals'
import {
  at,
  ENTITY_KINDS,
  entityQuery,
  expectOk,
  expectProblem,
  type Fx,
  get,
  getAt,
  interestingHeights,
  keysOf,
  RE,
  shape,
  spread,
  statsQuery,
} from './_fixture'
import {
  DECIMAL_METRICS,
  GRANULARITIES,
  type Granularity,
  kindOf,
  METRICS,
  ROLE_NAMES,
  renderNs,
  roleCount,
  snapshot,
} from './_recording'

const sampleKeys = (fx: Fx, n = 4): string[] => ENTITY_KINDS.flatMap((k) => keysOf(fx.o, k, n))

// Entities that exist at H, a spread of them, with the heights to ask at
function probes(fx: Fx, perKind: number, heights: number): { ek: string; h: number }[] {
  const out: { ek: string; h: number }[] = []
  const hs = spread(interestingHeights(fx.o, 16), heights)
  for (const ek of sampleKeys(fx, perKind)) for (const h of hs) if (fx.o.exists(ek, h)) out.push({ ek, h })
  return out
}

export function snapshotSuite(fx: () => Fx): void {
  it('every metric of every kind equals the reference at the last and at earlier blocks (S2 S7)', async () => {
    const o = fx().o
    const list = probes(fx(), 5, 8)
    expect(list.length).toBeGreaterThan(0)
    for (const { ek, h } of list) {
      const body = expectOk(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`, h))
      expect(body).toEqual(snapshot(o, ek, h))
    }
  })

  it('a snapshot has the registry fields, 18 metrics and 12 role fields, JSON numbers and 18-digit decimals (S10)', async () => {
    const o = fx().o
    for (const ek of sampleKeys(fx(), 2)) {
      const body = expectOk(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`))
      shape('StatsSnapshot', body)
      expect(Object.keys(body).length).toBe(4 + METRICS.length + 12)
      expect(body.entity_type).toBe(kindOf(ek))
      expect(body.entity_id).toBe(ek === 'GLOBAL' ? null : ek.split(':')[1])
      expect(body.block_height).toBe(String(o.lastHeight))
      expect(body.timestamp).toBe(renderNs(o.timeAt(o.lastHeight)))
      expect(body.timestamp).toMatch(RE.time)
      for (const m of METRICS) {
        if (DECIMAL_METRICS.has(m)) expect(body[m]).toMatch(RE.dec18)
        else expect(Number.isInteger(body[m])).toBe(true)
      }
      for (const r of ROLE_NAMES) {
        expect(Number.isInteger(body[`accreditations_${r.toLowerCase()}`])).toBe(true)
        expect(Number.isInteger(body[`participations_${r.toLowerCase()}`])).toBe(true)
      }
      const roles = ROLE_NAMES.map((r) => body[`accreditations_${r.toLowerCase()}`] as number)
      expect(roles.reduce((a, b) => a + b, 0)).toBe(body.accreditations)
      const parts = ROLE_NAMES.map((r) => body[`participations_${r.toLowerCase()}`] as number)
      expect(parts.reduce((a, b) => a + b, 0)).toBe(body.participations)
    }
  })

  it('the default entity type is GLOBAL, and the cells that do not apply are the zero of their type (L4974 L4830)', async () => {
    const o = fx().o
    const plain = expectOk(await getAt(fx(), '/v5/stats/snapshot'))
    expect(plain).toEqual(snapshot(o, 'GLOBAL', o.lastHeight))
    for (const ek of sampleKeys(fx(), 2).filter((k) => k !== 'GLOBAL')) {
      const body = expectOk(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`))
      // fiat_value is kept for GLOBAL alone, even where a Get object shows tu x peg (L1979)
      expect(body.fiat_value).toBe('0.000000000000000000')
      if (!ek.startsWith('CORPORATION')) {
        expect(body.network_slash_events).toBe(0)
        expect(body.network_slashed_tu).toBe('0.000000000000000000')
        expect(body.network_repaid_tu).toBe('0.000000000000000000')
      }
      if (ek.startsWith('ACCREDITATION')) expect(body.participations).toBe(0)
      if (!ek.startsWith('ECOSYSTEM')) expect(body.corporations).toBe(0)
    }
  })

  it('the snapshot agrees with the latest bucket of every granularity at the same block (S2)', async () => {
    const o = fx().o
    for (const { ek, h } of spread(probes(fx(), 3, 5), 40)) {
      const snap = expectOk(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`, h))
      for (const g of GRANULARITIES as Granularity[]) {
        const rows = o.rowsAt(ek, g, h)
        if (rows.length === 0) continue
        const row = rows[rows.length - 1]
        const stats = expectOk(await getAt(fx(), `/v5/stats/get?${statsQuery(ek, g, row.start)}`, h)).stats
        for (const m of METRICS) expect(snap[m]).toEqual(stats[`cumulative_${m}`])
      }
    }
  })

  it('an existing entity with no change yet is 200 with zeros; a snapshot before the entity exists is 404 (A19)', async () => {
    const o = fx().o
    for (const kind of ENTITY_KINDS.slice(1)) {
      const created = o.idsOf(kind).map((id) => ({ id, h: o.created.get(`${kind}:${id}`) as number }))
      const late = created.find((c) => c.h > o.initialHeight)
      if (late) {
        const ek = `${kind}:${late.id}`
        expectProblem(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`, late.h - 1), 404)
        expect(expectOk(await getAt(fx(), `/v5/stats/snapshot?${entityQuery(ek)}`, late.h))).toEqual(
          snapshot(o, ek, late.h)
        )
      }
      expectProblem(await getAt(fx(), `/v5/stats/snapshot?entity_type=${kind}&entity_id=999999999`), 404)
    }
    // an entity that exists and never changed a metric
    for (const kind of ENTITY_KINDS.slice(1)) {
      const quiet = o.idsOf(kind).find((id) => !o.series.has(`${kind}:${id}`))
      if (quiet) {
        const body = expectOk(await getAt(fx(), `/v5/stats/snapshot?entity_type=${kind}&entity_id=${quiet}`))
        expect(body).toEqual(snapshot(o, `${kind}:${quiet}`, o.lastHeight))
        expect(body.tu).toBe('0.000000000000000000')
      }
    }
  })

  it('400 when entity_id contradicts entity_type, or an enum, id or parameter is malformed', async () => {
    const bad = [
      'entity_type=GLOBAL&entity_id=1',
      'entity_type=ECOSYSTEM',
      'entity_type=ECOSYSTEM&entity_id=',
      'entity_id=1',
      'entity_type=global',
      'entity_type=0',
      'entity_type=TRUST_DEPOSIT',
      'entity_type=ECOSYSTEM&entity_id=x',
      'entity_type=ECOSYSTEM&entity_id=01',
      'entity_type=ECOSYSTEM&entity_id=-1',
      'entity_type=ECOSYSTEM&entity_id=18446744073709551616',
      'entity_type=GLOBAL&foo=1',
      'entity_type=GLOBAL&limit=1',
      'role=ANY',
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/snapshot?${q}`), 400)
  })

  it('At-Block-Height: the response block is named, heights outside the indexed range are 400 (L298-312)', async () => {
    const o = fx().o
    for (const h of [o.initialHeight, o.lastHeight]) {
      const body = expectOk(await getAt(fx(), '/v5/stats/snapshot', h))
      expect(body.block_height).toBe(String(h))
      expect(body.timestamp).toBe(renderNs(o.timeAt(h)))
    }
    for (const v of ['0', String(o.lastHeight + 1), 'x', '01', '+5', '-1', '1.5']) {
      expectProblem(await get(fx().api, '/v5/stats/snapshot', at(v)), 400)
    }
  })
}

export function countSuite(fx: () => Fx): void {
  it('the count of every role of every kind equals the reference and the snapshot field (L4956)', async () => {
    const o = fx().o
    const roles = ['ANY', ...ROLE_NAMES]
    for (const { ek, h } of probes(fx(), 4, 6)) {
      const snap = snapshot(o, ek, h)
      for (const role of roles) {
        const body = expectOk(await getAt(fx(), `/v5/stats/count-accreditations?${entityQuery(ek)}&role=${role}`, h))
        shape('CountAccreditations', body)
        expect(body).toEqual({
          entity_type: kindOf(ek),
          entity_id: ek === 'GLOBAL' ? null : ek.split(':')[1],
          role,
          block_height: String(h),
          accreditations: roleCount(o.valueAt(ek, h), role),
        })
        const field = role === 'ANY' ? 'accreditations' : `accreditations_${role.toLowerCase()}`
        expect(body.accreditations).toBe(snap[field])
      }
    }
  })

  it('role is ANY when omitted, and the answer is a JSON number (L4943)', async () => {
    const o = fx().o
    const body = expectOk(await getAt(fx(), '/v5/stats/count-accreditations?entity_type=GLOBAL'))
    expect(body.role).toBe('ANY')
    expect(body.entity_id).toBeNull()
    expect(body.accreditations).toBe(roleCount(o.valueAt('GLOBAL', o.lastHeight), 'ANY'))
    expect(Number.isInteger(body.accreditations)).toBe(true)
  })

  it('the count follows the active flag at each block: time flips, bars, revocations (L598-780)', async () => {
    const o = fx().o
    const points = (o.series.get('GLOBAL') ?? []).map((p) => p.h)
    for (const h of spread(points, 24)) {
      for (const hh of [h - 1, h]) {
        if (hh < o.initialHeight) continue
        const body = expectOk(await getAt(fx(), '/v5/stats/count-accreditations?entity_type=GLOBAL', hh))
        expect(body.accreditations).toBe(roleCount(o.valueAt('GLOBAL', hh), 'ANY'))
      }
    }
    for (const kind of ENTITY_KINDS.slice(1)) {
      for (const ek of keysOf(o, kind, 4)) {
        const body = expectOk(await getAt(fx(), `/v5/stats/count-accreditations?${entityQuery(ek)}&role=ISSUER`))
        expect(body.accreditations).toBe(roleCount(o.valueAt(ek, o.lastHeight), 'ISSUER'))
      }
    }
  })

  it('404 when entity_id names no entity at that block, 200 with 0 for one that exists (A19)', async () => {
    const o = fx().o
    for (const kind of ENTITY_KINDS.slice(1)) {
      expectProblem(await getAt(fx(), `/v5/stats/count-accreditations?entity_type=${kind}&entity_id=999999999`), 404)
      const late = o.idsOf(kind).find((id) => (o.created.get(`${kind}:${id}`) as number) > o.initialHeight)
      if (late) {
        const h = o.created.get(`${kind}:${late}`) as number
        expectProblem(
          await getAt(fx(), `/v5/stats/count-accreditations?entity_type=${kind}&entity_id=${late}`, h - 1),
          404
        )
        expect(
          expectOk(await getAt(fx(), `/v5/stats/count-accreditations?entity_type=${kind}&entity_id=${late}`, h))
            .accreditations
        ).toBe(roleCount(o.valueAt(`${kind}:${late}`, h), 'ANY'))
      }
    }
  })

  it('400 for an unknown role (lower case, numeric, a participation-only word), a contradiction, an unknown parameter', async () => {
    const bad = [
      'entity_type=GLOBAL&role=issuer',
      'entity_type=GLOBAL&role=1',
      'entity_type=GLOBAL&role=ALL',
      'entity_type=GLOBAL&role=UNSPECIFIED',
      'entity_type=GLOBAL&role=',
      'entity_type=GLOBAL&entity_id=1',
      'entity_type=ECOSYSTEM',
      'entity_type=ECOSYSTEM&entity_id=x',
      'entity_type=ECOSYSTEM&entity_id=01',
      '',
      'entity_type=global',
      'entity_type=0',
      'entity_type=GLOBAL&foo=1',
      'entity_type=GLOBAL&limit=1',
    ]
    for (const q of bad) expectProblem(await getAt(fx(), `/v5/stats/count-accreditations?${q}`), 400)
  })

  it('At-Block-Height heights outside the indexed range are 400, the response block is named', async () => {
    const o = fx().o
    const body = expectOk(await getAt(fx(), '/v5/stats/count-accreditations?entity_type=GLOBAL', o.initialHeight))
    expect(body.block_height).toBe(String(o.initialHeight))
    for (const v of ['0', String(o.lastHeight + 1), 'x', '01', '+5']) {
      expectProblem(await get(fx().api, '/v5/stats/count-accreditations?entity_type=GLOBAL', at(v)), 400)
    }
  })
}
