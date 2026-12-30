// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// Self-checks of the independent reader and model: they run offline against the recordings and the exported genesis
// of the second segment. No database, no API.

import { worldFull, worldGenesis } from './_fixture'
import { digestSri, ECS_DIGESTS, ecsKindOf, jcs, jcsOfText, SRI_RE, withId } from './_jcs'
import { located, messageOf, seg1, seg2, MSG_URL as URLS } from './_recording'

describe('reader: events of the recordings (digest 6.1)', () => {
  const count = (module: string, type: string) =>
    [seg1(), seg2()].map((c) =>
      c.blocks.reduce((n, b) => n + located(b).filter((l) => l.ev.module === module && l.ev.type === type).length, 0)
    )

  it('has the ec, cs and xr events the plan counts', () => {
    expect(count('ec', 'create_ecosystem')).toEqual([16, 3])
    expect(count('ec', 'update_ecosystem')).toEqual([1, 0])
    expect(count('ec', 'archive_ecosystem')).toEqual([4, 0])
    expect(count('cs', 'create_credential_schema')).toEqual([88, 0])
    expect(count('cs', 'archive_credential_schema')).toEqual([2, 0])
    expect(count('xr', 'create_exchange_rate')).toEqual([1, 0])
    expect(count('xr', 'set_exchange_rate_state')).toEqual([2, 0])
  })

  it('finds the message behind every ec, cs and xr event', () => {
    for (const c of [seg1(), seg2()]) {
      for (const b of c.blocks) {
        for (const l of located(b)) {
          const key = `${l.ev.module}/${l.ev.type}`
          if (!(key in URLS)) continue
          const m = messageOf(l)
          if (!m.proposal) expect({ key, url: m.url }).toEqual({ key, url: URLS[key] })
          expect(typeof m.body.signer).toBe('string')
        }
      }
    }
  })
})

describe('JCS and digests (S14, S15, S32)', () => {
  it('every stored schema of the exported genesis is already in JCS form', () => {
    for (const s of seg2().appState.cs.credential_schemas) expect(jcsOfText(s.json_schema)).toBe(s.json_schema)
  })

  it('sorts keys by UTF-16 code units and writes numbers as ES6 doubles', () => {
    expect(
      jcs(JSON.parse('{"b":1,"a":[1.0,1e2,10000000000000000000000,0.000001],"\\u20ac":1,"\\ud83d\\ude00":2}'))
    ).toBe('{"a":[1,100,1e+22,0.000001],"b":1,"€":1,"😀":2}')
  })

  it('computes the five essential schema digests of the VT spec', () => {
    expect(ECS_DIGESTS).toEqual({
      SERVICE: 'sha384-XkqZT8arIWoMps2FXZXc1kRdpkRQu0qJk7XQIFyuqK5q0IM0LYPPZ5pow3o0Ml+4',
      ORGANIZATION: 'sha384-2JBA971kAIN6wiTFx/fENgsXjiQPyPiB7ASW4vE4+DAAkzmOSUGH8duLFMmYR76+',
      PERSONA: 'sha384-fY8Gyw31Hoj2buHf1/Lcoyb3yiUpbcqq4Za9utCrrbkkqQh1TuOjUJdAKhpvLibN',
      USER_AGENT: 'sha384-rIWkh3zBD1Ak7CNGpAwZ/ONSmf+ywOYSF3H60ULc9/a1ZYKv6EqiQMJ2dm8dOfjm',
      BADGE: 'sha384-r0nMakkDsSQ/BWKTVxiNFdw9ewPZ5gWjGqruVqfGE+u1pzOVSmARuDpBRjQI37ao',
    })
    for (const d of Object.values(ECS_DIGESTS)) expect(d).toMatch(SRI_RE)
  })

  it('maps a digest to its ecs_kind and nothing else to a kind', () => {
    expect(ecsKindOf(ECS_DIGESTS.BADGE)).toBe('BADGE')
    expect(ecsKindOf(digestSri('{"title":"x"}'))).toBeNull()
  })

  it('does not depend on the $id the schema carries', () => {
    const a = withId('{"title":"t","description":"d"}', 'vna-a', '4')
    const b = withId('{"$id":"foreign","title":"t","description":"d"}', 'vna-b', '4')
    expect(JSON.parse(a).$id).toBe('vpr:verana:vna-a:cs:4')
    expect(digestSri(a)).toBe(digestSri(b))
  })
})

describe('model: the state at 918 is the exported genesis of the second segment (E8, S10, X11)', () => {
  const g = seg2().appState
  const w = worldFull()

  it('ecosystems: stored fields, but active_version and acceptance_deadline of those a gf increase touched', () => {
    expect(g.ec.ecosystems.length).toBe(16)
    for (const e of g.ec.ecosystems) {
      const m = w.ecoAt(e.id, 918)
      expect(m).toBeDefined()
      expect({ id: m?.id, vs_id: m?.vs_id, created: m?.created, archived: m?.archived, language: m?.language }).toEqual(
        {
          id: e.id,
          vs_id: e.vs_id,
          created: e.created,
          archived: e.archived,
          language: e.language,
        }
      )
      if (!w.increases.has(e.id)) {
        expect([m?.active_version, m?.acceptance_deadline]).toEqual([e.active_version, e.acceptance_deadline])
      }
    }
    expect([...w.increases.keys()].sort()).toEqual(['1', '14', '15'])
  })

  it('the gf increases give the exported active_version and deadline (the M3b obligation)', () => {
    for (const e of g.ec.ecosystems) {
      const list = w.increases.get(e.id)
      if (!list) continue
      const last = list[list.length - 1]
      expect([last.version, last.acceptance_deadline]).toEqual([e.active_version, e.acceptance_deadline])
    }
  })

  it('credential schemas: every stored field of the export, json_schema included', () => {
    expect(g.cs.credential_schemas.length).toBe(88)
    for (const s of g.cs.credential_schemas) {
      const m = w.schemaAt(s.id, 918)
      expect(m).toBeDefined()
      const {
        archived_at: _a,
        json_schema_id: _i,
        title: _t,
        description: _d,
        json_schema_digest_sri: _g,
        ecs_kind: _e,
        root_accreditation_ids: _r,
        // indexer-computed, the export holds none
        creation_fee: _f,
        ...stored
      } = m as any
      const { root_accreditation_ids: _x, ...exported } = s
      expect(stored).toEqual(exported)
    }
  })

  it('exchange rates and authorizations', () => {
    for (const r of g.xr.exchange_rates) {
      const m = w.rateAt(r.id, 918) as any
      expect({
        id: m.id,
        base_asset_type: m.base_asset_type,
        base_asset: m.base_asset,
        quote_asset_type: m.quote_asset_type,
        quote_asset: m.quote_asset,
        rate: m.rate,
        rate_scale: m.rate_scale,
        anchor_rate: m.anchor_rate,
        anchor_epoch: m.anchor_epoch,
        validity_duration: m.validity_duration,
        expires: m.expires,
        state: m.state,
        updated: m.updated,
      }).toEqual(r)
    }
    const live = w.authRowsAt(918).filter((a) => !a.deleted)
    expect(live.map((a) => [a.xr_id, a.feeder, a.expiration, a.min_interval, a.max_deviation_bps])).toEqual(
      g.xr.exchange_rate_authorizations.map((a: any) => [
        a.xr_id,
        a.feeder,
        a.expiration,
        a.min_interval ?? '0s',
        a.max_deviation_bps,
      ])
    )
  })

  it('the restart produces no item for equal entities', () => {
    const restart = w.items.filter((i) => i.restart)
    expect(restart.map((i) => `${i.entity_type}/${i.entity_key}`)).toEqual([])
  })
})

describe('model: derived values', () => {
  const w = worldFull()

  it('schema fields computed once: the $id, title, description, digest and ecs_kind', () => {
    for (const id of w.schemaIds()) {
      const s = w.schemaAt(id, 961) as any
      expect(s.json_schema_id).toBe(`vpr:verana:vna-idx5-1:cs:${id}`)
      expect(s.json_schema_digest_sri).toMatch(SRI_RE)
      expect(typeof s.title).toBe('string')
      expect(typeof s.description).toBe('string')
    }
  })

  it('the second segment alone keeps every $id: its genesis carries the vpr_id (L5749)', () => {
    const g = worldGenesis()
    expect(g.schemaAt('1', 919)?.json_schema_id).toBe('vpr:verana:vna-idx5-1:cs:1')
    expect(g.schemaAt('1', 919)?.json_schema).toBe(w.schemaAt('1', 919)?.json_schema)
    expect(g.schemaAt('1', 919)?.json_schema_digest_sri).toBe(w.schemaAt('1', 919)?.json_schema_digest_sri)
  })

  it('ecosystem 1 moves from entry 13 to 14 at 90 and the window closes 180 days later', () => {
    const e = w.ecoAt('1', 961) as any
    expect(e.history.map((r: any) => [r.vs_id, r.from_height, r.until_height, r.transition_until])).toEqual([
      ['13', '76', '90', '2027-06-13T19:31:55Z'],
      ['14', '90', null, null],
    ])
    expect(w.ecoAt('1', 89)?.vs_id).toBe('13')
  })

  it('archive then unarchive clears archived_at', () => {
    expect(w.ecoAt('1', 92)?.archived_at).toBe(w.timeOf(92))
    expect(w.ecoAt('1', 94)?.archived_at).toBeNull()
  })
})
