import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { jcs, parseJson } from '../../../../src/core/encode/jcs'
import { compareAll, seedAll } from '../../../../src/core/genesis/seed'
import { buildRegistry } from '../../../../src/core/registry'
import type { GenesisInfo } from '../../../../src/core/types'
import co from '../../../../src/modules/co'
import cs from '../../../../src/modules/cs'
import { CREDENTIAL_SCHEMA } from '../../../../src/modules/cs/entities'
import { jsonSchemaDigestSri } from '../../../../src/modules/cs/json_schema'
import { jsonSchemaOf } from '../../../../src/modules/cs/json_store'
import ec from '../../../../src/modules/ec'
import vs from '../../../../src/modules/vs'
import { M3A_DIR } from '../../../helper/recordings'
import { blockCtx, openTestDb, type TestDb } from '../../core/harness'

const SEC = BigInt(1_000_000_000)
const GENESIS_TIME = BigInt(1764597200) * SEC
// the ecosystem and service tables exist for the routing of the items; only the schemas are seeded
const tables = buildRegistry([cs, ec, co, vs])
const registry = buildRegistry([cs])

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [...tables.entities.values()].flat())
})
afterEach(async () => {
  await t.close()
})

const params = {
  credential_schema_schema_max_size: '8192',
  credential_schema_issuer_grantor_accreditation_validity_period_max_days: 3650,
  credential_schema_verifier_grantor_accreditation_validity_period_max_days: 3650,
  credential_schema_issuer_accreditation_validity_period_max_days: 3650,
  credential_schema_verifier_accreditation_validity_period_max_days: 3650,
  credential_schema_holder_accreditation_validity_period_max_days: 3650,
  credential_schema_presentation_validity_period_max_days: 3650,
}

const entry = (id: number, jsonSchema: string, over: Record<string, unknown> = {}) => ({
  id: String(id),
  created: '2026-01-01T00:00:00Z',
  archived: false,
  json_schema: jsonSchema,
  issuer_grantor_accreditation_validity_period: 1,
  verifier_grantor_accreditation_validity_period: 2,
  issuer_accreditation_validity_period: 3,
  verifier_accreditation_validity_period: 4,
  holder_accreditation_validity_period: 5,
  issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
  verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_OPEN',
  verifier_credential_schema_ids: [],
  holder_onboarding_mode: 'HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS',
  subject_kind: 'SUBJECT_KIND_SERVICE',
  presentation_mode: 'PRESENTATION_MODE_PUBLIC',
  credential_format: 'CREDENTIAL_FORMAT_W3C_JSONLD',
  credential_anchoring: 'CREDENTIAL_ANCHORING_DIGEST',
  presentation_validity_period: '0s',
  pricing_asset_type: 'COIN',
  pricing_asset: 'uvna',
  digest_algorithm: 'sha384',
  ecosystem_id: '2',
  root_accreditation_ids: [],
  ...over,
})

const state = (entries: unknown[]) => ({
  cs: { params, credential_schemas: entries, schema_counter: String(entries.length) },
})

const doc = (title: string, extra = ''): string =>
  `{"title":"${title}","description":"d","$schema":"https://json-schema.org/draft/2020-12/schema"${extra}}`

async function seed(height: number, state_: unknown, restart: boolean, over: Partial<GenesisInfo> = {}) {
  const genesis: GenesisInfo = {
    chainId: restart ? 'chain-2' : 'chain-1',
    initialHeight: height,
    genesisTimeNs: GENESIS_TIME + BigInt(height) * SEC,
    kind: restart ? 'EXPORTED' : 'FIRST',
    vprId: 'chain-1',
    ...over,
  }
  await t.db.transaction(async (trx) => {
    const env = { registry, ctx: blockCtx(t, trx, height, genesis.genesisTimeNs), genesis, appState: state_ }
    if (restart) await compareAll(env)
    else await seedAll(env)
    await t.items.flush(trx)
  })
}

const items = () => t.db('activity_items').where('entity_type', 'CREDENTIAL_SCHEMA').orderBy('id')

describe('genesis credential schemas (S10, S11, S12-S15, S22)', () => {
  test('S10 each schema is stored as the node stores it: $id of the vpr id, then JCS', async () => {
    const odd =
      '{ "z": [1.0, 1e2, -0, 1E+21],\n "title": "Odd", "description": "d", "$id": "vpr:verana:elsewhere:cs:9" }'
    await seed(1, state([entry(1, doc('A')), entry(2, odd), entry(3, '{"title":"N","description":"d"}')]), false)
    expect(await jsonSchemaOf(t.db, 1, 1)).toBe(
      '{"$id":"vpr:verana:chain-1:cs:1","$schema":"https://json-schema.org/draft/2020-12/schema","description":"d","title":"A"}'
    )
    expect(await jsonSchemaOf(t.db, 2, 1)).toBe(
      '{"$id":"vpr:verana:chain-1:cs:2","description":"d","title":"Odd","z":[1,100,0,1e+21]}'
    )
    expect(await jsonSchemaOf(t.db, 3, 1)).toBe('{"$id":"vpr:verana:chain-1:cs:3","description":"d","title":"N"}')
  })

  test('S11 the vpr id of the genesis is used, not the chain id of a restart', async () => {
    await seed(5, state([entry(1, doc('A'))]), true, { chainId: 'chain-9', vprId: 'chain-1' })
    expect(JSON.parse((await jsonSchemaOf(t.db, 1, 5)) as string).$id).toBe('vpr:verana:chain-1:cs:1')
  })

  test('S12-S15 the computed fields follow the transformed string; the digest ignores $id', async () => {
    await seed(1, state([entry(1, doc('A'))]), false)
    const v = await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 1)
    expect(v?.fields).toMatchObject({
      json_schema_id: 'vpr:verana:chain-1:cs:1',
      title: 'A',
      description: 'd',
      json_schema_digest_sri: jsonSchemaDigestSri(doc('A')),
      ecs_kind: null,
      modified: GENESIS_TIME + SEC,
    })
  })

  test('S25 one GENESIS item per schema, previous {}, full state with json_schema, no archived_at', async () => {
    await seed(1, state([entry(1, doc('A'), { archived: true })]), false)
    const [item] = await items()
    expect(item).toMatchObject({ origin: 'GENESIS', event_type: null, height: '1' })
    expect(item.previous).toEqual({})
    expect(item.changes).toMatchObject({
      id: '1',
      archived: true,
      ecosystem_id: '2',
      presentation_validity_period: '0s',
      root_accreditation_ids: [],
      json_schema:
        '{"$id":"vpr:verana:chain-1:cs:1","$schema":"https://json-schema.org/draft/2020-12/schema","description":"d","title":"A"}',
    })
    expect(item.changes).not.toHaveProperty('archived_at')
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 1))?.fields).toMatchObject({
      archived: true,
      archived_at: null,
    })
  })

  test('S22 credential_anchoring and the other enums are as exported', async () => {
    await seed(
      1,
      state([
        entry(1, doc('A'), {
          credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
          subject_kind: 'SUBJECT_KIND_PERSON',
          presentation_mode: 'PRESENTATION_MODE_UNSPECIFIED',
        }),
      ]),
      false
    )
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 1))?.fields).toMatchObject({
      credential_anchoring: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
      subject_kind: 'SUBJECT_KIND_PERSON',
      presentation_mode: 'PRESENTATION_MODE_UNSPECIFIED',
    })
  })

  test('S28 a schema the node cannot canonicalize stops the seeding, naming the schema', async () => {
    await expect(seed(1, state([entry(4, '{"title":')]), false)).rejects.toThrow(/credential schema 4/)
    await expect(seed(1, state([entry(4, '{"title":"a","description":"d"}'), entry(5, '[]')]), false)).rejects.toThrow(
      /credential schema 5/
    )
  })

  test('S28 a schema without title or description stops the seeding', async () => {
    await expect(seed(1, state([entry(6, '{"title":"t"}')]), false)).rejects.toThrow()
  })
})

// Selects of a table, and those among them that read a list of entries at once
async function readsOf(table: string, run: () => Promise<void>): Promise<{ all: number; batch: number }> {
  const reads: string[] = []
  const listener = (q: { sql: string }) => {
    if (q.sql.startsWith('select') && q.sql.includes(`"${table}"`)) reads.push(q.sql)
  }
  t.db.on('query', listener)
  try {
    await run()
  } finally {
    t.db.removeListener('query', listener)
  }
  return { all: reads.length, batch: reads.filter((r) => /"(entry_id|schema_id)" in \(/.test(r)).length }
}

describe('restart reads', () => {
  const many = () => state(Array.from({ length: 6 }, (_, i) => entry(i + 1, doc(`S${i}`))))

  test('the held strings are read once per chunk, and not at a first genesis', async () => {
    const first = await readsOf('credential_schema_json', () => seed(1, many(), false))
    expect(first.all).toBe(0)
    const versions = await readsOf('credential_schema_v', () => seed(500, many(), true))
    expect(versions.batch).toBe(0)
    // the compare reads each record, and the list of absent schemas one page
    expect(versions.all).toBe(6 + 1)
    expect(await readsOf('credential_schema_json', () => seed(900, many(), true))).toEqual({ all: 1, batch: 1 })
  })
})

describe('restart compare (S29, A9, A25)', () => {
  const first = () => state([entry(1, doc('A')), entry(2, doc('B'))])
  beforeEach(async () => {
    await seed(1, first(), false)
  })

  test('A9 an export that holds the node-stored strings, under another chain id, gives no item', async () => {
    const stored = [(await jsonSchemaOf(t.db, 1, 1)) as string, (await jsonSchemaOf(t.db, 2, 1)) as string].map((s) =>
      s.replace('chain-1', 'chain-2')
    )
    const before = (await items()).length
    await seed(500, state([entry(1, stored[0]), entry(2, stored[1])]), true)
    expect((await items()).length).toBe(before)
    expect(await jsonSchemaOf(t.db, 1, 500)).toContain('chain-1')
  })

  test('S29 an unchanged export with different whitespace and key order gives no item', async () => {
    const before = (await items()).length
    await seed(
      500,
      state([
        entry(1, `{ "description": "d", "title": "A", "$schema": "https://json-schema.org/draft/2020-12/schema" }`),
        entry(2, doc('B')),
      ]),
      true
    )
    expect((await items()).length).toBe(before)
  })

  test('a different schema gives a GENESIS item with the full state and new bytes; an equal one none', async () => {
    await seed(500, state([entry(1, doc('A'), { issuer_accreditation_validity_period: 33 }), entry(2, doc('B'))]), true)
    const rows = await items()
    expect(rows).toHaveLength(3)
    const last = rows[2]
    expect(last).toMatchObject({ origin: 'GENESIS', entity_key: '1', height: '500' })
    expect(last.previous).toEqual({})
    expect(last.changes.issuer_accreditation_validity_period).toBe(33)
    expect(last.changes.json_schema).toContain('"title":"A"')
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 500))?.fields.issuer_accreditation_validity_period).toBe(33)
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 499))?.fields.issuer_accreditation_validity_period).toBe(3)
  })

  test('a changed string replaces the stored bytes', async () => {
    await seed(500, state([entry(1, doc('A2')), entry(2, doc('B'))]), true)
    expect(await jsonSchemaOf(t.db, 1, 500)).toContain('"title":"A2"')
    expect((await items()).at(-1)).toMatchObject({ entity_key: '1', origin: 'GENESIS' })
  })

  test('a new schema gets a GENESIS item', async () => {
    await seed(500, state([entry(1, doc('A')), entry(2, doc('B')), entry(3, doc('C'))]), true)
    const rows = await items()
    expect(rows.at(-1)).toMatchObject({ entity_key: '3', origin: 'GENESIS', height: '500' })
    expect(await jsonSchemaOf(t.db, 3, 500)).toContain('"title":"C"')
    expect(await jsonSchemaOf(t.db, 3, 499)).toBeNull()
  })

  test('A1 a schema created under another chain id keeps its stored $id across a restart: no item, no rewrite', async () => {
    // schema 2 as an event of chain-2 created it: the node builds the $id from its own chain id
    const created = (await jsonSchemaOf(t.db, 2, 1)) as string
    const stored = created.replace('chain-1', 'chain-2')
    await t.db('credential_schema_json').where('schema_id', '2').update({ json_schema: stored })
    await t.db('credential_schema_v').where('entry_id', '2').update({ json_schema_id: 'vpr:verana:chain-2:cs:2' })
    const before = (await items()).length
    // the export of chain-2 re-ided by the node at its import under chain-3
    const exported = stored.replace('chain-2', 'chain-3')
    await seed(500, state([entry(1, (await jsonSchemaOf(t.db, 1, 1)) as string), entry(2, exported)]), true, {
      chainId: 'chain-3',
    })
    expect((await items()).length).toBe(before)
    expect(await jsonSchemaOf(t.db, 2, 499)).toBe(stored)
    expect(await jsonSchemaOf(t.db, 2, 500)).toBe(stored)
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 2, 500))?.fields.json_schema_id).toBe('vpr:verana:chain-2:cs:2')
  })

  test('A25 a schema the indexer holds and the export lacks is a fatal error', async () => {
    await expect(seed(500, state([entry(1, doc('A'))]), true)).rejects.toThrow(/credential schema 2 .*incomplete/)
  })

  test('X1 the root accreditations of the export are compared: a changed list is an item', async () => {
    const before = (await items()).length
    await seed(500, state([entry(1, doc('A'), { root_accreditation_ids: ['4'] }), entry(2, doc('B'))]), true)
    expect((await items()).length).toBe(before + 1)
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 1, 500))?.fields.root_accreditation_ids).toEqual([BigInt(4)])
    expect((await t.store.get(t.db, CREDENTIAL_SCHEMA, 2, 500))?.fields.root_accreditation_ids).toEqual([])
  })

  test('X1 the same root list is no change', async () => {
    await seed(500, state([entry(1, doc('A'), { root_accreditation_ids: ['4', '9'] }), entry(2, doc('B'))]), true)
    const before = (await items()).length
    await seed(900, state([entry(1, doc('A'), { root_accreditation_ids: ['4', '9'] }), entry(2, doc('B'))]), true)
    expect((await items()).length).toBe(before)
  })
})

const synthetic = (name: string): { chain_id: string; app_state: Record<string, unknown> } =>
  JSON.parse(gunzipSync(readFileSync(path.join(M3A_DIR, 'synthetic', `${name}.json.gz`))).toString('utf8'))

describe('the synthetic genesis fixtures of the m3a recording', () => {
  const exportOf = (): { app_state: Record<string, unknown> } =>
    JSON.parse(readFileSync(path.join(M3A_DIR, 'export-917.json'), 'utf8'))

  test('genesis-noncanonical-schemas: the stored strings are the canonical forms under the vpr id', async () => {
    const g = synthetic('genesis-noncanonical-schemas')
    const exported = (g.app_state.cs as { credential_schemas: { id: string }[] }).credential_schemas
    await seed(1, g.app_state, false, { vprId: 'vpr-x' })
    for (const e of exported) {
      const text = (await jsonSchemaOf(t.db, Number(e.id), 1)) as string
      expect(JSON.parse(text).$id).toBe(`vpr:verana:vpr-x:cs:${e.id}`)
      expect(jcs(parseJson(text))).toBe(text)
    }
  })

  test('genesis-refused-invalid-schema: the seeding stops on schema 1', async () => {
    await expect(seed(1, synthetic('genesis-refused-invalid-schema').app_state, false)).rejects.toThrow(
      /credential schema 1/
    )
  })

  test('restart-entity-changes: only the changed schema gets an item; missing-schema is incomplete', async () => {
    const base = exportOf().app_state
    await seed(1, base, false)
    const before = (await items()).length
    await seed(500, base, true)
    expect((await items()).length).toBe(before)
    await seed(501, synthetic('genesis-restart-entity-changes').app_state, true)
    const added = (await items()).slice(before)
    expect(added.map((i) => i.entity_key)).toEqual(['1'])
    await expect(seed(502, synthetic('genesis-restart-missing-schema').app_state, true)).rejects.toThrow(/incomplete/)
  })
})
