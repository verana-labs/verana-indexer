import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { compareAll, seedAll } from '../../../../src/core/genesis/seed'
import { buildRegistry } from '../../../../src/core/registry'
import type { GenesisInfo } from '../../../../src/core/types'
import co from '../../../../src/modules/co'
import cs from '../../../../src/modules/cs'
import { jsonSchemaOf } from '../../../../src/modules/cs/json_store'
import ec from '../../../../src/modules/ec'
import vs from '../../../../src/modules/vs'
import { blockCtx, openTestDb, type TestDb } from '../../core/harness'

const SEC = BigInt(1_000_000_000)
const GENESIS_TIME = BigInt(1764597200) * SEC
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
const entry = (id: number, jsonSchema: string) => ({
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
})
const state = (entries: unknown[]) => ({
  cs: { params, credential_schemas: entries, schema_counter: String(entries.length) },
})
const doc = (title: string): string =>
  `{"title":"${title}","description":"d","$schema":"https://json-schema.org/draft/2020-12/schema"}`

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

describe('RV A1: a stored $id is never overwritten', () => {
  test('a schema created under chain-2 (event string) is untouched by the restart under chain-3', async () => {
    await seed(1, state([entry(1, doc('A'))]), false)
    // schema 2 as the create event of segment 2 stores it: the $id carries the chain id of that segment
    await seed(5, state([entry(1, doc('A')), entry(2, doc('B'))]), true, { chainId: 'chain-2', vprId: 'chain-2' })
    const stored = (await jsonSchemaOf(t.db, 2, 5)) as string
    expect(JSON.parse(stored).$id).toBe('vpr:verana:chain-2:cs:2')
    const before = (await items()).length
    // restart 2: the node re-ids every schema under chain-3; the indexer keeps vpr id chain-1
    const exported = [entry(1, doc('A')), entry(2, stored.replace('chain-2', 'chain-3'))]
    await seed(9, state(exported), true, { chainId: 'chain-3', vprId: 'chain-1' })
    expect(await jsonSchemaOf(t.db, 2, 9)).toBe(stored)
    expect((await items()).length).toBe(before)
  })
})
