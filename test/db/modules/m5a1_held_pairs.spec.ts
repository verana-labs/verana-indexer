import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { entriesUnderEcosystem, partiesOfEcosystems, schemasOfCorporation } from '../../../src/api/participants/live'
import { listMigrationFiles } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const view = { current: true, height: 1000 } as never

let t: Awaited<ReturnType<typeof openEmptyDb>>

const ROLES = "(ARRAY['ISSUER','VERIFIER','ISSUER_GRANTOR','VERIFIER_GRANTOR','ECOSYSTEM','HOLDER'])[1 + n % 6]"

beforeAll(async () => {
  t = await openEmptyDb()
  for (const f of listMigrationFiles(dir, '.ts')) await (await import(path.join(dir, f.slice(0, -3)))).up(t.db)
  await t.db.raw(`INSERT INTO verifiable_service_v (entry_id, valid_from, id, corporation_id, vid, vs_account, msg_types, spend_limit, fee_spend_limit, created, modified)
    SELECT n, 1, n, 1 + (n * 7 % 500), 'did:web:s' || n, '', '{}', '[]', '[]', 1, 1 FROM generate_series(1, 10000) n`)
  await t.db.raw(`INSERT INTO ecosystem_v (entry_id, valid_from, id, vs_id, created, archived, language, active_version, modified)
    SELECT n, 1, n, n, 1, false, 'en', 1, 1 FROM generate_series(1, 100) n`)
  await t.db.raw(`INSERT INTO credential_schema_v (entry_id, valid_from, id, ecosystem_id, created, archived,
      issuer_grantor_accreditation_validity_period, verifier_grantor_accreditation_validity_period, issuer_accreditation_validity_period,
      verifier_accreditation_validity_period, holder_accreditation_validity_period, issuer_onboarding_mode, verifier_onboarding_mode,
      verifier_credential_schema_ids, holder_onboarding_mode, subject_kind, presentation_mode, credential_format, credential_anchoring,
      presentation_validity_period, pricing_asset_type, pricing_asset, digest_algorithm, root_accreditation_ids, json_schema_id, title,
      description, json_schema_digest_sri, modified)
    SELECT n, 1, n, 1 + n % 100, 1, false, 0, 0, 0, 0, 0, 'x', 'x', '{}', 'x', 'x', 'x', 'x', 'x', 0, 'x', 'x', 'x', '{}', 'x', 't', 'd', 'x', 1
    FROM generate_series(1, 2000) n`)
  await t.db.raw(`INSERT INTO accreditation_v (entry_id, valid_from, id, schema_id, role, vs_id, created, validation_fees, issuance_fees,
      verification_fees, onboarding_state, onboarding_last_state_change, onboarding_fees, onboarding_deposit, onboarding_funding_account,
      onboarding_summary_digest, issuance_fee_discount, verification_fee_discount, modified)
    SELECT n, 1, n, 1 + n * 13 % 2000, ${ROLES}, 1 + n * 31 % 10000, 1, 0, 0, 0, 'VALIDATED', 1, 0, 0, '', '', 0, 0, 1
    FROM generate_series(1, 30000) n`)
  await t.db.raw(`INSERT INTO participation_trust_deposit_v (entry_id, valid_from, vs_id, schema_id, role, tu, fiat_cost, unrepaid_slash,
      unrepaid_fiat, slash_count, excluded, accreditation_ids)
    SELECT n, 1, 1 + n * 17 % 10000, 1 + n * 7 % 2000, ${ROLES}, 1, 1, 0, 0, 0, false, '{}'
    FROM generate_series(1, 90000) n`)
  for (const table of [
    'accreditation_v',
    'participation_trust_deposit_v',
    'verifiable_service_v',
    'credential_schema_v',
  ])
    await t.db.raw('VACUUM (ANALYZE, FREEZE) ??', [table])
}, 120000)

afterAll(async () => {
  await t?.close()
})

const planOf = async (text: string, bindings: (string | number)[]): Promise<string> => {
  let rows: Record<string, string>[] = []
  await t.db.transaction(async (trx: Knex.Transaction) => {
    await trx.raw('SET LOCAL enable_seqscan = off')
    await trx.raw('SET LOCAL enable_bitmapscan = off')
    rows = (await trx.raw(`EXPLAIN ${text}`, bindings)).rows
  })
  return rows.map((r) => r['QUERY PLAN']).join('\n')
}

// Scans of the two held tables that no index condition limits
const unlimitedScans = (plan: string): string[] => {
  const nodes = plan.split(/\n\s*->\s*/)
  return nodes
    .filter((n) => /\bon (accreditation_v|participation_trust_deposit_v)\b/.test(n.split('\n')[0]))
    .filter((n) => !/Index Cond:/.test(n))
    .map((n) => n.split('\n')[0])
}

describe('held pairs', () => {
  test('the parties of an ecosystem scan the held tables only by the schemas of the ecosystem', async () => {
    const q = partiesOfEcosystems(view, ['5'])
    expect(unlimitedScans(await planOf(q.text, q.bindings))).toEqual([])
  })

  test('the entries under an ecosystem scan the held tables only by its schemas', async () => {
    const q = entriesUnderEcosystem(view, 5n)
    expect(unlimitedScans(await planOf(q.text, q.bindings))).toEqual([])
  })

  test('the schemas of a corporation scan the held tables only by the entries it owns', async () => {
    const q = schemasOfCorporation(view, 12n)
    expect(unlimitedScans(await planOf(q.text, q.bindings))).toEqual([])
  })
})
