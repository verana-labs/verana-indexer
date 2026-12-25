import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles } from '../../../../src/common/utils/migrations'
import { PARTY_COUNT_TABLE, partyCountsFromRows, syncPartyCounts } from '../../../../src/modules/ec/party_count'
import { openEmptyDb } from '../../core/harness'

const migrations = path.join(process.cwd(), 'src', 'migrations')

const kept = async (db: Knex): Promise<Map<number, number>> =>
  new Map(
    ((await db(PARTY_COUNT_TABLE).select('ecosystem_id', 'parties')) as { ecosystem_id: string; parties: number }[])
      .filter((r) => r.parties > 0)
      .map((r) => [Number(r.ecosystem_id), r.parties])
  )

const rebuilt = async (db: Knex): Promise<Map<number, number>> =>
  new Map([...(await db.transaction((trx) => partyCountsFromRows(trx)))].filter(([, n]) => n > 0))

describe('the kept party count follows the rows', () => {
  let t: Awaited<ReturnType<typeof openEmptyDb>>

  beforeAll(async () => {
    t = await openEmptyDb()
    for (const f of listMigrationFiles(migrations, '.ts'))
      await (await import(path.join(migrations, f.slice(0, -3)))).up(t.db)
  })
  afterAll(async () => {
    await t?.close()
  })

  const service = (id: number, corporation: number, from: number) =>
    t.db.raw(
      `INSERT INTO verifiable_service_v (entry_id, valid_from, id, corporation_id, vid, vs_account, msg_types, spend_limit, fee_spend_limit, created, modified)
       VALUES (?, ?, ?, ?, ?, '', '{}', '[]', '[]', 1, 1)`,
      [id, from, id, corporation, `did:web:s${id}`]
    )
  const ecosystem = (id: number, vs: number, from: number) =>
    t.db.raw(
      `INSERT INTO ecosystem_v (entry_id, valid_from, id, vs_id, created, archived, language, active_version, modified)
       VALUES (?, ?, ?, ?, 1, false, 'en', 1, 1)`,
      [id, from, id, vs]
    )
  const schema = (id: number, eco: number, from: number) =>
    t.db.raw(
      `INSERT INTO credential_schema_v (entry_id, valid_from, id, ecosystem_id, created, archived,
        issuer_grantor_accreditation_validity_period, verifier_grantor_accreditation_validity_period, issuer_accreditation_validity_period,
        verifier_accreditation_validity_period, holder_accreditation_validity_period, issuer_onboarding_mode, verifier_onboarding_mode,
        verifier_credential_schema_ids, holder_onboarding_mode, subject_kind, presentation_mode, credential_format, credential_anchoring,
        presentation_validity_period, pricing_asset_type, pricing_asset, digest_algorithm, root_accreditation_ids, json_schema_id, title,
        description, json_schema_digest_sri, modified)
       VALUES (?, ?, ?, ?, 1, false, 0, 0, 0, 0, 0, 'x', 'x', '{}', 'x', 'x', 'x', 'x', 'x', 0, 'x', 'x', 'x', '{}', 'x', 't', 'd', 'x', 1)`,
      [id, from, id, eco]
    )
  const accreditation = (id: number, schemaId: number, vs: number, deleted: boolean, from: number) =>
    t.db.raw(
      `INSERT INTO accreditation_v (entry_id, valid_from, id, schema_id, role, vs_id, created, validation_fees, issuance_fees,
        verification_fees, onboarding_state, onboarding_last_state_change, onboarding_fees, onboarding_deposit, onboarding_funding_account,
        onboarding_summary_digest, issuance_fee_discount, verification_fee_discount, modified, deleted)
       VALUES (?, ?, ?, ?, 'ISSUER', ?, 1, 0, 0, 0, 'VALIDATED', 1, 0, 0, '', '', 0, 0, 1, ?)`,
      [id, from, id, schemaId, vs, deleted]
    )
  const deposit = (id: number, schemaId: number, vs: number, deleted: boolean, from: number) =>
    t.db.raw(
      `INSERT INTO participation_trust_deposit_v (entry_id, valid_from, vs_id, schema_id, role, tu, fiat_cost, unrepaid_slash,
        unrepaid_fiat, slash_count, excluded, accreditation_ids, deleted)
       VALUES (?, ?, ?, ?, 'HOLDER', 1, 1, 0, 0, 0, false, '{}', ?)`,
      [id, from, vs, schemaId, deleted]
    )
  // a new version of a row: the old one closes at the height
  const supersede = (table: string, id: number, height: number) =>
    t.db.raw(`UPDATE ${table} SET valid_to = ? WHERE entry_id = ? AND valid_to IS NULL`, [height, id])
  const step = async (height: number): Promise<void> => {
    await t.db.transaction((trx) => syncPartyCounts(trx, height))
    expect(await kept(t.db)).toEqual(await rebuilt(t.db))
  }

  test('counts from the rows after each block of a small history', async () => {
    // controller corporation 1; services 11..14 of corporations 2, 2, 3, 1
    await service(10, 1, 1)
    for (const [id, corp] of [
      [11, 2],
      [12, 2],
      [13, 3],
      [14, 1],
    ])
      await service(id, corp, 1)
    await ecosystem(1, 10, 1)
    await schema(1, 1, 1)
    await schema(2, 1, 1)
    await step(1)
    expect(await kept(t.db)).toEqual(new Map())

    await accreditation(1, 1, 11, false, 2)
    await deposit(2, 2, 12, false, 2)
    await step(2)
    expect(await kept(t.db)).toEqual(new Map([[1, 1]]))

    await accreditation(3, 1, 13, false, 3)
    await accreditation(4, 2, 14, false, 3)
    await step(3)
    expect(await kept(t.db)).toEqual(new Map([[1, 2]]))

    // a held pair is deleted: the corporation stays through the other service
    await supersede('accreditation_v', 1, 4)
    await accreditation(1, 1, 11, true, 4)
    await step(4)
    expect(await kept(t.db)).toEqual(new Map([[1, 2]]))

    // the deposit goes: corporation 2 leaves
    await supersede('participation_trust_deposit_v', 2, 5)
    await deposit(2, 2, 12, true, 5)
    await step(5)
    expect(await kept(t.db)).toEqual(new Map([[1, 1]]))

    // a service moves to the controller's corporation
    await supersede('verifiable_service_v', 13, 6)
    await service(13, 1, 6)
    await step(6)
    expect(await kept(t.db)).toEqual(new Map())

    // the controller changes to a service of corporation 3
    await supersede('verifiable_service_v', 13, 7)
    await service(13, 3, 7)
    await supersede('ecosystem_v', 1, 7)
    await ecosystem(1, 13, 7)
    await step(7)
    expect(await kept(t.db)).toEqual(await rebuilt(t.db))

    // a block that writes nothing leaves the table as it is
    await step(8)
  })
})
