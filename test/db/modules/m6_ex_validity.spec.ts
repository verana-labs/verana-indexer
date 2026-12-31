import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { buildRegistry } from '../../../src/core/registry'
import { defineModule, type Fields } from '../../../src/core/types'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { EXCHANGE_RECORD } from '../../../src/modules/ex/entities'
import exModule from '../../../src/modules/ex/index'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { blk, emptyBlocks, genesisDoc, MemorySource, SEC, T0, tx, vev } from '../../fixtures/core/apply/blocks'
import fxCore from '../../fixtures/modules_m1a/fx_core'
import { FX_DEFS, makeApplier, openStepDb } from '../core/apply/helpers'
import type { TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openStepDb([...FX_DEFS, CREDENTIAL_SCHEMA, VERIFIABLE_SERVICE, EXCHANGE_RECORD])
})
afterEach(async () => {
  await t.close()
})

const at = (n: number) => T0 + BigInt(n) * SEC
const iso = (ns: bigint): string => new Date(Number(ns / 1_000_000n)).toISOString()

const schemaFields = (period: number): Fields => ({
  id: 3,
  ecosystem_id: 1,
  created: T0,
  archived: false,
  issuer_grantor_accreditation_validity_period: 0,
  verifier_grantor_accreditation_validity_period: 0,
  issuer_accreditation_validity_period: 0,
  verifier_accreditation_validity_period: 0,
  holder_accreditation_validity_period: 0,
  issuer_onboarding_mode: 'ECOSYSTEM_VALIDATION_PROCESS',
  verifier_onboarding_mode: 'ECOSYSTEM_VALIDATION_PROCESS',
  verifier_credential_schema_ids: [],
  holder_onboarding_mode: 'PERMISSIONLESS',
  subject_kind: 'ORGANIZATION',
  presentation_mode: 'REQUIRED',
  credential_format: 'W3C',
  credential_anchoring: 'CREDENTIAL_ANCHORING_NO_DIGEST',
  presentation_validity_period: BigInt(period),
  pricing_asset_type: 'COIN',
  pricing_asset: 'uvna',
  digest_algorithm: 'sha256',
  root_accreditation_ids: [],
  json_schema_id: 'x',
  title: 'x',
  description: 'x',
  json_schema_digest_sri: 'x',
  ecs_kind: null,
  archived_at: null,
  modified: T0,
})

const serviceFields = (id: number): Fields => ({
  id,
  corporation_id: 4,
  vid: `vid${id}`,
  vs_account: '',
  msg_types: [],
  period: null,
  spend_limit: [],
  fee_spend_limit: [],
  created: T0,
  modified: T0,
})

// Seeds the schema and the two service entries, and stands in for the cs update
const seedFx = defineModule({
  name: 'cs',
  entities: [],
  seedAfter: [],
  skips: [],
  ticks: [],
  seed: () => [],
  handlers: {
    async 'cs/seed'(ctx) {
      await ctx.store.write(ctx.trx, CREDENTIAL_SCHEMA, 3, ctx.block.height, schemaFields(100))
      for (const id of [7, 8])
        await ctx.store.write(ctx.trx, VERIFIABLE_SERVICE, id, ctx.block.height, serviceFields(id))
    },
    async 'cs/update_credential_schema'(ctx) {
      await ctx.store.write(ctx.trx, CREDENTIAL_SCHEMA, 3, ctx.block.height, {
        presentation_validity_period: BigInt(ctx.event.attrs.presentation_validity_period),
      })
    },
  },
})

const seed = () => tx([vev('seed', {}, 0, { module: 'cs' })])
const update = (period: number) =>
  tx([
    vev('update_credential_schema', { schema_id: '3', presentation_validity_period: String(period) }, 0, {
      module: 'cs',
    }),
  ])
const present = (now: bigint, exchange: string) =>
  tx([
    vev(
      'credential_presentation',
      { exchange_id: exchange, schema_id: '3', issuer_vs_id: '7', verifier_vs_id: '8', now: iso(now) },
      0,
      { module: 'ac' }
    ),
  ])

const run = (blocks: ReturnType<typeof emptyBlocks>) =>
  makeApplier(t, new MemorySource(genesisDoc('test-1', 1, T0 - 5n * SEC), blocks), {
    registry: buildRegistry([fxCore, seedFx, exModule]),
  }).run()

const validUntil = async (exchange: string): Promise<string | null> => {
  const row = (await t.db('exchange_record_v').where({ exchange_id: exchange }).first()) as Record<string, unknown>
  return row.presentation_valid_until === null ? null : String(row.presentation_valid_until)
}

describe('presentation_valid_until over the order within a block', () => {
  test('L4028 L2400 a schema update after the presentation of the block does not apply to it, one before it does', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[0] = blk(1, at(0), { txs: [seed()] })
    const now = at(10)
    blocks[1] = blk(2, now, { txs: [present(now, 'before'), update(500), present(now, 'after')] })
    const result = await run(blocks)
    expect(result.error).toBeNull()
    expect(await validUntil('before')).toBe((now + 100n * SEC).toString())
    expect(await validUntil('after')).toBe((now + 500n * SEC).toString())
  })

  test('L4028 L2400 an update before the presentation applies to it, and a later update in the block does not change it', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[0] = blk(1, at(0), { txs: [seed()] })
    const now = at(20)
    blocks[1] = blk(2, now, { txs: [update(700), present(now, 'between'), update(900)] })
    const result = await run(blocks)
    expect(result.error).toBeNull()
    expect(await validUntil('between')).toBe((now + 700n * SEC).toString())
  })

  test('L4028 an update that makes the period 0s gives null for a later presentation of the block', async () => {
    const blocks = emptyBlocks(1, 2, T0)
    blocks[0] = blk(1, at(0), { txs: [seed()] })
    const now = at(30)
    blocks[1] = blk(2, now, { txs: [present(now, 'early'), update(0), present(now, 'late')] })
    await run(blocks)
    expect(await validUntil('early')).toBe((now + 100n * SEC).toString())
    expect(await validUntil('late')).toBeNull()
  })
})
