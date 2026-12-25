import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { genesisSource } from '../../../src/core/activity/item_writer'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef, Fields } from '../../../src/core/types'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { DELEGATE_AUTHORIZATION, FEE_GRANT, SPONSORSHIP } from '../../../src/modules/de/entities'
import { DIGEST } from '../../../src/modules/di/entities'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { ECOSYSTEM_BAR } from '../../../src/modules/td/bars'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { SEC, T0 } from '../../fixtures/core/apply/blocks'
import { account } from '../../unit/modules/de/helpers'
import { blockCtx, openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [])
})
afterEach(async () => {
  await t.close()
})

const GRANTEE = account(3)
const LIVE_AT = 5
const RESTART_AT = 10
const MARKER: Fields = {
  deleted: true,
  deleted_at: T0 + BigInt(RESTART_AT) * SEC,
  deleted_height: RESTART_AT,
  end_reason: 'GENESIS_REMOVED',
  deleted_tx_hash: null,
}

// A row with every required column set, empty
function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = {
    int8: 0n,
    numeric: 0n,
    int4: 0,
    bool: false,
    text: '',
    'int8[]': [],
    'text[]': [],
  }
  const out: Fields = {}
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  if (persistedFields(def).some((f) => f.name === 'modified')) out.modified = 0n
  return { ...out, ...set }
}

// A live entry written before the restart, then the removal item the restart writes
async function remove(def: EntityDef, id: number, key: string, live: Fields) {
  return t.db.transaction(async (trx) => {
    await t.store.newEntry(trx, def, key)
    await t.store.write(trx, def, id, LIVE_AT, blankRow(def, live))
    const ctx = blockCtx(t, trx, RESTART_AT, T0 + BigInt(RESTART_AT) * SEC)
    const item = await t.items.emit(genesisSource(ctx, RESTART_AT, ctx.block.timeNs), def, id, key, MARKER)
    await t.items.flush(trx)
    return item
  })
}

async function services(): Promise<void> {
  await t.db.transaction(async (trx) => {
    for (const [id, corporation] of [
      [25, 7],
      [28, 9],
    ]) {
      await t.store.newEntry(trx, VERIFIABLE_SERVICE, String(id))
      await t.store.write(
        trx,
        VERIFIABLE_SERVICE,
        id,
        1,
        blankRow(VERIFIABLE_SERVICE, { id, corporation_id: corporation, vs_account: id === 28 ? GRANTEE : '' })
      )
    }
  })
}

describe('a removal item written at a restart routes by the entity it removed', () => {
  test('an accreditation links its service entry, its validator service entry and their owners', async () => {
    await services()
    await t.db.transaction(async (trx) => {
      await t.store.newEntry(trx, ACCREDITATION, '19')
      await t.store.write(
        trx,
        ACCREDITATION,
        19,
        1,
        blankRow(ACCREDITATION, { id: 19, vs_id: 25, onboarding_state: 'PENDING' })
      )
    })
    const item = await remove(ACCREDITATION, 2, '21', {
      id: 21,
      vs_id: 28,
      validator_accreditation_id: 19,
      onboarding_state: 'PENDING',
    })
    expect(item.routing).toMatchObject({ vsIds: [25, 28], corporationIds: [7, 9], network: false })
  })

  test('a delegate authorization links every entry of its corporation and the delegate account', async () => {
    const item = await remove(DELEGATE_AUTHORIZATION, 1, `7/${GRANTEE}`, { corporation_id: 7, delegate: GRANTEE })
    expect(item.routing).toMatchObject({ corporationIds: [7], corpAll: true, accounts: [GRANTEE], network: false })
  })

  test('a fee grant links its corporation, the grantee account and the services of the grantee', async () => {
    await services()
    const item = await remove(FEE_GRANT, 1, `7/${GRANTEE}`, { grantor_corporation_id: 7, grantee: GRANTEE })
    expect(item.routing).toMatchObject({
      corporationIds: [7],
      corpAll: true,
      vsIds: [28],
      accounts: [GRANTEE],
      network: false,
    })
  })

  test('a sponsorship links the sponsor and the sponsored corporation', async () => {
    const item = await remove(SPONSORSHIP, 1, '7/9', { sponsor_corporation_id: 7, sponsored_corporation_id: 9 })
    expect(item.routing).toMatchObject({ corporationIds: [7, 9], corpAll: true, network: false })
  })

  test('a digest links its service entry and the owner', async () => {
    await services()
    const item = await remove(DIGEST, 1, 'abc', { digest: 'abc', vs_id: 25, source: 'GENESIS' })
    expect(item.routing).toMatchObject({ vsIds: [25], corporationIds: [7], network: false })
  })

  test('a bar links the service entry of its ecosystem and the barred corporation', async () => {
    await services()
    await t.db.transaction(async (trx) => {
      await t.store.newEntry(trx, ECOSYSTEM, '4')
      await t.store.write(trx, ECOSYSTEM, 4, 1, blankRow(ECOSYSTEM, { id: 4, vs_id: 25 }))
    })
    const item = await remove(ECOSYSTEM_BAR, 1, '4/9', { ecosystem_id: 4, corporation_id: 9, participations: [] })
    expect(item.routing).toMatchObject({ vsIds: [25], corporationIds: [9], network: false })
  })

  test('a participation deposit links its service entry and the owner', async () => {
    await services()
    const item = await remove(PARTICIPATION_TRUST_DEPOSIT, 1, '28/3/ISSUER', {
      vs_id: 28,
      schema_id: 3,
      role: 'ISSUER',
    })
    expect(item.routing).toMatchObject({ vsIds: [28], corporationIds: [9], network: false })
  })

  test('the item still has an empty previous', async () => {
    const item = await remove(SPONSORSHIP, 1, '7/9', { sponsor_corporation_id: 7, sponsored_corporation_id: 9 })
    expect(item.previous).toEqual({})
    expect(item.origin).toBe('GENESIS')
  })
})
