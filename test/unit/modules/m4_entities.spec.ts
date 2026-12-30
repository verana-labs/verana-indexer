import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef } from '../../../src/core/types'
import { DE_FOREIGN_EVENTS } from '../../../src/modules/_pending/foreign'
import { CORPORATION } from '../../../src/modules/co/entities'
import {
  DE_ENTITIES,
  DELEGATE_AUTHORIZATION,
  FEE_GRANT,
  SPONSOR_FAILURE,
  SPONSORSHIP,
} from '../../../src/modules/de/entities'
import { IGNORED_EVENTS } from '../../../src/modules/de/ignored'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { loadFieldRegistry } from '../../helper/registry_shape'

const field = (def: EntityDef, name: string) => def.fields.find((f) => f.name === name)
const MARKERS = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']
// the persisted fields apart from the deletion markers
const names = (def: EntityDef) =>
  persistedFields(def)
    .map((f) => f.name)
    .filter((n) => !MARKERS.includes(n))

const SEC = 1_000_000_000n

describe('M4 entity definitions', () => {
  test('each def has a valid table, unique persisted columns and DDL', () => {
    for (const def of DE_ENTITIES) {
      const columns = persistedFields(def).map((f) => f.name)
      expect(new Set(columns).size).toBe(columns.length)
      expect(entityTableSql(def)[0]).toContain(`CREATE TABLE "${def.table}_v"`)
    }
    expect(new Set(DE_ENTITIES.map((d) => d.table)).size).toBe(DE_ENTITIES.length)
    expect(new Set(DE_ENTITIES.map((d) => d.type)).size).toBe(DE_ENTITIES.length)
  })

  test('the keys are the composite pairs, reused after a delete, and the failure id', () => {
    expect(DELEGATE_AUTHORIZATION.key).toEqual({
      kind: 'composite',
      parts: ['corporation_id', 'delegate'],
      reusable: true,
    })
    expect(FEE_GRANT.key).toEqual({ kind: 'composite', parts: ['grantor_corporation_id', 'grantee'], reusable: true })
    expect(SPONSORSHIP.key).toEqual({
      kind: 'composite',
      parts: ['sponsor_corporation_id', 'sponsored_corporation_id'],
      reusable: true,
    })
    expect(SPONSOR_FAILURE.key).toEqual({ kind: 'chain_id', parts: ['id'], reusable: false })
  })

  test('the three keyed entities are deleted and seeded, the failure log is neither', () => {
    for (const def of [DELEGATE_AUTHORIZATION, FEE_GRANT, SPONSORSHIP]) {
      expect(def.deletable).toBe(true)
      expect(def.seeded).toBe(true)
    }
    expect(SPONSOR_FAILURE.deletable).toBe(false)
    expect(SPONSOR_FAILURE.seeded).toBeFalsy()
  })

  test('none of them has a modified field', () => {
    for (const def of DE_ENTITIES) expect(field(def, 'modified')).toBeUndefined()
  })

  test('the entity key parsers take the composite keys and the id', () => {
    const a = 'verana1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqkq6qqs'
    expect(() => KEY_PARSERS.DELEGATE_AUTHORIZATION('3')).toThrow()
    expect(() => KEY_PARSERS.DELEGATE_AUTHORIZATION('x/y')).toThrow()
    expect(KEY_PARSERS.SPONSORSHIP('3/4')).toBe('3/4')
    expect(() => KEY_PARSERS.SPONSORSHIP('3')).toThrow()
    expect(KEY_PARSERS.SPONSOR_FAILURE('9')).toBe('9')
    expect(typeof KEY_PARSERS.FEE_GRANT).toBe('function')
    expect(a.length).toBeGreaterThan(0)
    for (const def of DE_ENTITIES) expect((SERVED_TYPES as readonly string[]).includes(def.type)).toBe(true)
  })

  test('the delegate authorization keeps what its list filters and its fields need', () => {
    expect(names(DELEGATE_AUTHORIZATION)).toEqual([
      'corporation_id',
      'delegate',
      'msg_types',
      'spend_limit',
      'expiration',
      'period',
      'accepted_cgf_version',
      'granted_at',
      'granted_height',
    ])
    expect(DELEGATE_AUTHORIZATION.hidden).toEqual(['granted_at', 'granted_height'])
    for (const n of ['expiration', 'period']) expect(field(DELEGATE_AUTHORIZATION, n)?.nullable).toBe(true)
    for (const n of ['remaining_spend']) expect(field(DELEGATE_AUTHORIZATION, n)?.kind).toBe('proxied')
    for (const n of ['id', 'available_spend', 'cgf_accepted', 'delegate_status', 'fee_grant', 'expired'])
      expect(field(DELEGATE_AUTHORIZATION, n)?.kind).toBe('derived')
  })

  test('an accepted version of 0 renders null, any other the number', () => {
    const f = field(DELEGATE_AUTHORIZATION, 'accepted_cgf_version')
    expect(f?.encode(0)).toBeNull()
    expect(f?.encode('0')).toBeNull()
    expect(f?.encode(null)).toBeNull()
    expect(f?.encode(3)).toBe(3)
    expect(f?.encode('4')).toBe(4)
  })

  test('times keep their sub-second part and periods are seconds', () => {
    const exp = field(DELEGATE_AUTHORIZATION, 'expiration')
    expect(exp?.encode(1_800_000_000n * SEC + 5n)).toBe('2027-01-15T08:00:00.000000005Z')
    expect(field(SPONSORSHIP, 'created')?.encode(1_800_000_000n * SEC)).toBe('2027-01-15T08:00:00Z')
    expect(field(SPONSORSHIP, 'period')?.encode(3600n)).toBe('3600s')
    expect(field(SPONSORSHIP, 'period')?.encode(null)).toBeNull()
  })

  test('the fee grant has the kind and the allowed urls as columns and the allowance proxied', () => {
    expect(names(FEE_GRANT)).toEqual([
      'kind',
      'grantor_corporation_id',
      'grantee',
      'msg_types',
      'allowed_msg_type_urls',
      'spend_limit',
      'expiration',
      'period',
      'granted_at',
      'granted_height',
    ])
    expect(field(FEE_GRANT, 'allowed_msg_type_urls')?.nullable).toBe(true)
    expect(field(FEE_GRANT, 'allowance')?.kind).toBe('proxied')
    expect(field(FEE_GRANT, 'allowance_present')?.kind).toBe('derived')
  })

  test('the sponsorship keeps the last raise as nullable columns', () => {
    expect(names(SPONSORSHIP)).toEqual([
      'sponsor_corporation_id',
      'sponsored_corporation_id',
      'msg_types',
      'spend_limit',
      'expiration',
      'period',
      'covers_fees',
      'fee_spend_limit',
      'created',
      'last_raised_at',
      'last_raised_height',
    ])
    for (const n of ['last_raised_at', 'last_raised_height']) expect(field(SPONSORSHIP, n)?.nullable).toBe(true)
    expect(field(SPONSORSHIP, 'remaining_spend')?.kind).toBe('proxied')
  })

  test('the failure row stores its time in time_ns and the batch columns', () => {
    expect(persistedFields(SPONSOR_FAILURE).map((f) => f.name)).toEqual([
      'id',
      'sponsor_corporation_id',
      'sponsored_corporation_id',
      'msg_type',
      'totals',
      'origin',
      'height',
      'time',
      'tx_hash',
      'msg_index',
      'proposal_id',
      'msg',
      'msg_type_url',
    ])
    expect(field(SPONSOR_FAILURE, 'time')?.column).toBe('time_ns')
  })

  test('the stored and derived fields are those of the field registry, apart from the listed exceptions', () => {
    const registry = loadFieldRegistry()
    // kept as columns although the spec derives them; proxied-cond is a stored value the route may proxy
    const keptStored: Record<string, string[]> = {
      DelegateAuthorization: ['granted_at', 'granted_height'],
      FeeGrant: ['kind', 'allowed_msg_type_urls', 'granted_at', 'granted_height'],
      Sponsorship: ['last_raised_at', 'last_raised_height'],
    }
    const objects: [string, EntityDef][] = [
      ['DelegateAuthorization', DELEGATE_AUTHORIZATION],
      ['FeeGrant', FEE_GRANT],
      ['Sponsorship', SPONSORSHIP],
      ['SponsorFailure', SPONSOR_FAILURE],
    ]
    for (const [object, def] of objects) {
      for (const row of registry.get(object) ?? []) {
        if (row.owner !== 'M4' || row.kind === 'item' || row.field.includes('.')) continue
        const expected = keptStored[object]?.includes(row.field)
          ? 'stored'
          : row.kind === 'proxied-cond'
            ? 'stored'
            : row.kind
        expect({ object, field: row.field, kind: field(def, row.field)?.kind }).toEqual({
          object,
          field: row.field,
          kind: expected,
        })
      }
    }
  })

  test('the corporation and service fields M4 owns are declared derived', () => {
    for (const n of ['sponsorship_active', 'delegate_count']) expect(field(CORPORATION, n)?.kind).toBe('derived')
    expect(field(CORPORATION, 'sponsor_corporation_id')?.kind).toBe('stored')
    expect(field(VERIFIABLE_SERVICE, 'fee_allowance')?.kind).toBe('derived')
  })
})

describe('the de module', () => {
  test('registers its parameters, the four entities, the slot handlers, the tx router, the tick and its seed order', async () => {
    const registry = await loadRegistry()
    const de = registry.modules.find((m) => m.name === 'de')
    expect(de?.entities.map((e) => e.type)).toEqual([
      'MODULE_PARAMS',
      'DELEGATE_AUTHORIZATION',
      'FEE_GRANT',
      'SPONSORSHIP',
      'SPONSOR_FAILURE',
    ])
    expect(Object.keys(de?.handlers ?? {}).sort()).toEqual([
      'co/set_sponsor',
      'de/grant_delegate_authorization',
      'de/grant_fee_allowance',
      'de/grant_sponsorship',
      'de/revoke_delegate_authorization',
      'de/revoke_fee_allowance',
      'de/revoke_sponsorship',
      'de/revoke_vs_account_authorization',
      'de/set_vs_account_authorization',
      'de/sponsor_could_not_pay',
      'de/update_module_parameters',
      'feegrant/revoke_feegrant',
      'feegrant/set_feegrant',
      'feegrant/update_feegrant',
      'feegrant/use_feegrant',
      'gf/accept_corporation_governance_framework',
      'sdk/tx',
    ])
    expect(de?.ticks.map((t) => t.name)).toEqual(['feegrant_slot_expiry'])
    expect(de?.seedAfter).toEqual(['co', 'vs'])
  })

  test('A14 prune_feegrant is skipped, update_feegrant is handled at any origin and changes no slot', async () => {
    const registry = await loadRegistry()
    expect(IGNORED_EVENTS).toEqual(['feegrant/prune_feegrant'])
    expect(registry.skips.has('feegrant/prune_feegrant')).toBe(true)
    expect(registry.handlers.has('feegrant/update_feegrant')).toBe(true)
    expect(registry.skips.has('feegrant/update_feegrant')).toBe(false)
  })

  test('the events the de module handles for co and gf are skipped by de until it does', async () => {
    const registry = await loadRegistry()
    const de = registry.modules.find((m) => m.name === 'de')
    for (const key of DE_FOREIGN_EVENTS) {
      if (key in (de?.handlers ?? {})) expect(de?.skips).not.toContain(key)
      else expect(de?.skips).toContain(key)
      const owner = registry.modules.find((m) => m.name === key.split('/')[0])
      expect(owner?.skips).not.toContain(key)
    }
  })
})
