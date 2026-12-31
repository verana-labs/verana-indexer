import { toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, OWN_HISTORY_TYPES, SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef } from '../../../src/core/types'
import { CORPORATION } from '../../../src/modules/co/entities'
import { CREDENTIAL_SCHEMA, idList } from '../../../src/modules/cs/entities'
import { CS_ENUMS, enumName, PRICING_ASSET_TYPES, pricingAssetType } from '../../../src/modules/cs/enums'
import { ECOSYSTEM } from '../../../src/modules/ec/entities'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { isIsoCurrency, isValidAsset, isValidDenom } from '../../../src/modules/xr/assets'
import { EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION } from '../../../src/modules/xr/entities'
import { loadFieldRegistry } from '../../helper/registry_shape'

const DEFS: EntityDef[] = [ECOSYSTEM, CREDENTIAL_SCHEMA, EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION]

// Derived by the spec and kept as columns, so that a list page and its filters need no item scan
const KEPT: Record<string, string[]> = {
  Ecosystem: ['archived_at', 'creation_fee'],
  CredentialSchema: [
    'json_schema_id',
    'title',
    'description',
    'json_schema_digest_sri',
    'ecs_kind',
    'archived_at',
    'creation_fee',
  ],
  ExchangeRate: ['last_feeder', 'created_at', 'created_height'],
  ExchangeRateAuthorization: ['granted_at', 'granted_height', 'last_update_at', 'last_update_height'],
}
// Stored by the spec, held outside the version rows
const SIDE: Record<string, string[]> = { CredentialSchema: ['json_schema'] }

const BY_OBJECT: [string, EntityDef][] = [
  ['Ecosystem', ECOSYSTEM],
  ['CredentialSchema', CREDENTIAL_SCHEMA],
  ['ExchangeRate', EXCHANGE_RATE],
  ['ExchangeRateAuthorization', EXCHANGE_RATE_AUTHORIZATION],
]

describe('M3a entity definitions', () => {
  test('each def has a valid table, unique persisted columns and DDL', () => {
    for (const def of DEFS) {
      const columns = persistedFields(def).map((f) => f.name)
      expect(new Set(columns).size).toBe(columns.length)
      expect(entityTableSql(def)[0]).toContain(`CREATE TABLE "${def.table}_v"`)
    }
    expect(new Set(DEFS.map((d) => d.table)).size).toBe(DEFS.length)
    expect(new Set(DEFS.map((d) => d.type)).size).toBe(DEFS.length)
  })

  test('ecosystems, schemas and rates are keyed by the on-chain id and never deleted; an authorization row reuses its key', () => {
    for (const def of [ECOSYSTEM, CREDENTIAL_SCHEMA, EXCHANGE_RATE]) {
      expect(def.key).toEqual({ kind: 'chain_id', parts: ['id'], reusable: false })
      expect(def.deletable).toBe(false)
    }
    expect(EXCHANGE_RATE_AUTHORIZATION.key).toEqual({ kind: 'composite', parts: ['xr_id', 'feeder'], reusable: true })
    expect(EXCHANGE_RATE_AUTHORIZATION.deletable).toBe(true)
    const names = persistedFields(EXCHANGE_RATE_AUTHORIZATION).map((f) => f.name)
    for (const marker of ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash'])
      expect(names).toContain(marker)
  })

  test('the entity types are those of the history methods, with the key format of the authorization', () => {
    const own: readonly string[] = OWN_HISTORY_TYPES
    const served: readonly string[] = SERVED_TYPES
    for (const type of ['ECOSYSTEM', 'CREDENTIAL_SCHEMA', 'EXCHANGE_RATE']) expect(own.includes(type)).toBe(true)
    expect(served.includes('EXCHANGE_RATE_AUTHORIZATION')).toBe(true)
    expect(ECOSYSTEM.type).toBe('ECOSYSTEM')
    expect(CREDENTIAL_SCHEMA.type).toBe('CREDENTIAL_SCHEMA')
    expect(EXCHANGE_RATE.type).toBe('EXCHANGE_RATE')
    expect(EXCHANGE_RATE_AUTHORIZATION.type).toBe('EXCHANGE_RATE_AUTHORIZATION')
    const feeder = toBech32('verana', new Uint8Array(20).fill(7))
    expect(KEY_PARSERS.EXCHANGE_RATE_AUTHORIZATION(`7/${feeder}`)).toBe(`7/${feeder}`)
    expect(() => KEY_PARSERS.EXCHANGE_RATE_AUTHORIZATION('7')).toThrow()
  })

  test('the fields of the registry rows owned by M3a are declared with the same kind, or kept as columns', () => {
    const registry = loadFieldRegistry()
    for (const [object, def] of BY_OBJECT) {
      const persisted = new Set(persistedFields(def).map((f) => f.name))
      for (const row of registry.get(object) ?? []) {
        if (row.owner !== 'M3a' || row.field.includes('.')) continue
        const f = def.fields.find((x) => x.name === row.field)
        const kept = KEPT[object]?.includes(row.field) ?? false
        const side = SIDE[object]?.includes(row.field) ?? false
        if (f === undefined) {
          // DeletedMarker columns are the store's
          expect({ object, field: row.field, marker: row.kind === 'item' && persisted.has(row.field) }).toEqual({
            object,
            field: row.field,
            marker: true,
          })
          continue
        }
        // the entry id is the authorization row id
        const want = kept ? 'stored' : side ? 'derived' : row.kind
        expect({ object, field: row.field, kind: f.kind }).toEqual({ object, field: row.field, kind: want })
      }
    }
  })

  test('the kept columns and the side field are what the lists say', () => {
    for (const [object, def] of BY_OBJECT) {
      for (const name of KEPT[object] ?? []) expect(persistedFields(def).some((f) => f.name === name)).toBe(true)
      for (const name of SIDE[object] ?? []) expect(persistedFields(def).some((f) => f.name === name)).toBe(false)
    }
  })

  test('modified is the item field of ecosystems and schemas alone', () => {
    for (const def of [ECOSYSTEM, CREDENTIAL_SCHEMA]) {
      expect(def.fields.find((f) => f.name === 'modified')).toMatchObject({ kind: 'item', nullable: false })
    }
    for (const def of [EXCHANGE_RATE, EXCHANGE_RATE_AUTHORIZATION])
      expect(def.fields.some((f) => f.name === 'modified')).toBe(false)
  })

  test('the completed fields of M2 are declared: ecosystem_ids and controlled_ecosystem_ids', () => {
    expect(VERIFIABLE_SERVICE.fields.find((f) => f.name === 'ecosystem_ids')).toMatchObject({ kind: 'derived' })
    expect(CORPORATION.fields.find((f) => f.name === 'controlled_ecosystem_ids')).toMatchObject({ kind: 'derived' })
    expect(persistedFields(VERIFIABLE_SERVICE).some((f) => f.name === 'ecosystem_ids')).toBe(false)
    expect(persistedFields(CORPORATION).some((f) => f.name === 'controlled_ecosystem_ids')).toBe(false)
  })

  test('fields of later milestones are not declared', () => {
    const names = new Set(ECOSYSTEM.fields.map((f) => f.name))
    for (const name of ['acceptances', 'acceptances_current', 'barred_corporations', 'fiat_value', 'versions', 'tu'])
      expect(names.has(name)).toBe(false)
    expect(CREDENTIAL_SCHEMA.fields.some((f) => f.name === 'active_root_accreditation_id')).toBe(false)
    expect(persistedFields(CREDENTIAL_SCHEMA).some((f) => f.name === 'root_accreditation_ids')).toBe(true)
  })

  test('encoders render the values the spec shows', () => {
    const enc = (def: EntityDef, name: string) =>
      (def.fields.find((f) => f.name === name) as NonNullable<(typeof def.fields)[0]>).encode
    expect(enc(ECOSYSTEM, 'created')(BigInt(1764597200) * 1000000000n)).toBe('2025-12-01T13:53:20Z')
    expect(enc(ECOSYSTEM, 'archived_at')(BigInt(1764597200) * 1000000000n + 5n)).toBe('2025-12-01T13:53:20.000000005Z')
    expect(enc(ECOSYSTEM, 'acceptance_deadline')(null)).toBeNull()
    expect(enc(ECOSYSTEM, 'active_version')(4)).toBe(4)
    expect(enc(ECOSYSTEM, 'id')(12n)).toBe('12')
    expect(enc(CREDENTIAL_SCHEMA, 'presentation_validity_period')(0n)).toBe('0s')
    expect(enc(CREDENTIAL_SCHEMA, 'presentation_validity_period')(2592000n)).toBe('2592000s')
    expect(enc(CREDENTIAL_SCHEMA, 'verifier_credential_schema_ids')([3n, 1n])).toEqual(['3', '1'])
    expect(enc(CREDENTIAL_SCHEMA, 'root_accreditation_ids')([])).toEqual([])
    expect(idList(null)).toBeNull()
    expect(enc(CREDENTIAL_SCHEMA, 'issuer_grantor_accreditation_validity_period')(365)).toBe(365)
    expect(enc(EXCHANGE_RATE, 'rate')('18446744073709551615')).toBe('18446744073709551615')
    expect(enc(EXCHANGE_RATE, 'rate_scale')(6)).toBe(6)
    expect(enc(EXCHANGE_RATE, 'validity_duration')(3600n)).toBe('3600s')
    expect(enc(EXCHANGE_RATE, 'last_feeder')(null)).toBeNull()
    expect(enc(EXCHANGE_RATE_AUTHORIZATION, 'min_interval')(0n)).toBe('0s')
    expect(enc(EXCHANGE_RATE_AUTHORIZATION, 'max_deviation_bps')(1000)).toBe(1000)
  })

  test('ec, cs and xr register their entities; ec handles its four events, cs and xr only their parameters until a unit adds a handler', async () => {
    const registry = await loadRegistry()
    const byName = new Map(registry.modules.map((m) => [m.name, m]))
    expect(byName.get('ec')?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS', 'ECOSYSTEM'])
    expect(byName.get('cs')?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS', 'CREDENTIAL_SCHEMA'])
    expect(byName.get('xr')?.entities.map((e) => e.type)).toEqual([
      'MODULE_PARAMS',
      'EXCHANGE_RATE',
      'EXCHANGE_RATE_AUTHORIZATION',
    ])
    expect(Object.keys(byName.get('ec')?.handlers ?? {})).toEqual([
      'ec/update_module_parameters',
      'ec/create_ecosystem',
      'ec/update_ecosystem',
      'ec/archive_ecosystem',
    ])
    expect(byName.get('xr')?.ticks.map((t) => [t.name, t.expiry])).toEqual([['xr_expiry', true]])
  })
})

describe('x/cs enums', () => {
  test('numbers map to the names of the node proto and names pass through', () => {
    expect(enumName('issuer_onboarding_mode', 1)).toBe('ISSUER_ONBOARDING_MODE_OPEN')
    expect(enumName('verifier_onboarding_mode', 4)).toBe('VERIFIER_ONBOARDING_MODE_CREDENTIAL')
    expect(enumName('holder_onboarding_mode', 2)).toBe('HOLDER_ONBOARDING_MODE_NO_ONBOARDING_PROCESS')
    expect(enumName('subject_kind', 2)).toBe('SUBJECT_KIND_PERSON')
    expect(enumName('presentation_mode', 0)).toBe('PRESENTATION_MODE_UNSPECIFIED')
    expect(enumName('presentation_mode', 3)).toBe('PRESENTATION_MODE_ON_APPROVAL')
    expect(enumName('credential_format', 4)).toBe('CREDENTIAL_FORMAT_MDOC')
    expect(enumName('credential_anchoring', 3)).toBe('CREDENTIAL_ANCHORING_REVOCABLE_DIGEST')
    expect(enumName('credential_anchoring', 'CREDENTIAL_ANCHORING_DIGEST')).toBe('CREDENTIAL_ANCHORING_DIGEST')
    expect(() => enumName('subject_kind', 3)).toThrow(RangeError)
    expect(() => enumName('subject_kind', 'x')).toThrow(RangeError)
    for (const names of Object.values(CS_ENUMS)) expect(names[0]).toMatch(/_UNSPECIFIED$/)
  })

  test('pricing asset types are COIN=2 and FIAT=3 without a prefix', () => {
    expect(PRICING_ASSET_TYPES).toEqual({ 2: 'COIN', 3: 'FIAT' })
    expect(pricingAssetType(2)).toBe('COIN')
    expect(pricingAssetType('FIAT')).toBe('FIAT')
    expect(() => pricingAssetType(1)).toThrow(RangeError)
    expect(() => pricingAssetType(0)).toThrow(RangeError)
  })
})

describe('x/xr asset validation (A16)', () => {
  test('the ISO-4217 table is the node table, matched as written', () => {
    for (const code of ['USD', 'EUR', 'JPY', 'KHR', 'SYP', 'ZWG', 'BHD']) expect(isIsoCurrency(code)).toBe(true)
    for (const code of ['usd', 'Usd', 'XAU', 'XDR', 'CLF', 'UYW', 'XXX', '', 'USDX', 'constructor', 'toString'])
      expect(isIsoCurrency(code)).toBe(false)
  })

  test('a denom is 3 to 128 characters of the SDK rule', () => {
    for (const denom of [
      'uvna',
      'uusdc',
      'ibc/27394FB092D2ECCD56123C74F36E4C1F926001CEADA9CA97EA622B25F41E5EB2',
      'a:b.c_d-e',
    ])
      expect(isValidDenom(denom)).toBe(true)
    for (const denom of ['', 'ab', '1abc', 'a b', 'ab$', `a${'b'.repeat(128)}`]) expect(isValidDenom(denom)).toBe(false)
    expect(isValidDenom(`a${'b'.repeat(127)}`)).toBe(true)
    expect(isValidAsset('COIN', 'uvna')).toBe(true)
    expect(isValidAsset('FIAT', 'uvna')).toBe(false)
    expect(isValidAsset('FIAT', 'USD')).toBe(true)
    expect(isValidAsset('COIN', 'USD')).toBe(true)
  })
})
