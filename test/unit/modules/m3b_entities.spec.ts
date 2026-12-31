import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, OWN_HISTORY_TYPES, SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef } from '../../../src/core/types'
import {
  ECOSYSTEM_ACCEPTANCE,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  languageKey,
  NETWORK_GOVERNANCE,
} from '../../../src/modules/gf/entities'
import { loadFieldRegistry } from '../../helper/registry_shape'

const DEFS: EntityDef[] = [
  GOVERNANCE_FRAMEWORK_VERSION,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  ECOSYSTEM_ACCEPTANCE,
  NETWORK_GOVERNANCE,
]

const field = (def: EntityDef, name: string) => def.fields.find((f) => f.name === name)

const SEC = 1000000000n

describe('M3b entity definitions', () => {
  test('each def has a valid table, unique persisted columns and DDL', () => {
    for (const def of DEFS) {
      const columns = persistedFields(def).map((f) => f.name)
      expect(new Set(columns).size).toBe(columns.length)
      expect(entityTableSql(def)[0]).toContain(`CREATE TABLE "${def.table}_v"`)
    }
    expect(new Set(DEFS.map((d) => d.table)).size).toBe(DEFS.length)
    expect(new Set(DEFS.map((d) => d.type)).size).toBe(DEFS.length)
  })

  test('L1053 none of the four is deleted', () => {
    for (const def of DEFS) expect(def.deletable).toBe(false)
  })

  test('versions and documents are keyed by the on-chain id', () => {
    for (const def of [GOVERNANCE_FRAMEWORK_VERSION, GOVERNANCE_FRAMEWORK_DOCUMENT])
      expect(def.key).toEqual({ kind: 'chain_id', parts: ['id'], reusable: false })
  })

  test('L980 an acceptance is one entry per (ecosystem, corporation) and its key has two parts', () => {
    expect(ECOSYSTEM_ACCEPTANCE.key).toEqual({
      kind: 'composite',
      parts: ['ecosystem_id', 'corporation_id'],
      reusable: false,
    })
    expect(KEY_PARSERS.ECOSYSTEM_ACCEPTANCE('3/12')).toBe('3/12')
    expect(() => KEY_PARSERS.ECOSYSTEM_ACCEPTANCE('3')).toThrow()
  })

  test('L996 the network framework is one entry under the key network', () => {
    expect(NETWORK_GOVERNANCE.key).toEqual({ kind: 'singleton', parts: [], reusable: false, singleton: 'network' })
    expect(KEY_PARSERS.NETWORK_GOVERNANCE('network')).toBe('network')
    expect(() => KEY_PARSERS.NETWORK_GOVERNANCE('1')).toThrow()
  })

  test('the four types are served by Get Entity History, none has a history method of its own', () => {
    const own: readonly string[] = OWN_HISTORY_TYPES
    const served: readonly string[] = SERVED_TYPES
    for (const def of DEFS) {
      expect(served.includes(def.type)).toBe(true)
      expect(own.includes(def.type)).toBe(false)
    }
    expect(KEY_PARSERS.GOVERNANCE_FRAMEWORK_DOCUMENT('9')).toBe('9')
  })

  test('G1 a version has the spec fields as columns, with a mandatory created and a nullable owner and active_since', () => {
    const names = persistedFields(GOVERNANCE_FRAMEWORK_VERSION).map((f) => f.name)
    expect(names).toEqual([
      'id',
      'ecosystem_id',
      'corporation_id',
      'created',
      'version',
      'active_since',
      'acceptance_deadline',
    ])
    expect(field(GOVERNANCE_FRAMEWORK_VERSION, 'created')?.nullable).toBe(false)
    for (const name of ['ecosystem_id', 'corporation_id', 'active_since'])
      expect(field(GOVERNANCE_FRAMEWORK_VERSION, name)?.nullable).toBe(true)
    for (const name of ['subject', 'in_force', 'in_force_until', 'documents'])
      expect(field(GOVERNANCE_FRAMEWORK_VERSION, name)?.kind).toBe('derived')
  })

  test('A2 the per-version deadline is a stored column its items carry', () => {
    expect(field(GOVERNANCE_FRAMEWORK_VERSION, 'acceptance_deadline')).toMatchObject({ kind: 'stored', nullable: true })
    expect(GOVERNANCE_FRAMEWORK_VERSION.hidden ?? []).not.toContain('acceptance_deadline')
  })

  test('G2 a document keeps its first spelling of the language and sets modified only on an add', () => {
    expect(persistedFields(GOVERNANCE_FRAMEWORK_DOCUMENT).map((f) => f.name)).toEqual([
      'id',
      'gfv_id',
      'created',
      'language',
      'url',
      'digest_sri',
      'modified',
      'creation_fee',
    ])
    expect(field(GOVERNANCE_FRAMEWORK_DOCUMENT, 'modified')).toMatchObject({ kind: 'stored', nullable: true })
    expect(field(GOVERNANCE_FRAMEWORK_DOCUMENT, 'modified')?.encode(1764597200n * SEC + 5n)).toBe(
      '2025-12-01T13:53:20.000000005Z'
    )
    expect(field(GOVERNANCE_FRAMEWORK_DOCUMENT, 'created')?.encode(1764597200n * SEC)).toBe('2025-12-01T13:53:20Z')
  })

  test('A8 the folded language key is ASCII lower case only', () => {
    expect(languageKey('EN')).toBe('en')
    expect(languageKey('zh-Hant-TW')).toBe('zh-hant-tw')
    expect(languageKey('en-US-x-ABCD-efgh')).toBe('en-us-x-abcd-efgh')
    expect(languageKey('İ')).toBe('İ')
  })

  test('AC1 an acceptance holds the version and the whole-second time; the row id is the entry id', () => {
    expect(persistedFields(ECOSYSTEM_ACCEPTANCE).map((f) => f.name)).toEqual([
      'ecosystem_id',
      'corporation_id',
      'version',
      'accepted',
    ])
    expect(field(ECOSYSTEM_ACCEPTANCE, 'id')?.kind).toBe('derived')
    expect(field(ECOSYSTEM_ACCEPTANCE, 'accepted')?.encode(1764597200n * SEC)).toBe('2025-12-01T13:53:20Z')
    for (const name of ['version_in_force', 'current', 'in_grace'])
      expect(field(ECOSYSTEM_ACCEPTANCE, name)?.kind).toBe('derived')
  })

  test('G22 the network framework holds the version ids as strings and a nullable deadline', () => {
    expect(persistedFields(NETWORK_GOVERNANCE).map((f) => f.name)).toEqual([
      'network_governance_framework_versions',
      'ngf_acceptance_deadline',
    ])
    expect(field(NETWORK_GOVERNANCE, 'network_governance_framework_versions')?.encode([1n, 8, '11'])).toEqual([
      '1',
      '8',
      '11',
    ])
    expect(field(NETWORK_GOVERNANCE, 'ngf_acceptance_deadline')?.encode(null)).toBeNull()
    expect(field(NETWORK_GOVERNANCE, 'ngf_version')?.kind).toBe('derived')
  })

  test('the stored and derived fields are those of the field registry, apart from the listed exceptions', () => {
    const registry = loadFieldRegistry()
    const byObject: [string, EntityDef, Record<string, string>][] = [
      // `acceptance_deadline` is computed by the spec and kept as a column; `documents` is nested in the response
      [
        'GovernanceFrameworkVersion',
        GOVERNANCE_FRAMEWORK_VERSION,
        { acceptance_deadline: 'stored', documents: 'derived' },
      ],
      ['EcosystemAcceptance', ECOSYSTEM_ACCEPTANCE, {}],
    ]
    for (const [object, def, exception] of byObject) {
      for (const row of registry.get(object) ?? []) {
        if (row.owner !== 'M3b' || row.field.includes('.')) continue
        const f = field(def, row.field)
        expect({ object, field: row.field, kind: f?.kind }).toEqual({
          object,
          field: row.field,
          kind: exception[row.field] ?? row.kind,
        })
      }
    }
    // the document fields nested in a version
    for (const row of (registry.get('GovernanceFrameworkVersion') ?? []).filter((r) =>
      r.field.startsWith('documents.')
    )) {
      const name = row.field.slice('documents.'.length)
      const f = field(GOVERNANCE_FRAMEWORK_DOCUMENT, name)
      // `modified` is computed by the spec and kept as a column
      expect({ field: name, kind: f?.kind }).toEqual({ field: name, kind: name === 'modified' ? 'stored' : row.kind })
    }
  })

  test('A1 the ecosystem fields acceptances, versions, active_version and acceptance_deadline belong to M3b', () => {
    const rows = loadFieldRegistry().get('Ecosystem') ?? []
    for (const name of ['acceptances', 'acceptances_current', 'versions', 'active_version', 'acceptance_deadline']) {
      expect({ name, owner: rows.find((r) => r.field === name)?.owner }).toEqual({ name, owner: 'M3b' })
    }
  })
})

describe('the gf module', () => {
  test('registers its parameters and the four entities, handles the parameters and the three M3b events', async () => {
    const registry = await loadRegistry()
    const gf = registry.modules.find((m) => m.name === 'gf')
    expect(gf?.entities.map((e) => e.type)).toEqual([
      'MODULE_PARAMS',
      'GOVERNANCE_FRAMEWORK_VERSION',
      'GOVERNANCE_FRAMEWORK_DOCUMENT',
      'ECOSYSTEM_ACCEPTANCE',
      'NETWORK_GOVERNANCE',
    ])
    expect(Object.keys(gf?.handlers ?? {}).sort()).toEqual([
      'gf/accept_governance_framework_version',
      'gf/add_governance_framework_document',
      'gf/increase_active_governance_framework_version',
      'gf/update_module_parameters',
    ])
  })

  test('the acceptance of a corporation is handled by de, the M3b events by gf, none skipped', async () => {
    const registry = await loadRegistry()
    expect(registry.handlers.has('gf/accept_corporation_governance_framework')).toBe(true)
    expect(registry.skips.has('gf/accept_corporation_governance_framework')).toBe(false)
    for (const key of [
      'gf/add_governance_framework_document',
      'gf/increase_active_governance_framework_version',
      'gf/accept_governance_framework_version',
    ]) {
      expect(registry.handlers.has(key)).toBe(true)
      expect(registry.skips.has(key)).toBe(false)
    }
  })

  test('the co module keeps the corporation alone and the versions answer to both import paths', async () => {
    const co = await import('../../../src/modules/co/entities')
    expect(co.GOVERNANCE_FRAMEWORK_VERSION).toBe(GOVERNANCE_FRAMEWORK_VERSION)
    expect(co.GOVERNANCE_FRAMEWORK_DOCUMENT).toBe(GOVERNANCE_FRAMEWORK_DOCUMENT)
    expect(co.GOVERNANCE_FRAMEWORK_VERSION_TYPE).toBe('GOVERNANCE_FRAMEWORK_VERSION')
  })
})
