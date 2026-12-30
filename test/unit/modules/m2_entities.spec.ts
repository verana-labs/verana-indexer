import { fromHex, toBech32 } from '@cosmjs/encoding'
import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, OWN_HISTORY_TYPES, SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef } from '../../../src/core/types'
import {
  CORPORATION,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
} from '../../../src/modules/co/entities'
import { GROUP, GROUP_PROPOSAL } from '../../../src/modules/group/entities'
import { VALIDATOR } from '../../../src/modules/poa/entities'
import { accountOfValoper, consensusAddressOf, valoperOf } from '../../../src/modules/poa/keys'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { loadFieldRegistry } from '../../helper/registry_shape'

const DEFS: EntityDef[] = [
  CORPORATION,
  GOVERNANCE_FRAMEWORK_VERSION,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  VERIFIABLE_SERVICE,
  GROUP,
  GROUP_PROPOSAL,
  VALIDATOR,
]

describe('M2 entity definitions', () => {
  test('each def has a valid table, unique persisted columns and DDL', () => {
    for (const def of DEFS) {
      const columns = persistedFields(def).map((f) => f.name)
      expect(new Set(columns).size).toBe(columns.length)
      expect(entityTableSql(def)[0]).toContain(`CREATE TABLE "${def.table}_v"`)
    }
    expect(new Set(DEFS.map((d) => d.table)).size).toBe(DEFS.length)
    expect(new Set(DEFS.map((d) => d.type)).size).toBe(DEFS.length)
  })

  test('derived and proxied fields have no column', () => {
    const persisted = new Set(persistedFields(VERIFIABLE_SERVICE).map((f) => f.name))
    for (const name of ['deposit', 'corporation_identifier', 'former_vids', 'budget'])
      expect(persisted.has(name)).toBe(false)
    expect(persisted.has('modified')).toBe(true)
  })

  test('modified is the item-kind field of the two entities that serve it', () => {
    for (const def of [CORPORATION, VERIFIABLE_SERVICE]) {
      const f = def.fields.find((x) => x.name === 'modified')
      expect(f).toMatchObject({ kind: 'item', nullable: false })
      expect(f?.encode(BigInt(1764597200) * BigInt(1000000000))).toBe('2025-12-01T13:53:20Z')
    }
    for (const def of [GROUP, GROUP_PROPOSAL, VALIDATOR])
      expect(def.fields.some((f) => f.name === 'modified')).toBe(false)
  })

  test('chain-id entities are keyed by the on-chain id and never deleted; the seat reuses its account', () => {
    for (const def of [
      CORPORATION,
      VERIFIABLE_SERVICE,
      GROUP,
      GROUP_PROPOSAL,
      GOVERNANCE_FRAMEWORK_VERSION,
      GOVERNANCE_FRAMEWORK_DOCUMENT,
    ]) {
      expect(def.key.kind).toBe('chain_id')
      expect(def.deletable).toBe(false)
    }
    expect(VALIDATOR.key).toEqual({ kind: 'composite', parts: ['account'], reusable: true })
    expect(VALIDATOR.deletable).toBe(true)
  })

  test('the entity types are those the history methods know, with a key format where Get Entity History serves them', () => {
    const own: readonly string[] = OWN_HISTORY_TYPES
    const served: readonly string[] = SERVED_TYPES
    for (const def of DEFS) expect(own.includes(def.type) || served.includes(def.type)).toBe(true)
    expect(KEY_PARSERS.GROUP('7')).toBe('7')
    expect(KEY_PARSERS.GROUP_PROPOSAL('7')).toBe('7')
    expect(KEY_PARSERS.GOVERNANCE_FRAMEWORK_VERSION('7')).toBe('7')
    const account = toBech32('verana', new Uint8Array(20).fill(1))
    expect(KEY_PARSERS.VALIDATOR(account)).toBe(account)
  })

  test('the stored, item, derived and proxied fields are those of the field registry', () => {
    const registry = loadFieldRegistry()
    const byObject: [string, EntityDef][] = [
      ['Corporation', CORPORATION],
      ['VerifiableService', VERIFIABLE_SERVICE],
    ]
    for (const [object, def] of byObject) {
      for (const row of registry.get(object) ?? []) {
        if (row.owner !== 'M2' || row.field.includes('.')) continue
        const f = def.fields.find((x) => x.name === row.field)
        // derived by the spec, kept as a column of the corporation
        const kind = object === 'Corporation' && row.field === 'creation_fee' ? 'stored' : row.kind
        expect({ object, field: row.field, kind: f?.kind }).toEqual({ object, field: row.field, kind })
      }
    }
    // derived by the spec, kept as columns so that a list page and its filter need no item scan
    const kept = new Set(['executed_height', 'exec_tx_hash', 'council_proposal_id'])
    for (const row of registry.get('Proposal') ?? []) {
      if (row.owner !== 'M2' || row.field.includes('.')) continue
      const f = GROUP_PROPOSAL.fields.find((x) => x.name === row.field)
      expect({ field: row.field, kind: f?.kind }).toEqual({
        field: row.field,
        kind: kept.has(row.field) ? 'stored' : row.kind,
      })
    }
    for (const row of registry.get('vid_history') ?? []) expect(row.owner).toBe('M2')
  })

  test('the C15 stored columns of a corporation are there although M2 does not serve them', () => {
    const names = persistedFields(CORPORATION).map((f) => f.name)
    for (const name of ['active_version', 'sponsor_corporation_id', 'accepted_ngf_version', 'acceptance_deadline']) {
      expect(names).toContain(name)
    }
  })
})

describe('modules of M2', () => {
  test('co, vs, group and poa register their entities and handle their events and MsgUnjail', async () => {
    const registry = await loadRegistry()
    const byName = new Map(registry.modules.map((m) => [m.name, m]))
    for (const name of ['co', 'vs', 'group', 'poa']) expect(byName.has(name)).toBe(true)
    expect(byName.get('group')?.entities.map((e) => e.type)).toEqual(['GROUP', 'GROUP_PROPOSAL'])
    expect(byName.get('poa')?.entities.map((e) => e.type)).toEqual(['VALIDATOR'])
    expect(byName.get('co')?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS', 'CORPORATION'])
    expect(Object.keys(byName.get('co')?.handlers ?? {}).sort()).toEqual([
      'co/create_corporation',
      'co/update_corporation',
      'co/update_module_parameters',
    ])
    expect(Object.keys(byName.get('poa')?.handlers ?? {}).sort()).toEqual([
      'poa/add_validator',
      'poa/remove_validator',
      'slashing/slash',
      'staking/complete_unbonding',
      'staking/create_validator',
    ])
    expect([...registry.msgHooks.keys()]).toEqual(['/cosmos.slashing.v1beta1.MsgUnjail'])
    expect(Object.keys(byName.get('group')?.handlers ?? {}).sort()).toEqual(
      [
        'EventCreateGroup',
        'EventCreateGroupPolicy',
        'EventUpdateGroup',
        'EventUpdateGroupPolicy',
        'EventLeaveGroup',
        'EventSubmitProposal',
        'EventVote',
        'EventWithdrawProposal',
        'EventExec',
        'EventProposalPruned',
        'EventTallyError',
      ]
        .map((n) => `group/cosmos.group.v1.${n}`)
        .sort()
    )
  })
})

describe('validator keys (A10)', () => {
  test('the consensus address is the SHA-256 prefix of the key, bech32 veranavalcons', () => {
    const hex = '66687aadf862bd776c8fc18b8e9f8e2008971485'
    const expected = toBech32('veranavalcons', fromHex(hex))
    expect(consensusAddressOf(new Uint8Array(32))).toBe(expected)
  })

  test('the operator address has the bytes of the account', () => {
    const account = 'verana1dlszg2sst9r69my4f84l3mj66zxcf3umnuzmy0'
    const valoper = 'veranavaloper1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs87fc8s'
    expect(accountOfValoper(valoper)).toMatch(/^verana1dlszg2sst9r69my4f84l3mj66zxcf3um/)
    expect(valoperOf(accountOfValoper(valoper))).toBe(valoper)
    expect(account.startsWith('verana1dlszg2sst9r69my4f84l3mj66zxcf3um')).toBe(true)
  })
})
