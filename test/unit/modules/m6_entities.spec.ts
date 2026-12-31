import { Buffer } from 'node:buffer'
import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, SERVED_TYPES } from '../../../src/api/indexer/entity_keys'
import { loadRegistry } from '../../../src/core/registry'
import { entityTableSql, persistedFields } from '../../../src/core/store/entity_table'
import type { ChainEvent, EntityDef, Fields } from '../../../src/core/types'
import { DE_FOREIGN_EVENTS } from '../../../src/modules/_pending/foreign'
import { mergeModuleUnits } from '../../../src/modules/_unit'
import { newDigestFields } from '../../../src/modules/di/anchor'
import { endedAtGenesis, endMarker, expiredMarker, isDue } from '../../../src/modules/di/end'
import {
  DIGEST,
  DIGEST_END_REASONS,
  DIGEST_HIDDEN,
  DIGEST_SOURCES,
  DIGEST_TYPE,
} from '../../../src/modules/di/entities'
import { EPOCH_PAYOUT, EPOCH_TYPE, PAYOUT_STATUSES } from '../../../src/modules/ds/epoch_payout'
import { IGNORED_EVENTS } from '../../../src/modules/ds/ignored'
import { closesOfBatch, dsBeforeTd, pairEpochCloses, payoutStatus } from '../../../src/modules/ds/pairing'
import { dsPoolAccount, moduleAccount } from '../../../src/modules/ds/pool'
import { validatorValoper } from '../../../src/modules/ds/validator_payout'
import { EXCHANGE_HIDDEN, EXCHANGE_KINDS, EXCHANGE_RECORD, partyEntries } from '../../../src/modules/ex/entities'
import { canonicalAccount } from '../../../src/modules/poa/keys'
import { loadFieldRegistry } from '../../helper/registry_shape'

const MARKERS = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']
const field = (def: EntityDef, name: string) =>
  def.fields.find((f) => f.name === name) ?? persistedFields(def).find((f) => f.name === name)
const names = (def: EntityDef) =>
  persistedFields(def)
    .map((f) => f.name)
    .filter((n) => !MARKERS.includes(n))

const SEC = 1_000_000_000n
const T = 1_800_000_000n * SEC

const DIGEST48 = Buffer.alloc(48, 7).toString('base64')

describe('the Digest entity', () => {
  test('its table, key and flags: the digest is the key and is reused after an end', () => {
    expect(DIGEST.type).toBe(DIGEST_TYPE)
    expect(DIGEST.key).toEqual({ kind: 'composite', parts: ['digest'], reusable: true })
    expect(DIGEST.deletable).toBe(true)
    expect(DIGEST.seeded).toBe(true)
    expect(entityTableSql(DIGEST)[0]).toContain('CREATE TABLE "digest_v"')
    expect(entityTableSql(DIGEST)).toHaveLength(6)
  })

  test('L3815 the columns are the stored fields, the computed ones kept once, and the marker', () => {
    expect(names(DIGEST)).toEqual([
      'digest',
      'vs_id',
      'schema_id',
      'created',
      'revoked',
      'expires',
      'revoked_accreditation_id',
      'source',
      'created_height',
      'anchoring_record_id',
      'revoked_height',
      'revoked_tx_hash',
      'revoked_by_corporation_id',
      'creation_fee',
    ])
    expect(persistedFields(DIGEST).map((f) => f.name)).toEqual([...names(DIGEST), ...MARKERS])
    expect(DIGEST.hidden).toEqual([...DIGEST_HIDDEN])
    expect(field(DIGEST, 'modified')).toBeUndefined()
  })

  test('L3824 only the notarization has no schema; the optional times are null', () => {
    const nullable = persistedFields(DIGEST)
      .filter((f) => f.nullable)
      .map((f) => f.name)
    expect(nullable).toEqual([
      'schema_id',
      'revoked',
      'expires',
      'revoked_accreditation_id',
      'anchoring_record_id',
      'revoked_height',
      'revoked_tx_hash',
      'revoked_by_corporation_id',
      'creation_fee',
      'deleted_at',
      'deleted_height',
      'swept_height',
      'end_reason',
      'deleted_tx_hash',
    ])
    expect(field(DIGEST, 'schema_id')?.encode(null)).toBeNull()
    expect(field(DIGEST, 'schema_id')?.encode(23n)).toBe('23')
  })

  test('times are whole seconds', () => {
    expect(field(DIGEST, 'created')?.encode(T + 700_000_000n)).toBe('2027-01-15T08:00:00Z')
    expect(field(DIGEST, 'expires')?.encode(T)).toBe('2027-01-15T08:00:00Z')
    expect(field(DIGEST, 'revoked')?.encode(null)).toBeNull()
  })

  test('the row id and the joins are derived', () => {
    for (const n of ['id', 'vid', 'corporation_id', 'ecosystem_id']) expect(field(DIGEST, n)?.kind).toBe('derived')
  })

  test('the fields of the field registry that M6 owns, apart from the computed ones kept as hidden columns', () => {
    const registry = loadFieldRegistry()
    const kept = new Set<string>([...DIGEST_HIDDEN, 'creation_fee'])
    for (const row of registry.get('Digest') ?? []) {
      if (row.owner !== 'M6' || MARKERS.includes(row.field)) continue
      const declared = field(DIGEST, row.field)
      expect({ field: row.field, declared: declared !== undefined }).toEqual({ field: row.field, declared: true })
      const expected = kept.has(row.field) ? 'stored' : row.kind
      expect({ field: row.field, kind: declared?.kind }).toEqual({ field: row.field, kind: expected })
    }
  })

  test('the two sources of a seeded or stored row and the two end reasons', () => {
    expect([...DIGEST_SOURCES]).toEqual(['STORE_DIGEST', 'CREDENTIAL_ISSUANCE', 'GENESIS'])
    expect([...DIGEST_END_REASONS]).toEqual(['EXPIRED', 'GENESIS_REMOVED'])
  })

  test('L971 its item key is the base64 digest, as the history parser reads it', () => {
    expect((SERVED_TYPES as readonly string[]).includes(DIGEST_TYPE)).toBe(true)
    expect(KEY_PARSERS.DIGEST(DIGEST48)).toBe(DIGEST48)
  })

  test('a new row holds the whole state: nothing revoked, nothing ended', () => {
    const fields = newDigestFields(
      {
        digest: DIGEST48,
        vsId: 5,
        schemaId: null,
        createdNs: T,
        expiresNs: T + 60n * SEC,
        source: 'STORE_DIGEST',
        anchoringRecordId: null,
      },
      12
    )
    expect(Object.keys(fields).sort()).toEqual(
      persistedFields(DIGEST)
        .map((f) => f.name)
        .sort()
    )
    expect(fields).toMatchObject({ deleted: false, revoked: null, created_height: 12, source: 'STORE_DIGEST' })
  })
})

describe('rule 1 for digests', () => {
  const entry = (over: Fields = {}): Fields => ({ expires: T + 10n * SEC, deleted: false, revoked: null, ...over })

  test('an entry is due from the second its end falls on, revoked or not', () => {
    expect(isDue(entry(), T + 9n * SEC + 999_999_999n)).toBe(false)
    expect(isDue(entry(), T + 10n * SEC)).toBe(true)
    expect(isDue(entry({ revoked: T }), T + 11n * SEC)).toBe(true)
  })

  test('an entry with no end or already ended is never due', () => {
    expect(isDue(entry({ expires: null }), T + 99n * SEC)).toBe(false)
    expect(isDue(entry({ deleted: true }), T + 99n * SEC)).toBe(false)
  })

  test('D8 the marker of an end by time has no hash, the end as its time and no sweep', () => {
    expect(expiredMarker(T + 10n * SEC, 55)).toEqual({
      deleted: true,
      deleted_at: T + 10n * SEC,
      deleted_height: 55,
      swept_height: null,
      end_reason: 'EXPIRED',
      deleted_tx_hash: null,
    })
    expect(endMarker('GENESIS_REMOVED', { height: 9, deletedAtNs: T })).toMatchObject({
      end_reason: 'GENESIS_REMOVED',
      deleted_height: 9,
      deleted_tx_hash: null,
    })
  })

  test('D14 an entry due at genesis is seeded ended at the initial height; others are not', () => {
    expect(endedAtGenesis(entry(), T + 20n * SEC, 5)).toMatchObject({
      end_reason: 'EXPIRED',
      deleted_height: 5,
      deleted_at: T + 10n * SEC,
      swept_height: null,
    })
    expect(endedAtGenesis(entry(), T + 5n * SEC, 5)).toBeNull()
    expect(endedAtGenesis(entry({ expires: null }), T + 20n * SEC, 5)).toBeNull()
  })
})

describe('the ExchangeRecord entity', () => {
  test('its table and key: the row id is the entry id and the item key; rows are never deleted', () => {
    expect(EXCHANGE_RECORD.type).toBe('EXCHANGE_RECORD')
    expect(EXCHANGE_RECORD.key).toEqual({ kind: 'chain_id', parts: ['id'], reusable: false })
    expect(EXCHANGE_RECORD.deletable).toBe(false)
    expect(entityTableSql(EXCHANGE_RECORD)).toHaveLength(3)
    expect(KEY_PARSERS.EXCHANGE_RECORD('12')).toBe('12')
  })

  test('X2 the stored fields come from the event, the optional ids are null', () => {
    for (const n of [
      'exchange_id',
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'vua_issuer_accreditation_id',
      'credential_digest',
      'credential_valid_until',
      'presentation_digest',
    ]) {
      expect({ n, nullable: field(EXCHANGE_RECORD, n)?.nullable }).toEqual({ n, nullable: true })
      expect(field(EXCHANGE_RECORD, n)?.encode(null)).toBeNull()
    }
    expect(field(EXCHANGE_RECORD, 'schema_id')?.nullable).toBe(false)
    expect(field(EXCHANGE_RECORD, 'time')?.encode(T)).toBe('2027-01-15T08:00:00Z')
    expect(field(EXCHANGE_RECORD, 'msg_index')?.encode(2)).toBe(2)
    expect([...EXCHANGE_KINDS]).toEqual(['ISSUANCE', 'PRESENTATION'])
  })

  test('X12 the exchange id is kept as emitted', () => {
    expect(field(EXCHANGE_RECORD, 'exchange_id')?.encode('5CDF83ED-FFD1-4109-9EE2-B3C87569B1CB')).toBe(
      '5CDF83ED-FFD1-4109-9EE2-B3C87569B1CB'
    )
  })

  test('the computed columns and the settlement are kept once and carried by no item', () => {
    expect(EXCHANGE_RECORD.hidden).toEqual([...EXCHANGE_HIDDEN])
    for (const n of EXCHANGE_HIDDEN) expect(field(EXCHANGE_RECORD, n)?.kind).toBe('stored')
    expect(field(EXCHANGE_RECORD, 'modified')).toBeUndefined()
    expect(names(EXCHANGE_RECORD)).toHaveLength(29)
  })

  test('the VidRefs, the row id and the digest revocation are read time values', () => {
    for (const n of ['id', 'issuer', 'verifier', 'vua_issuer', 'digest_revoked'])
      expect(field(EXCHANGE_RECORD, n)?.kind).toBe('derived')
  })

  test('the registry fields M6 owns are declared, as the registry says apart from the kept columns and the row id', () => {
    const registry = loadFieldRegistry()
    const kept = new Set<string>([...EXCHANGE_HIDDEN, 'id'])
    for (const row of registry.get('ExchangeRecord') ?? []) {
      if (row.owner !== 'M6') continue
      const declared = field(EXCHANGE_RECORD, row.field)
      expect({ field: row.field, declared: declared !== undefined }).toEqual({ field: row.field, declared: true })
      if (!kept.has(row.field))
        expect({ field: row.field, kind: declared?.kind }).toEqual({ field: row.field, kind: row.kind })
    }
  })

  test('X23 the parties of a record are its payer, issuer, verifier and VUA issuer entries, each once', () => {
    expect(
      partyEntries({ payer_vs_id: 7n, issuer_entry_id: 7n, verifier_entry_id: null, vua_issuer_entry_id: 3n })
    ).toEqual([3, 7])
    expect(
      partyEntries({ payer_vs_id: 9n, issuer_entry_id: 2n, verifier_entry_id: 9n, vua_issuer_entry_id: null })
    ).toEqual([2, 9])
  })
})

describe('the ds payout part of an Epoch', () => {
  test('it is an EPOCH keyed by the epoch number, with no modified field', () => {
    expect(EPOCH_PAYOUT.type).toBe(EPOCH_TYPE)
    expect(EPOCH_PAYOUT.key).toEqual({ kind: 'chain_id', parts: ['epoch'], reusable: false })
    expect(EPOCH_PAYOUT.deletable).toBe(false)
    expect(field(EPOCH_PAYOUT, 'modified')).toBeUndefined()
    expect(KEY_PARSERS.EPOCH('0')).toBe('0')
    expect(names(EPOCH_PAYOUT)).toEqual([
      'epoch',
      'skipped',
      'epoch_blocks',
      'council_payout',
      'foundation_payout',
      'burned',
      'council_payout_error',
      'foundation_payout_error',
      'burn_error',
    ])
    expect(EPOCH_PAYOUT.hidden).toEqual(['skipped'])
  })

  test('P7 amounts are Coins of the bare integers, null when the event carries none', () => {
    expect(field(EPOCH_PAYOUT, 'council_payout')?.encode('1494705')).toEqual({ denom: 'uvna', amount: '1494705' })
    expect(field(EPOCH_PAYOUT, 'burned')?.encode('0')).toEqual({ denom: 'uvna', amount: '0' })
    expect(field(EPOCH_PAYOUT, 'burned')?.encode(null)).toBeNull()
    expect(field(EPOCH_PAYOUT, 'epoch_blocks')?.encode(57n)).toBe('57')
  })

  test('A1 the status, the validator count and their total are read time values', () => {
    for (const n of ['payout_status', 'validators', 'validator_payout_total'])
      expect(field(EPOCH_PAYOUT, n)?.kind).toBe('derived')
  })

  test('the three statuses', () => {
    expect([...PAYOUT_STATUSES]).toEqual(['PAID', 'SKIPPED', 'FAILED'])
  })
})

const ev = (type: string, module: string, attrs: Record<string, string>, seq: number): ChainEvent => ({
  type,
  attrs,
  msgIndex: null,
  mode: 'EndBlock',
  module,
  seq,
})

describe('P1 pairing the ds and td events of an epoch', () => {
  const ds = (epoch: string, seq: number, over: Record<string, string> = {}) =>
    ev('close_epoch', 'ds', { epoch, epoch_blocks: '57', skipped: 'false', burned: '0', ...over }, seq)
  const pay = (epoch: string, seq: number) =>
    ev('pay_validator', 'ds', { epoch, validator: 'verana1x', validator_payout: '0' }, seq)
  const td = (epoch: string, seq: number, over: Record<string, string> = {}) =>
    ev('close_epoch', 'td', { epoch, tu_peg_value: '1.0', ...over }, seq)

  const statusOf = (close: ReturnType<typeof pairEpochCloses>[number]) =>
    payoutStatus(
      close.ds === null ? null : { skipped: close.ds.attrs.skipped === 'true' },
      close.td?.attrs.payout_error ?? null
    )

  test('one epoch: the validator payments, the ds close, then the td close', () => {
    const [close] = pairEpochCloses([pay('3', 0), pay('3', 1), ds('3', 2), td('3', 3)])
    expect(close.epoch).toBe('3')
    expect(close.pays.map((e) => e.seq)).toEqual([0, 1])
    expect(close.ds?.seq).toBe(2)
    expect(close.td?.seq).toBe(3)
    expect(dsBeforeTd(close)).toBe(true)
    expect(statusOf(close)).toEqual({ status: 'PAID', unreachable: false })
  })

  test('several epochs in one block are paired by the epoch attribute, in order', () => {
    const closes = pairEpochCloses([
      ds('41', 0, { skipped: 'true' }),
      td('41', 1),
      ds('42', 2),
      pay('42', 3),
      td('42', 4),
    ])
    expect(closes.map((c) => [c.epoch, c.ds?.seq, c.td?.seq, c.pays.length])).toEqual([
      ['41', 0, 1, 0],
      ['42', 2, 4, 1],
    ])
    expect(closes.map((c) => statusOf(c).status)).toEqual(['SKIPPED', 'PAID'])
  })

  test('the pairing never follows position: interleaved events pair by epoch', () => {
    const closes = pairEpochCloses([ds('7', 0), ds('8', 1), td('8', 2), td('7', 3)])
    expect(closes.map((c) => [c.epoch, c.ds?.seq, c.td?.seq])).toEqual([
      ['7', 0, 3],
      ['8', 1, 2],
    ])
  })

  test('P5 a td close with a payout_error and no ds event is FAILED', () => {
    const [close] = pairEpochCloses([td('18', 0, { payout_error: 'payout panicked: boom' })])
    expect(close.ds).toBeNull()
    expect(statusOf(close)).toEqual({ status: 'FAILED', unreachable: false })
  })

  test('A5 a td close with no ds event and no error is FAILED and flagged unreachable', () => {
    expect(statusOf(pairEpochCloses([td('9', 0)])[0])).toEqual({ status: 'FAILED', unreachable: true })
    expect(payoutStatus(null, '')).toEqual({ status: 'FAILED', unreachable: true })
  })

  test('a ds event after its td close is reported', () => {
    expect(dsBeforeTd(pairEpochCloses([td('5', 0), ds('5', 1)])[0])).toBe(false)
  })

  test('an epoch closed twice, or an event with no epoch, is an error', () => {
    expect(() => pairEpochCloses([ds('5', 0), ds('5', 1)])).toThrow(/ds close given twice/)
    expect(() => pairEpochCloses([td('5', 0), td('5', 1)])).toThrow(/td close given twice/)
    expect(() => pairEpochCloses([ev('close_epoch', 'ds', {}, 0)])).toThrow(/no epoch/)
  })

  test('A5 the batch is paired once and the td close with no ds close and no error is logged once', () => {
    const warns: string[] = []
    const log = { debug() {}, info() {}, error() {}, warn: (m: string) => void warns.push(m) }
    const events = [ds('4', 0), td('4', 1), td('9', 2), td('10', 3, { payout_error: 'boom' })]
    const closes = closesOfBatch(events, log)
    expect(closesOfBatch(events, log)).toBe(closes)
    expect([...closes.keys()]).toEqual(['4', '9', '10'])
    expect(warns).toEqual(['td close_epoch with neither a ds close nor a payout_error'])
  })

  test('a ds event after its td close is logged', () => {
    const warns: string[] = []
    const log = { debug() {}, info() {}, error() {}, warn: (m: string) => void warns.push(m) }
    closesOfBatch([td('5', 0), ds('5', 1)], log)
    expect(warns).toEqual(['ds event after the td close of its epoch'])
  })

  test('other events are left alone, a bank transfer included', () => {
    expect(
      pairEpochCloses([ev('transfer', 'bank', { epoch: '1' }, 0), ev('close_epoch', 'poa', { epoch: '1' }, 1)])
    ).toEqual([])
  })

  test('the module comes from the event, with no module attribute either', () => {
    const bare = (module: string | null): ChainEvent => ({ ...ds('1', 0), module })
    expect(pairEpochCloses([bare('ds')])).toHaveLength(1)
    expect(pairEpochCloses([bare('td')])[0].td).not.toBeNull()
  })
})

describe('the validator and the pool', () => {
  const ACCOUNT = 'verana1dlszg2sst9r69my4f84l3mj66zxcf3umcgujys30t84srg95dgvs9v9a3a'
  const VALOPER = validatorValoper(ACCOUNT)

  test('P9 the operator address re-encodes the account bytes', () => {
    expect(VALOPER.startsWith('veranavaloper1')).toBe(true)
    expect(canonicalAccount(VALOPER)).toBe(ACCOUNT)
  })

  test('X13 the pool is the module account of ds, derived by the SDK rule', () => {
    expect(dsPoolAccount()).toBe('verana1l8r67l4uhuych86lxump6xck3wewtwvdrmde7t')
    expect(moduleAccount('ds')).toBe(dsPoolAccount())
    expect(moduleAccount('di')).not.toBe(dsPoolAccount())
  })
})

describe('the modules and the ignored events', () => {
  test('the units of di, ex and ds are merged, a handler given twice is named', () => {
    const a = async () => undefined
    expect(() => mergeModuleUnits('di', [{ handlers: { 'di/x': a } }, { handlers: { 'di/x': a } }])).toThrow(
      'di: handler di/x given twice'
    )
    expect(mergeModuleUnits('ex', [{ handlers: { 'ac/credential_issuance': a } }]).handlers).toHaveProperty(
      'ac/credential_issuance'
    )
  })

  test('the exchange events are skipped by neither ac nor ex', async () => {
    const registry = await loadRegistry()
    const acSkips = registry.modules.find((m) => m.name === 'ac')?.skips ?? []
    for (const key of ['ac/credential_issuance', 'ac/credential_presentation', ...DE_FOREIGN_EVENTS])
      expect(acSkips).not.toContain(key)
    const ex = registry.modules.find((m) => m.name === 'ex')
    expect(ex?.skips).toEqual([])
    expect(ex?.entities.map((e) => e.type)).toEqual(['EXCHANGE_RECORD'])
    expect(registry.modules.find((m) => m.name === 'ac')?.skips).not.toContain('ac/credential_issuance')
  })

  test('the di module registers its entity, its tick, its seed order and the handlers of its events', async () => {
    const registry = await loadRegistry()
    const di = registry.modules.find((m) => m.name === 'di')
    expect(di?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS', 'DIGEST'])
    expect(di?.ticks.map((t) => [t.name, t.expiry])).toEqual([['di_expiry', true]])
    expect(di?.seedAfter).toEqual(['vs'])
    expect(di?.skips).toEqual([])
    expect(Object.keys(di?.handlers ?? {}).sort()).toEqual([
      'di/expire_digest',
      'di/expire_digest_skipped',
      'di/revoke_digest',
      'di/store_digest',
      'di/update_module_parameters',
    ])
  })

  test('the ds module handles its payout events and skips the bank events no one reads', async () => {
    const registry = await loadRegistry()
    const ds = registry.modules.find((m) => m.name === 'ds')
    expect(ds?.skips).toEqual(expect.arrayContaining([...IGNORED_EVENTS]))
    expect(ds?.skips).not.toContain('ds/close_epoch')
    expect(ds?.skips).not.toContain('ds/pay_validator')
    expect(Object.keys(ds?.handlers ?? {})).toEqual(expect.arrayContaining(['ds/close_epoch', 'ds/pay_validator']))
    expect([...IGNORED_EVENTS].sort()).toEqual([
      'bank/burn',
      'bank/coin_received',
      'bank/coin_spent',
      'bank/transfer',
      'sdk/message',
    ])
    expect(ds?.entities.map((e) => e.type)).toEqual(['MODULE_PARAMS'])
  })

  test('the registry builds: every handler and skip is listed once and an event is never both', async () => {
    const registry = await loadRegistry()
    for (const key of IGNORED_EVENTS) expect(registry.skips.has(key)).toBe(true)
    for (const key of IGNORED_EVENTS) expect(registry.handler(key)).toBeUndefined()
  })
})
