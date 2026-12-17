import { describe, expect, test } from '@jest/globals'
import { KEY_PARSERS, OWN_HISTORY_TYPES } from '../../../src/api/indexer/entity_keys'
import { buildRegistry, loadRegistry } from '../../../src/core/registry'
import { entityTableSql, itemFields, persistedFields } from '../../../src/core/store/entity_table'
import { type ChainEvent, defineModule, type EntityDef } from '../../../src/core/types'
import { derived } from '../../../src/modules/_fields'
import { mergeModuleUnits } from '../../../src/modules/_unit'
import { EPOCH_EXTENSION } from '../../../src/modules/ds/epoch_extension'
import { BARRED_SQL } from '../../../src/modules/td/barred'
import {
  applyBarChange,
  BAR_END_REASONS,
  barKey,
  ECOSYSTEM_BAR,
  entriesOf,
  entryOf,
  parseBarKey,
} from '../../../src/modules/td/bars'
import { checkCloseSequence, closedEpoch, epochFields, stateAfterClose } from '../../../src/modules/td/closes'
import { buildEpochDef, EPOCH, type EpochExtension } from '../../../src/modules/td/epoch'
import { type EpochState, nextEpochOf, sameEpochState } from '../../../src/modules/td/epoch_state'
import { epochUnit } from '../../../src/modules/td/epochs'
import { mintLinksOfBatch } from '../../../src/modules/td/mints'
import { parseParticipationKey } from '../../../src/modules/td/participation'
import {
  declinePeg,
  fiatValue,
  gasPriceNative,
  mulTruncate,
  repayPrice,
  repayUnits,
} from '../../../src/modules/td/rounding'
import { SANCTION_KIND_OF_EVENT, SANCTION_KINDS } from '../../../src/modules/td/sanction_rows'
import { sanctionUnit } from '../../../src/modules/td/sanctions'
import { emptyTrustDepositFields, TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { foldCloses, quoTruncate } from '../../helper/m5a2_reads'
import { loadFieldRegistry } from '../../helper/registry_shape'

const field = (def: EntityDef, name: string) =>
  def.fields.find((f) => f.name === name) ?? persistedFields(def).find((f) => f.name === name)
const MARKERS = ['deleted', 'deleted_at', 'deleted_height', 'swept_height', 'end_reason', 'deleted_tx_hash']
const stored = (def: EntityDef) =>
  persistedFields(def)
    .map((f) => f.name)
    .filter((n) => !MARKERS.includes(n))

let seq = 0
const ev = (module: string, type: string, attrs: Record<string, string>): ChainEvent => ({
  type,
  attrs,
  msgIndex: null,
  mode: 'EndBlock',
  module,
  seq: seq++,
})

describe('A9 rounding with big integers', () => {
  test('a product and a quotient are cut down to 18 digits, never rounded to nearest', () => {
    expect(mulTruncate('0.000000000000000003', '0.5')).toBe('0.000000000000000001')
    expect(mulTruncate('0.000000000000000003', '0.7')).toBe('0.000000000000000002')
    expect(quoTruncate('1', '3')).toBe('0.333333333333333333')
    expect(quoTruncate('2', '3')).toBe('0.666666666666666666')
    expect(fiatValue('0.000003501502002502', '98.510454636200199853')).toBe('0.000344934554176037')
  })

  test('an operand with 18 digits and a product with 36 do not throw', () => {
    expect(mulTruncate('123456789.123456789123456789', '987654321.987654321987654321')).toBe(
      '121932631356500531.591068431581771069'
    )
  })

  test('P6 the decline is peg x (1 - rate) cut down', () => {
    expect(declinePeg('100', '0.001')).toBe('99.900000000000000000')
    expect(declinePeg('98.510454636200199853', '0.0025')).toBe('98.264178499609699353')
    expect(declinePeg('0.000000000000000003', '0.5')).toBe('0.000000000000000001')
  })

  test('A14 the first gas price is one multiplication and one cut, not a rounded price', () => {
    expect(gasPriceNative('0.000000000000000025', 3, 1)).toBe('0.000000000000000007')
    expect(gasPriceNative('0.25', 1000000, 0)).toBe('250000.000000000000000000')
    expect(gasPriceNative('0.25', 1000000, 6)).toBe('0.250000000000000000')
  })

  test('P is 10^scale / rate cut down and zero rate has none', () => {
    expect(repayPrice(1000000, 0)).toBe('0.000001000000000000')
    expect(repayPrice('3', 0)).toBe('0.333333333333333333')
    expect(repayPrice(7, 3)).toBe('142.857142857142857142')
    expect(repayPrice(0, 6)).toBeNull()
  })

  test('T16 repay_amount rounds up to a whole number of base units', () => {
    const p = repayPrice(1000000, 0) as string
    expect(repayUnits('0.5', p)).toBe(500000n)
    expect(repayUnits('0.099999999999999960', p)).toBe(100000n)
    expect(repayUnits('0.024999999999999950', p)).toBe(25000n)
    expect(repayUnits('0.000000000000000001', p)).toBe(1n)
    expect(repayUnits('0', p)).toBe(0n)
    expect(repayUnits('1', '0')).toBeNull()
  })

  test('division by a zero operand throws', () => {
    expect(() => quoTruncate('1', '0')).toThrow(/zero/)
  })
})

describe('the TrustDeposit entity', () => {
  test('its key is the corporation id and it is never deleted', () => {
    expect(TRUST_DEPOSIT.key).toEqual({ kind: 'chain_id', parts: ['corporation_id'], reusable: false })
    expect(TRUST_DEPOSIT.deletable).toBe(false)
    expect(TRUST_DEPOSIT.seeded).toBe(true)
    expect(entityTableSql(TRUST_DEPOSIT)).toHaveLength(3)
    expect(OWN_HISTORY_TYPES).toContain(TRUST_DEPOSIT.type)
  })

  test('T1 it stores the ledger and derives the rest', () => {
    expect(stored(TRUST_DEPOSIT)).toEqual([
      'corporation_id',
      'tu',
      'fiat_cost',
      'unrepaid_slash',
      'unrepaid_fiat',
      'slash_count',
      'excluded',
    ])
    for (const n of [
      'fiat_value',
      'tu_peg_value',
      'barred',
      'last_slashed',
      'last_slashed_height',
      'last_repaid',
      'last_repaid_height',
      'participations',
      'barred_participations',
      'ecosystem_bars',
      'repay_amount',
    ])
      expect(field(TRUST_DEPOSIT, n)?.kind).toBe('derived')
  })

  test('the ledger renders with 18 digits and the count as a number', () => {
    expect(field(TRUST_DEPOSIT, 'tu')?.encode('3')).toBe('3.000000000000000000')
    expect(field(TRUST_DEPOSIT, 'slash_count')?.encode(2)).toBe(2)
    expect(field(TRUST_DEPOSIT, 'corporation_id')?.encode(24)).toBe('24')
  })

  test('a new deposit has the zero ledger', () => {
    expect(emptyTrustDepositFields(24)).toEqual({
      corporation_id: 24,
      tu: '0',
      fiat_cost: '0',
      unrepaid_slash: '0',
      unrepaid_fiat: '0',
      slash_count: 0,
      excluded: false,
    })
  })

  test('the fields are those of the field registry, apart from the peg that the registry calls stored', () => {
    const registry = loadFieldRegistry()
    const rows = registry.get('TrustDeposit') ?? []
    expect(rows.length).toBeGreaterThan(10)
    for (const row of rows) {
      const declared = field(TRUST_DEPOSIT, row.field)
      const expected = row.field === 'tu_peg_value' ? 'derived' : row.kind
      expect({ field: row.field, owner: row.owner, kind: declared?.kind }).toEqual({
        field: row.field,
        owner: 'M5a2',
        kind: expected,
      })
    }
  })

  test('barred is an unrepaid slash or an exclusion, in SQL', () => {
    expect(BARRED_SQL).toBe('(unrepaid_slash > 0 OR excluded)')
  })
})

describe('the EcosystemBar entity', () => {
  test('the key is the pair, reused after the bar ends, with the deleted marker', () => {
    expect(ECOSYSTEM_BAR.key).toEqual({ kind: 'composite', parts: ['ecosystem_id', 'corporation_id'], reusable: true })
    expect(ECOSYSTEM_BAR.deletable).toBe(true)
    expect(ECOSYSTEM_BAR.seeded).toBe(true)
    expect(entityTableSql(ECOSYSTEM_BAR)).toHaveLength(6)
    expect(stored(ECOSYSTEM_BAR)).toEqual(['ecosystem_id', 'corporation_id', 'participations'])
    expect(persistedFields(ECOSYSTEM_BAR).map((f) => f.name)).toEqual(
      expect.arrayContaining(['deleted', 'deleted_at', 'deleted_height', 'end_reason', 'deleted_tx_hash'])
    )
    expect([...BAR_END_REASONS]).toEqual(['CLEARED', 'GENESIS_REMOVED'])
  })

  test('E3 the key text is accepted by the history key parser and parsed back', () => {
    const key = barKey(13, 39)
    expect(key).toBe('13/39')
    expect(KEY_PARSERS.ECOSYSTEM_BAR(key)).toBe(key)
    expect(parseBarKey(key)).toEqual({ ecosystemId: 13, corporationId: 39 })
    for (const bad of ['13', '13/39/1', 'a/1', '']) expect(() => parseBarKey(bad)).toThrow(/not a bar key/)
  })

  test('the participation route reads the key, which a marker-only item still carries', () => {
    expect(parseParticipationKey('119/23/HOLDER')).toEqual({ vsId: 119, schemaId: 23, role: 'HOLDER' })
    for (const bad of ['119/23', 'a/23/HOLDER', '1/2/3/4', ''])
      expect(() => parseParticipationKey(bad)).toThrow(/not a participation key/)
  })

  test('the participations render as strings in the order added', () => {
    const list = [
      { vs_id: 119, schema_id: 23, role: 'HOLDER' },
      { vs_id: '7', schema_id: '3', role: 'ISSUER' },
    ]
    expect(field(ECOSYSTEM_BAR, 'participations')?.encode(list)).toEqual([
      { vs_id: '119', schema_id: '23', role: 'HOLDER' },
      { vs_id: '7', schema_id: '3', role: 'ISSUER' },
    ])
    expect(() => entriesOf([{ vs_id: 1, schema_id: 1, role: 'ROOT' }])).toThrow(/unknown role/)
  })

  test('E4 added appends, removed takes out, and an inconsistent change throws', () => {
    const a = entryOf({ vsId: 119, schemaId: 23, role: 'HOLDER' })
    const b = entryOf({ vsId: 7, schemaId: 3, role: 'ISSUER' })
    const one = applyBarChange([], 'added', a)
    const two = applyBarChange(one, 'added', b)
    expect(two).toEqual([a, b])
    expect(applyBarChange(two, 'removed', a)).toEqual([b])
    expect(applyBarChange([b], 'removed', b)).toEqual([])
    expect(() => applyBarChange(two, 'added', a)).toThrow(/already lists/)
    expect(() => applyBarChange([b], 'removed', a)).toThrow(/does not list/)
    expect(two).toEqual([a, b])
  })

  test('the fields are those of the field registry, apart from the entry id that the registry calls stored', () => {
    for (const row of loadFieldRegistry().get('EcosystemBar') ?? []) {
      if (row.kind === 'item') continue
      const expected = row.field === 'id' ? 'derived' : row.kind
      expect({ field: row.field, owner: row.owner, kind: field(ECOSYSTEM_BAR, row.field)?.kind }).toEqual({
        field: row.field,
        owner: 'M5a2',
        kind: expected,
      })
    }
  })
})

describe('the Epoch entity and its ds extension point', () => {
  test('the key is the epoch number, nothing is deleted, and the history key parser takes epoch 0', () => {
    expect(EPOCH.type).toBe('EPOCH')
    expect(EPOCH.key).toEqual({ kind: 'chain_id', parts: ['epoch'], reusable: false })
    expect(EPOCH.deletable).toBe(false)
    expect(KEY_PARSERS.EPOCH('0')).toBe('0')
    expect(KEY_PARSERS.EPOCH('29')).toBe('29')
    expect(() => KEY_PARSERS.EPOCH('01')).toThrow()
    expect(entityTableSql(EPOCH)).toHaveLength(3)
  })

  test('P1 it stores what the event carries, derives the schedule, and holds no payout field', () => {
    expect(stored(EPOCH)).toEqual([
      'epoch',
      'closed_height',
      'closed_at',
      'tu_peg_value',
      'tu_decay_rate',
      'applied_tu_decay_rate',
      'network_gas_price_native',
      'network_gas_price_native_target',
      'network_gas_price_error',
      'payout_error',
    ])
    expect(field(EPOCH, 'starts')?.kind).toBe('derived')
    expect(field(EPOCH, 'ends')?.kind).toBe('derived')
    expect(field(EPOCH, 'payout_status')).toBeUndefined()
    for (const n of [
      'applied_tu_decay_rate',
      'network_gas_price_native_target',
      'network_gas_price_error',
      'payout_error',
    ])
      expect(field(EPOCH, n)?.nullable).toBe(true)
  })

  test('an epoch row renders with its numbers as strings and 18-digit decimals', () => {
    expect(field(EPOCH, 'epoch')?.encode(0)).toBe('0')
    expect(field(EPOCH, 'closed_height')?.encode(59)).toBe('59')
    expect(field(EPOCH, 'tu_peg_value')?.encode('99.9')).toBe('99.900000000000000000')
    expect(field(EPOCH, 'applied_tu_decay_rate')?.encode(null)).toBeNull()
  })

  test('the fields are those of the field registry, the payout status being M6', () => {
    for (const row of loadFieldRegistry().get('Epoch') ?? []) {
      const declared = field(EPOCH, row.field)
      if (row.owner === 'M5a2')
        expect({ field: row.field, kind: declared?.kind }).toEqual({ field: row.field, kind: row.kind })
      else
        expect({ field: row.field, owner: row.owner, declared }).toEqual({
          field: row.field,
          owner: 'M6',
          declared: undefined,
        })
    }
  })

  const payout: EpochExtension = {
    fields: [derived('payout_status', 'ds close_epoch'), derived('validators', 'pay_validator rows')],
    statuses: ['PAID', 'SKIPPED', 'FAILED'],
    join: async (_db, epochs) => new Map(epochs.map((e) => [e, { payout_status: 'PAID' }])),
  }

  test('a stand-in ds extension adds read-time fields and leaves the table as it was', () => {
    const extended = buildEpochDef(payout)
    expect(extended.type).toBe('EPOCH')
    expect(extended.fields.map((f) => f.name)).toEqual([
      ...EPOCH.fields.map((f) => f.name),
      'payout_status',
      'validators',
    ])
    expect(entityTableSql(extended)).toEqual(entityTableSql(EPOCH))
    expect(persistedFields(extended).map((f) => f.name)).toEqual(persistedFields(EPOCH).map((f) => f.name))
    expect(itemFields(extended).get('payout_status')?.kind).toBe('derived')
  })

  test('the registry holds one EPOCH, with the stand-in or without, and refuses a second', () => {
    const td = defineModule({
      name: 'td',
      entities: [buildEpochDef(payout)],
      handlers: {},
      skips: [],
      seedAfter: [],
      ticks: [],
    })
    const ds = defineModule({ name: 'ds', entities: [], handlers: {}, skips: [], seedAfter: [], ticks: [] })
    expect(
      buildRegistry([td, ds])
        .entity('EPOCH')
        ?.fields.some((f) => f.name === 'payout_status')
    ).toBe(true)
    const twice = defineModule({ name: 'ds', entities: [EPOCH], handlers: {}, skips: [], seedAfter: [], ticks: [] })
    expect(() => buildRegistry([td, twice])).toThrow(/EPOCH defined in ds and td/)
  })

  test('a stored extension field, a td field or a part without a table of its own is refused', () => {
    const storedField = { ...payout.fields[0], kind: 'stored' as const }
    expect(() => buildEpochDef({ ...payout, fields: [storedField] })).toThrow(/is stored/)
    expect(() => buildEpochDef({ ...payout, fields: [derived('tu_peg_value', 'x')] })).toThrow(/is a td field/)
    expect(() => buildEpochDef({ ...payout, part: EPOCH })).toThrow(/own/)
    expect(() => buildEpochDef({ ...payout, part: { ...EPOCH, table: 'epoch_payout' } })).not.toThrow()
    expect(() => buildEpochDef({ ...payout, part: { ...EPOCH, type: 'EPOCH_X', table: 'x' } })).toThrow(/own/)
  })

  test('the ds side is empty until the payout is built', () => {
    expect(EPOCH_EXTENSION.fields).toEqual([])
    expect(EPOCH_EXTENSION.statuses).toEqual([])
    expect(EPOCH_EXTENSION.part).toBeUndefined()
  })
})

describe('A5 several closes in one block', () => {
  const state = (over: Partial<EpochState> = {}): EpochState => ({
    height: 1,
    timeNs: 1n,
    kind: 'GENESIS',
    peg: '100.000000000000000000',
    gas: '0.250000000000000000',
    epochOrigin: 1000n,
    lastClosedEpoch: 18,
    pegEpoch: null,
    pegHeight: 1,
    pegTimeNs: 1n,
    ...over,
  })
  const close = (epoch: number, peg: string, extra: Record<string, string> = {}) =>
    ev('td', 'close_epoch', {
      epoch: String(epoch),
      tu_peg_value: peg,
      tu_decay_rate: '0.001000000000000000',
      network_gas_price_native: '0.250000000000000000',
      network_gas_price_native_target: '0.250000000000000000',
      ...extra,
    })

  test('the state follows each close in turn and the block ends with the last', () => {
    const events = [close(19, '99.9'), close(20, '99.8', { applied_tu_decay_rate: '0.002000000000000000' })]
    const { states, last } = foldCloses(state(), events, 1140, 5n)
    expect(states.map((s) => [s.lastClosedEpoch, s.peg, s.pegEpoch, s.pegHeight, s.kind])).toEqual([
      [19, '99.9', 19, 1140, 'CLOSE'],
      [20, '99.8', 20, 1140, 'CLOSE'],
    ])
    expect(last).toEqual(states[1])
    expect(last.epochOrigin).toBe(1000n)
    expect(nextEpochOf(last)).toBe(21)
  })

  test('a close out of sequence stops the sync', () => {
    expect(() => checkCloseSequence(state(), close(21, '99'))).toThrow(/next one is 19/)
    expect(() => checkCloseSequence(state({ lastClosedEpoch: null }), close(0, '99'))).not.toThrow()
    expect(() => stateAfterClose(state(), close(18, '99'), 2, 2n)).toThrow(/next one is 19/)
    expect(() => closedEpoch(ev('td', 'close_epoch', { epoch: '-1' }))).toThrow(/bad epoch/)
  })

  test('P5 the row takes the event as it is, an absent or empty attribute is null', () => {
    const fields = epochFields(
      close(29, '99.9', {
        payout_error: 'epoch payout panicked',
        network_gas_price_error: '',
        applied_tu_decay_rate: '',
      }),
      1433,
      7n
    )
    expect(fields).toEqual({
      epoch: 29,
      closed_height: 1433,
      closed_at: 7n,
      tu_peg_value: '99.9',
      tu_decay_rate: '0.001000000000000000',
      applied_tu_decay_rate: null,
      network_gas_price_native: '0.250000000000000000',
      network_gas_price_native_target: '0.250000000000000000',
      network_gas_price_error: null,
      payout_error: 'epoch payout panicked',
    })
  })

  test('A17 an export that agrees with the state in force is the same state', () => {
    expect(sameEpochState(state(), state({ height: 9, kind: 'CLOSE', pegEpoch: 18 }))).toBe(true)
    expect(sameEpochState(state(), state({ gas: '0.3' }))).toBe(false)
    expect(sameEpochState(state(), state({ lastClosedEpoch: 17 }))).toBe(false)
    expect(sameEpochState(state(), state({ peg: '100' }))).toBe(true)
  })
})

describe('A13 the links of a mint come from the closing event of its batch', () => {
  test('a validation names its entry, an exchange its id, anything else none', () => {
    expect(
      mintLinksOfBatch([ev('td', 'mint_trust_units', {}), ev('ac', 'validate_onboarding', { accreditation_id: '38' })])
    ).toEqual({
      accreditationId: 38,
      exchangeId: null,
    })
    expect(
      mintLinksOfBatch([ev('td', 'mint_trust_units', {}), ev('ac', 'credential_issuance', { exchange_id: 'AbC-1' })])
    ).toEqual({ accreditationId: null, exchangeId: 'AbC-1' })
    expect(mintLinksOfBatch([ev('td', 'mint_trust_units', {})])).toEqual({ accreditationId: null, exchangeId: null })
  })
})

describe('sanction kinds', () => {
  test('each ac and td event of the ledger has a kind, repay_slash both forms one', () => {
    expect(Object.keys(SANCTION_KIND_OF_EVENT).sort()).toEqual([
      'ac/set_participation_exclusion',
      'ac/slash_participation_trust_deposit',
      'td/repay_slash',
      'td/set_corporation_exclusion',
      'td/slash_trust_deposit',
    ])
    expect([...new Set(Object.values(SANCTION_KIND_OF_EVENT))].sort()).toEqual([...SANCTION_KINDS].sort())
  })

  test('the Sanction fields of the registry are M5a2 and none is declared by an entity', () => {
    const rows = loadFieldRegistry().get('Sanction') ?? []
    expect(rows.length).toBeGreaterThan(20)
    for (const row of rows) expect(row.owner).toBe('M5a2')
  })
})

describe('the td module', () => {
  test('A16 the TRQP corporation_barred is held with the rest of TRQP', () => {
    const row = loadFieldRegistry()
      .get('TrqpAuthorizationVerana')
      ?.find((r) => r.field === 'corporation_barred')
    expect(row?.owner).toBe('M8c')
  })

  test('td registers the three new entities and the unit handlers, the close_epoch one among them', async () => {
    const registry = await loadRegistry()
    const td = registry.modules.find((m) => m.name === 'td')
    expect(td?.entities.map((e) => e.type)).toEqual([
      'MODULE_PARAMS',
      'PARTICIPATION_TRUST_DEPOSIT',
      'TRUST_DEPOSIT',
      'ECOSYSTEM_BAR',
      'EPOCH',
    ])
    expect(Object.keys(td?.handlers ?? {}).sort()).toEqual([
      'td/close_epoch',
      'td/mint_trust_units',
      'td/repay_slash',
      'td/set_corporation_exclusion',
      'td/slash_trust_deposit',
      'td/update_module_parameters',
    ])
    expect(registry.entity('EPOCH')).toBe(EPOCH)
    for (const key of ['td/set_corporation_exclusion', 'td/slash_trust_deposit'])
      expect(registry.skips.has(key)).toBe(false)
  })

  test('the sanction unit holds the two td slash and exclusion handlers, and merges with the epoch unit', () => {
    expect(Object.keys(sanctionUnit.handlers).sort()).toEqual([
      'td/set_corporation_exclusion',
      'td/slash_trust_deposit',
    ])
    expect(Object.keys(epochUnit.handlers)).toEqual(['td/close_epoch'])
    expect(() => mergeModuleUnits('td', [sanctionUnit, epochUnit])).not.toThrow()
    expect(() => mergeModuleUnits('td', [epochUnit, epochUnit])).toThrow(/given twice/)
  })
})
