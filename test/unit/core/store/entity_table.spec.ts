import { describe, expect, test } from '@jest/globals'
import { columnOf, entityTableSql, persistedFields } from '../../../../src/core/store/entity_table'
import { COMPOSITE_ENTITY, NUMERIC_ENTITY, SINGLETON_ENTITY } from '../../../fixtures/entities'

describe('entity table DDL (R90, R91)', () => {
  test('a deletable entity gets the DeletedMarker columns after its own fields', () => {
    const names = persistedFields(NUMERIC_ENTITY).map((f) => f.name)
    expect(names).toEqual([
      'vs_id',
      'name',
      'amount',
      'modified',
      'config',
      'deleted',
      'deleted_at',
      'deleted_height',
      'swept_height',
      'end_reason',
      'deleted_tx_hash',
    ])
  })

  test('a def that declares a marker field keeps its own declaration', () => {
    const sql = entityTableSql({
      ...NUMERIC_ENTITY,
      table: 'x',
      fields: [{ ...persistedFields(NUMERIC_ENTITY)[7] }],
    })
    expect(sql[0].match(/"deleted_at"/g)).toHaveLength(1)
  })

  test('the version table has the PK, the partial index and the valid_from index', () => {
    const sql = entityTableSql(NUMERIC_ENTITY)
    expect(sql[0]).toContain('PRIMARY KEY (entry_id, valid_from)')
    expect(sql.some((s) => s.includes('(entry_id) WHERE valid_to IS NULL'))).toBe(true)
    expect(sql.some((s) => s.includes('ON "fx_numeric_v" (valid_from)'))).toBe(true)
  })

  test('only keys that are not the on-chain id get a key map', () => {
    expect(entityTableSql(NUMERIC_ENTITY).some((s) => s.includes('fx_numeric_keys'))).toBe(false)
    const keyed = entityTableSql(COMPOSITE_ENTITY)
    expect(keyed.some((s) => s.includes('CREATE TABLE "fx_composite_keys"'))).toBe(true)
    expect(keyed.some((s) => s.includes('UNIQUE INDEX') && s.includes('WHERE live'))).toBe(true)
  })

  test('a non deletable entity has no marker columns', () => {
    expect(persistedFields(SINGLETON_ENTITY).map((f) => f.name)).toEqual(['value'])
  })

  test('bad identifiers are refused', () => {
    expect(() => entityTableSql({ ...NUMERIC_ENTITY, table: 'x; drop' })).toThrow()
    expect(() =>
      persistedFields({
        ...NUMERIC_ENTITY,
        type: 'BAD',
        fields: [{ ...NUMERIC_ENTITY.fields[0], name: 'valid_from' }],
      })
    ).toThrow()
  })
})

describe('column names', () => {
  const long = 'f'.repeat(64)
  const wide = (over: object) => ({
    ...SINGLETON_ENTITY,
    table: 'w',
    fields: [{ ...SINGLETON_ENTITY.fields[0], name: long, ...over }],
  })

  test('a field name longer than a Postgres identifier needs a column name', () => {
    expect(() => persistedFields(wide({}))).toThrow(/longer than 63 bytes/)
  })

  test('a column name replaces the field name in the DDL', () => {
    const def = wide({ column: 'short' })
    expect(columnOf(persistedFields(def)[0])).toBe('short')
    expect(entityTableSql(def)[0]).toContain('"short" text')
    expect(entityTableSql(def)[0]).not.toContain(long)
  })

  test('two fields on one column fail', () => {
    const f = SINGLETON_ENTITY.fields[0]
    expect(() =>
      persistedFields({ ...SINGLETON_ENTITY, table: 'd', fields: [f, { ...f, name: 'other', column: f.name }] })
    ).toThrow(/declared twice/)
  })
})
