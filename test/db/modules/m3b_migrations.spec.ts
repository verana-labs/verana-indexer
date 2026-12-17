import path from 'node:path'
import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { listMigrationFiles, MIGRATION_NAME } from '../../../src/common/utils/migrations'
import { openEmptyDb } from '../core/harness'

const dir = path.join(process.cwd(), 'src', 'migrations')
const all = listMigrationFiles(dir, '.ts').map((f) => f.slice(0, -3))
const files = all.filter((f) => f.startsWith('m3b_'))
const before = all.filter((f) => f < 'm3b_')

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

const load = (name: string): Promise<{ up(k: Knex): Promise<void>; down(k: Knex): Promise<void> }> =>
  import(path.join(dir, name))

const upTo = async (names: string[]): Promise<void> => {
  for (const name of names) await (await load(name)).up(t.db)
}

const tables = async (): Promise<string[]> => {
  const { rows } = await t.db.raw(
    'SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename'
  )
  return (rows as { tablename: string }[]).map((r) => r.tablename)
}

// Columns, nullability and generation of every table, and every index definition
const shape = async (): Promise<{ columns: unknown[]; indexes: unknown[] }> => {
  const columns = await t.db.raw(
    `SELECT table_name, column_name, data_type, is_nullable, is_generated FROM information_schema.columns
     WHERE table_schema = current_schema() ORDER BY 1, 2`
  )
  const indexes = await t.db.raw(
    'SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = current_schema() ORDER BY 1, 2'
  )
  return { columns: columns.rows, indexes: indexes.rows }
}

describe('M3b migrations', () => {
  test('there is one gf migration and its name is valid', () => {
    expect(files).toEqual(['m3b_gf_001_governance_frameworks'])
    for (const name of files) expect(MIGRATION_NAME.test(name)).toBe(true)
  })

  test('up adds the two entities and the language key, down removes exactly them, and up again restores the shape', async () => {
    await upTo(before)
    const base = await tables()
    const baseShape = await shape()
    await upTo(files)
    const created = await tables()
    expect(created.filter((n) => !base.includes(n))).toEqual([
      'ecosystem_acceptance_keys',
      'ecosystem_acceptance_v',
      'network_governance_keys',
      'network_governance_v',
    ])
    const upShape = await shape()
    for (const name of [...files].reverse()) await (await load(name)).down(t.db)
    expect(await tables()).toEqual(base)
    expect(await shape()).toEqual(baseShape)
    await upTo(files)
    expect(await shape()).toEqual(upShape)
  })

  test('the document table has the generated folded language key and the nullable modified column', async () => {
    await upTo([...before, ...files])
    const { rows } = await t.db.raw(
      `SELECT column_name, is_nullable, is_generated FROM information_schema.columns
       WHERE table_schema = current_schema() AND table_name = 'governance_framework_document_v'
       AND column_name IN ('modified', 'language_key', 'created') ORDER BY 1`
    )
    expect(rows).toEqual([
      { column_name: 'created', is_nullable: 'NO', is_generated: 'NEVER' },
      { column_name: 'language_key', is_nullable: 'YES', is_generated: 'ALWAYS' },
      { column_name: 'modified', is_nullable: 'YES', is_generated: 'NEVER' },
    ])
    await t.db('governance_framework_document_v').insert([
      { entry_id: 1, valid_from: 1, id: 1, gfv_id: 1, created: 5, language: 'zh-Hant-TW', url: 'u', digest_sri: 'd' },
      { entry_id: 2, valid_from: 1, id: 2, gfv_id: 1, created: 5, language: 'EN', url: 'u', digest_sri: 'd' },
      { entry_id: 3, valid_from: 1, id: 3, gfv_id: 1, created: 5, language: 'en-US-x-ABCD', url: 'u', digest_sri: 'd' },
    ])
    const keys = await t.db('governance_framework_document_v').select('language', 'language_key').orderBy('entry_id')
    expect(keys).toEqual([
      { language: 'zh-Hant-TW', language_key: 'zh-hant-tw' },
      { language: 'EN', language_key: 'en' },
      { language: 'en-US-x-ABCD', language_key: 'en-us-x-abcd' },
    ])
  })

  test('A3 rows M2 stored without times take the first segment genesis time in whole seconds', async () => {
    await upTo(before)
    // the columns as an earlier build of m2_co_001 made them
    await t.db.raw('ALTER TABLE governance_framework_version_v ALTER COLUMN created DROP NOT NULL')
    await t.db.raw('ALTER TABLE governance_framework_document_v ALTER COLUMN created DROP NOT NULL')
    await t.db.raw('ALTER TABLE governance_framework_document_v DROP COLUMN modified')
    const g = 1764597200123456789n
    await t.db('segments').insert({
      seq: 1,
      chain_id: 'c-1',
      kind: 'FIRST',
      initial_height: 1,
      genesis_time_ns: g.toString(),
    })
    const version = (id: number, corporation: number | null, v: number) => ({
      entry_id: id,
      valid_from: 1,
      id,
      ecosystem_id: null,
      corporation_id: corporation,
      created: null,
      version: v,
      active_since: null,
    })
    await t.db('governance_framework_version_v').insert([version(1, 1, 1), version(2, 1, 2), version(3, null, 1)])
    await t.db('governance_framework_document_v').insert({
      entry_id: 1,
      valid_from: 1,
      id: 1,
      gfv_id: 1,
      created: null,
      language: 'en',
      url: 'u',
      digest_sri: 'd',
    })
    await upTo(files)
    const second = (1764597200n * 1000000000n).toString()
    const rows = await t.db('governance_framework_version_v').select('id', 'created', 'active_since').orderBy('id')
    expect(rows).toEqual([
      { id: '1', created: second, active_since: second },
      { id: '2', created: second, active_since: null },
      { id: '3', created: second, active_since: null },
    ])
    expect(await t.db('governance_framework_document_v').first('created')).toEqual({ created: second })
  })

  test('the indexes of the methods are there', async () => {
    await upTo([...before, ...files])
    const { rows } = await t.db.raw('SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()')
    const names = new Set((rows as { indexname: string }[]).map((r) => r.indexname))
    for (const index of [
      'governance_framework_version_v_ecosystem_idx',
      'governance_framework_version_v_owner_idx',
      'governance_framework_document_v_language_idx',
      'ecosystem_acceptance_v_ecosystem_idx',
      'ecosystem_acceptance_v_corporation_idx',
      'ecosystem_acceptance_keys_live_idx',
      'activity_items_acceptance_ecosystem_idx',
      'activity_items_acceptance_corporation_idx',
      'activity_items_acceptance_version_idx',
      'activity_items_network_acceptance_idx',
      'activity_items_network_acceptance_id_idx',
    ])
      expect({ index, has: names.has(index) }).toEqual({ index, has: true })
  })

  test('the indexes the owner and language indexes cover are not created', async () => {
    await upTo([...before, ...files])
    const { rows } = await t.db.raw('SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()')
    const names = new Set((rows as { indexname: string }[]).map((r) => r.indexname))
    for (const index of ['governance_framework_version_v_corporation_idx', 'governance_framework_document_v_gfv_idx'])
      expect({ index, has: names.has(index) }).toEqual({ index, has: false })
  })

  test('the history queries of GF-QRY-4 read the acceptance items through their indexes', async () => {
    await upTo([...before, ...files])
    await t.db.raw(`
      INSERT INTO activity_items (id, height, time_ns, origin, entity_type, entity_key, changes)
      SELECT n, n, n, 'TX',
        CASE n % 3 WHEN 0 THEN 'ECOSYSTEM_ACCEPTANCE' WHEN 1 THEN 'CORPORATION' ELSE 'VERIFIABLE_SERVICE' END,
        CASE n % 3 WHEN 0 THEN (n % 7)::text || '/' || (n % 13)::text ELSE (n % 200)::text END,
        CASE WHEN n % 6 = 1 THEN '{"accepted_ngf_version": 1}'::jsonb ELSE '{}'::jsonb END
      FROM generate_series(1, 20000) AS n
    `)
    await t.db.raw('ANALYZE activity_items')
    const explain = async (sql: string): Promise<string> => {
      let rows: Record<string, string>[] = []
      await t.db.transaction(async (trx) => {
        await trx.raw('SET LOCAL enable_seqscan = off')
        await trx.raw('SET LOCAL enable_bitmapscan = off')
        rows = (await trx.raw(`EXPLAIN ${sql}`)).rows
      })
      return rows.map((r) => r['QUERY PLAN']).join('\n')
    }
    const used = (plan: string, index: string) => expect(plan).toContain(index)
    used(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE' AND split_part(entity_key, '/', 1) = '7' ORDER BY id DESC LIMIT 64`
      ),
      'activity_items_acceptance_ecosystem_idx'
    )
    used(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE' AND split_part(entity_key, '/', 2) = '12' ORDER BY id DESC LIMIT 64`
      ),
      'activity_items_acceptance_corporation_idx'
    )
    const named = `COALESCE(changes->>'version', attributes->>'version')`
    used(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'ECOSYSTEM_ACCEPTANCE' AND split_part(entity_key, '/', 1) = '7'
         AND ${named} = '2' ORDER BY id DESC LIMIT 64`
      ),
      'activity_items_acceptance_version_idx'
    )
    used(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version' AND entity_key = '12' ORDER BY id DESC LIMIT 64`
      ),
      'activity_items_network_acceptance_idx'
    )
    used(
      await explain(
        `SELECT id FROM activity_items WHERE entity_type = 'CORPORATION' AND changes \\? 'accepted_ngf_version' ORDER BY id DESC LIMIT 64`
      ),
      'activity_items_network_acceptance_id_idx'
    )
  })
})
