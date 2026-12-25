import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { applyMigrations, openEmptyDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openEmptyDb>>

beforeEach(async () => {
  t = await openEmptyDb()
})
afterEach(async () => {
  await t.close()
})

describe('M3b migrations', () => {
  test('the document table has the generated folded language key and the nullable modified column', async () => {
    await applyMigrations(t.db)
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

  test('the indexes of the methods are there', async () => {
    await applyMigrations(t.db)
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
    await applyMigrations(t.db)
    const { rows } = await t.db.raw('SELECT indexname FROM pg_indexes WHERE schemaname = current_schema()')
    const names = new Set((rows as { indexname: string }[]).map((r) => r.indexname))
    for (const index of ['governance_framework_version_v_corporation_idx', 'governance_framework_document_v_gfv_idx'])
      expect({ index, has: names.has(index) }).toEqual({ index, has: false })
  })

  test('the history queries of GF-QRY-4 read the acceptance items through their indexes', async () => {
    await applyMigrations(t.db)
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
