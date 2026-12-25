import path from 'node:path'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import { loadRoutes } from '../../../../src/api/framework/registry'
import { loadRegistry } from '../../../../src/core/registry'
import { M0_DIR } from '../../../helper/recordings'
import { type ApiFixture, openApiFixture } from '../harness'

// biome-ignore lint/suspicious/noExplicitAny: plan nodes are read freely
type Any = any

let fx: ApiFixture
let eco = ''

beforeAll(async () => {
  const files = ['seg1.jsonl.gz', 'seg2.jsonl.gz'].map((f) => path.join(M0_DIR, f))
  fx = await openApiFixture({ registry: await loadRegistry(), routes: await loadRoutes(), files })
  const { db } = fx.t
  const part = await db('participation_trust_deposit_v').where({ entry_id: '2' }).whereNull('valid_to').first()
  const schema = await db('credential_schema_v').where({ entry_id: part.schema_id }).whereNull('valid_to').first()
  eco = String(schema.ecosystem_id)
  // 4000 holdings (accreditations and participation deposits each) of 40 schemas of 40 other ecosystems
  const copy = (table: string, key: string, base: string, shape: string) =>
    db.raw(
      `INSERT INTO ${table}
       SELECT (jsonb_populate_record(NULL::${table}, to_jsonb(r) || ${shape})).*
       FROM ${table} r, generate_series(1, 4000) gs WHERE r.${key} = ? AND r.valid_to IS NULL`,
      [base]
    )
  const acc = await db('accreditation_v').whereNull('valid_to').where('deleted', false).first()
  const sch = await db('credential_schema_v').where({ entry_id: part.schema_id }).whereNull('valid_to').first()
  await db.raw(
    `INSERT INTO credential_schema_v
     SELECT (jsonb_populate_record(NULL::credential_schema_v, to_jsonb(r) ||
       jsonb_build_object('entry_id', 9000000 + gs, 'id', 9000000 + gs, 'ecosystem_id', 9000000 + gs))).*
     FROM credential_schema_v r, generate_series(1, 40) gs WHERE r.entry_id = ? AND r.valid_to IS NULL`,
    [sch.entry_id]
  )
  const shape = `jsonb_build_object('entry_id', 8000000 + gs, 'id', 8000000 + gs, 'schema_id', 9000000 + (gs % 40) + 1)`
  await copy('accreditation_v', 'entry_id', String(acc.entry_id), shape)
  const ptd = `jsonb_build_object('entry_id', 8000000 + gs, 'schema_id', 9000000 + (gs % 40) + 1)`
  await copy('participation_trust_deposit_v', 'entry_id', '2', ptd)
  await db.raw('ANALYZE')
}, 600000)
afterAll(async () => {
  await fx?.close()
})

const walk = (node: Any, out: Any[] = []): Any[] => {
  out.push(node)
  for (const child of node.Plans ?? []) walk(child, out)
  return out
}

describe('RV proofs, M5a2', () => {
  test('RV-M5a2-1: ES-QRY-4 reads only the holdings of the ecosystem, not every holding of the chain', async () => {
    const { db } = fx.t
    const seen: { sql: string; bindings: unknown[] }[] = []
    const listener = (q: { sql: string; bindings: unknown[] }) => {
      if (/UNION/.test(q.sql) && /participation_trust_deposit_v/.test(q.sql)) seen.push(q)
    }
    db.on('query', listener)
    const res = await fx.get(`/v5/ecosystem/participants?ecosystem_id=${eco}`)
    db.removeListener('query', listener)
    expect(res.status).toBe(200)
    expect(seen.length).toBeGreaterThan(0)

    const conn = await db.client.acquireConnection()
    try {
      const { rows } = await conn.query(`EXPLAIN (ANALYZE, FORMAT JSON) ${seen[0].sql}`, seen[0].bindings)
      const plan = rows[0]['QUERY PLAN'][0].Plan
      const appended = walk(plan).find((n) => n['Node Type'] === 'Append')
      expect(appended).toBeDefined()
      // the ecosystem holds a handful of rows; 8000 filler holdings belong to other ecosystems
      expect(appended['Actual Rows'] * (appended['Actual Loops'] ?? 1)).toBeLessThan(200)
    } finally {
      await db.client.releaseConnection(conn)
    }
  }, 120000)
})
