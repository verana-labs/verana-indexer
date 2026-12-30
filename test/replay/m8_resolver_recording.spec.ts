import { Buffer } from 'node:buffer'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import knexFactory from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { materialHooks } from '../../src/resolver/hooks'
import { ResolverRunner } from '../../src/resolver/runner'
import type { EcsEntry } from '../../src/resolver/whitelist'
import { startApi, syncRecording } from '../helper/api_harness'
import type { Api } from '../spec/m1b/_harness'

// The live run of the resolver milestone: a restart from an export with a new chain id and three WL-ECS versions, one of them at the
// restart. Replayed with its stored artifacts and a transport that fails the test when it is used. A stage of the replay ends at a block
// with no resolver work: the applier fetches at the end of its source, which the stored artifacts do not serve. The answers of the live run came
// from an earlier resolver: expected.json.gz holds those of this replay, each difference checked against the specification.
const DIR = path.join(process.cwd(), 'test', 'fixtures', 'recordings', 'm8')
const NAME = `${(getConfigForEnv('test').connection as { database: string }).database}_m8_resolver_replay`
// The list of the live run: ecosystem 1 and 4 listed with a time that is later than their creation, 2 with a time that is not a date, 3 with
// a time earlier than its creation (void until relisted), 9999 for an ecosystem that does not exist; the second version relists 3, the third 2
const LATE = '9999-12-31T23:59:59Z'
const entries = (listed: Record<string, string>): EcsEntry[] =>
  Object.entries(listed).map(([id, time]) => ({ id, listed: time }))
const ECS = entries({ '1': LATE, '2': 'not-a-date', '3': '2020-01-01T00:00:00Z', '4': LATE, '9999': LATE })
const ECS_RELISTED = entries({ '1': LATE, '2': 'not-a-date', '3': LATE, '4': LATE, '9999': LATE })
const ECS_AFTER = entries({ '1': LATE, '2': LATE, '3': LATE, '4': LATE, '9999': LATE })
const FULL = {
  evidence: true,
  corporation: true,
  accreditations: true,
  ecosystems: true,
  presentations: true,
  services: true,
  statistics: true,
  credentialClaims: true,
}

interface Expected {
  // the last block of the first chain, the first block of the second WL-ECS version, the DID whose trust the third version changes
  restart: number
  ecsFrom: number
  flipDid: string
  changes: Record<string, string>
  resolve: Record<string, Record<string, string>>
  tables: Record<string, { rows: number; md5: string }>
  upTo: number
}
const expected = JSON.parse(gunzipSync(readFileSync(path.join(DIR, 'expected.json.gz'))).toString('utf8')) as Expected

const sha = (v: unknown): string => createHash('sha256').update(JSON.stringify(v)).digest('hex').slice(0, 20)
const fetched: string[] = []
// the stored material is used; a request is a failure unless it is the bootstrap fetch of a DID that has no material
const transport = async (url: string) => {
  fetched.push(url)
  return { ok: false as const, code: 'UNREACHABLE' as const }
}

async function load(db: Knex): Promise<void> {
  const lines = gunzipSync(readFileSync(path.join(DIR, 'artifacts.jsonl.gz')))
    .toString('utf8')
    .split('\n')
    .filter(Boolean)
    .map((l) => JSON.parse(l) as Record<string, unknown>)
  for (const l of lines.filter((x) => x.t === 'b'))
    await db('resolver_blob').insert({
      sha256: l.sha256,
      bytes: Buffer.from(l.bytes as string, 'base64'),
      size: l.size,
    })
  const art = lines.filter((x) => x.t === 'a').map(({ t: _t, ...row }) => row)
  for (let i = 0; i < art.length; i += 200) await db('resolver_artifact').insert(art.slice(i, i + 200))
  await db.raw(
    `SELECT setval(pg_get_serial_sequence('resolver_artifact', 'id'), (SELECT max(id) FROM resolver_artifact))`
  )
}

const RESTART = expected.restart
const FIRST_AFTER = RESTART + 1

const run = (file: string, whitelist: EcsEntry[], to?: number) =>
  syncRecording(NAME, path.join(DIR, file), {
    to,
    prepare: load,
    applier: (db) => ({
      phase2: new ResolverRunner(db, materialHooks({ fetch: transport, concurrency: 8, perHost: 4 })),
      resolverWork: true,
      ecsWhitelist: whitelist,
      ...(file === 'seg2.jsonl.gz' ? { genesisFile: path.join(DIR, `export-${RESTART}-restart.json`) } : {}),
    }),
  })

let api: Api | undefined
let db: Knex | undefined
const post = async (p: string, body: unknown, height?: number) => {
  const r = await fetch(`${(api as Api).url}${p}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(height ? { 'At-Block-Height': String(height) } : {}) },
    body: JSON.stringify(body),
  })
  return { status: r.status, body: (await r.json()) as unknown }
}

async function answersAt(height: number): Promise<Record<string, string>> {
  const out: Record<string, string> = {}
  for (const did of Object.keys(expected.resolve[String(height)]))
    out[did] = sha((await post('/v5/verifiable-trust/resolve', { did, ...FULL }, height)).body)
  return out
}

async function changes(to: number): Promise<Record<string, string>> {
  const out: Record<string, string> = {}
  let from = '1'
  for (;;) {
    const r = await post('/v5/verifiable-trust/changes', { fromBlock: from, limit: 1000 })
    const b = r.body as { blocks: { block: string; changes: unknown }[]; nextFromBlock: string | null }
    for (const x of b.blocks) if (Number(x.block) <= to) out[x.block] = sha(x.changes)
    if (b.nextFromBlock === null || Number(b.nextFromBlock) > to) return out
    from = b.nextFromBlock
  }
}

// Every resolver table, every column but the digests that the database derives from a key, up to the last block of the recording. What an indexer process start writes is left out of the
// live run and the replay alike: the BOOTSTRAP work, the stream bookkeeping of the envelopes (resolver_envelope holds them), the
// `fetch` flag of the work, and the failed fetches and evaluations of DIDs that never had material
const TABLES: Record<string, string> = {
  resolver_artifact:
    "SELECT ROW(x.id, x.url, x.kind, x.fetched_height, x.final_url, x.content_type, x.blob_sha256, x.error)::text t FROM resolver_artifact x WHERE fetched_height <= $TO AND NOT (kind = 'DID_DOCUMENT' AND error IS NOT NULL AND NOT EXISTS (SELECT 1 FROM resolver_artifact s WHERE s.url = x.url AND s.error IS NULL))",
  resolver_blob: 'SELECT x::text t FROM resolver_blob x',
  resolver_digest_did: 'SELECT x::text t FROM resolver_digest_did x WHERE eval_from <= $TO',
  resolver_envelope: 'SELECT x::text t FROM resolver_envelope x WHERE height <= $TO',
  resolver_envelope_corp: 'SELECT x::text t FROM resolver_envelope_corp x WHERE height <= $TO',
  resolver_issuer_did:
    'SELECT ROW(x.issuer_did, x.did, x.eval_from)::text t FROM resolver_issuer_did x WHERE eval_from <= $TO',
  resolver_presented_vtjsc:
    'SELECT ROW(x.url, x.did, x.eval_from, x.schema_id)::text t FROM resolver_presented_vtjsc x WHERE eval_from <= $TO',
  resolver_vtjsc_did: 'SELECT ROW(x.url, x.did, x.eval_from)::text t FROM resolver_vtjsc_did x WHERE eval_from <= $TO',
  resolver_work:
    "SELECT (to_jsonb(x) - 'id' - 'payload' || jsonb_build_object('payload', x.payload - 'fetch'))::text t FROM resolver_work x WHERE height <= $TO AND kind NOT IN ('BOOTSTRAP', 'RECORD_STREAM')",
  did_evaluation_v:
    'SELECT x::text t FROM did_evaluation_v x WHERE valid_from <= $TO AND NOT (did_document_fetched_height IS NULL AND did_document_error IS NOT NULL)',
}

// The order is bytewise and the text form is pinned, so the fingerprint does not depend on the server's collation or settings
async function fingerprints(db: Knex, upTo: number): Promise<Record<string, { rows: number; md5: string }>> {
  const out: Record<string, { rows: number; md5: string }> = {}
  await db.transaction(async (trx) => {
    await trx.raw(`SET LOCAL TimeZone = 'UTC'`)
    await trx.raw(`SET LOCAL DateStyle = 'ISO, MDY'`)
    await trx.raw(`SET LOCAL extra_float_digits = 1`)
    await trx.raw(`SET LOCAL bytea_output = 'hex'`)
    for (const [name, sql] of Object.entries(TABLES)) {
      const { rows } = await trx.raw(
        `SELECT count(*)::int AS rows, md5(coalesce(string_agg(t, '|' ORDER BY t COLLATE "C"), '')) AS md5 FROM (${sql.replace('$TO', String(upTo))}) x`
      )
      out[name] = rows[0] as { rows: number; md5: string }
    }
  })
  return out
}

describe('the resolver of the live run, replayed with its stored artifacts', () => {
  afterAll(async () => {
    await api?.close()
    await db?.destroy()
  })

  describe(`the first chain, to block ${RESTART}`, () => {
    beforeAll(async () => {
      await run('seg1.jsonl.gz', ECS, expected.ecsFrom - 1)
      await run('seg1.jsonl.gz', ECS_RELISTED)
      api = await startApi(NAME)
    }, 600_000)

    test.each(
      Object.keys(expected.resolve).filter((h) => Number(h) <= RESTART)
    )('Resolve of every DID at block %s equals the stored answer', async (h) => {
      expect(await answersAt(Number(h))).toEqual(expected.resolve[h])
    }, 120_000)

    test('the change stream of every block equals the stored stream', async () => {
      const stored = Object.fromEntries(Object.entries(expected.changes).filter(([h]) => Number(h) <= RESTART))
      expect(await changes(RESTART)).toEqual(stored)
    }, 120_000)

    test('the stored artifacts were used: the replay fetched only DIDs that have no material', () => {
      expect(fetched.filter((u) => !u.endsWith('/.well-known/did.json'))).toEqual([])
    })
  })

  describe('the restart from the export, a new chain id and a new WL-ECS version', () => {
    beforeAll(async () => {
      await api?.close()
      await run('seg2.jsonl.gz', ECS_AFTER)
      api = await startApi(NAME)
      db = knexFactory({
        ...(getConfigForEnv('test') as object),
        connection: { ...(getConfigForEnv('test').connection as object), database: NAME },
      } as Knex.Config)
    }, 600_000)

    test.each(
      Object.keys(expected.resolve).filter((h) => Number(h) > RESTART)
    )('Resolve of every DID at block %s equals the stored answer', async (h) => {
      expect(await answersAt(Number(h))).toEqual(expected.resolve[h])
    }, 120_000)

    test('the answers before the restart are unchanged by it', async () => {
      expect(await answersAt(RESTART)).toEqual(expected.resolve[String(RESTART)])
    }, 120_000)

    test('the change stream of the whole run equals the stored stream', async () => {
      expect(await changes(expected.upTo)).toEqual(expected.changes)
    }, 120_000)

    test('every resolver table equals the stored one, row for row', async () => {
      expect(await fingerprints(db as Knex, expected.upTo)).toEqual(expected.tables)
    })

    test('the result of check 3 is kept for every credential whose schema exists while its evaluation is in force', async () => {
      const { rows } = await (db as Knex).raw(
        `SELECT count(*)::int AS credentials, count(r.ok)::int AS kept, count(*) FILTER (WHERE NOT r.ok)::int AS failed
         FROM did_credential c
         JOIN did_evaluation_v e ON e.did = c.did AND e.valid_from = c.eval_from
         JOIN credential_schema_json s ON s.schema_id = c.vtjsc_schema_id
         LEFT JOIN resolver_conformance r ON r.identity_sha256 = c.identity_sha256
           AND r.json_schema_sha256 = encode(sha256(convert_to(s.json_schema, 'UTF8')), 'hex')
         WHERE c.format = 'W3C_VTC' AND (e.valid_to IS NULL OR e.valid_to > s.created_height)`
      )
      expect(rows[0].kept).toBe(rows[0].credentials)
      expect(rows[0].kept).toBeGreaterThan(rows[0].failed)
      expect(rows[0].failed).toBeGreaterThan(0)
    })

    test('the WL-ECS versions start at the first block, at the relisting and at the restart; the restarts with the same list started none', async () => {
      const rows = await (db as Knex)('ecs_whitelist_version').orderBy('from_height').select('from_height')
      expect(rows.map((v: { from_height: string }) => Number(v.from_height))).toEqual([
        1,
        expected.ecsFrom,
        FIRST_AFTER,
      ])
    })

    test('the WL-ECS list has its third version from the first block after the restart', async () => {
      const r = await post('/v5/verifiable-trust/resolve', { did: expected.flipDid }, RESTART)
      const after = await post('/v5/verifiable-trust/resolve', { did: expected.flipDid }, FIRST_AFTER)
      expect((r.body as { trusted: boolean }).trusted).toBe(false)
      expect((after.body as { trusted: boolean }).trusted).toBe(true)
    })
  })
})
