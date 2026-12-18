import { readFileSync } from 'node:fs'
import path from 'node:path'
import { gunzipSync } from 'node:zlib'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { scaledOf } from '../../src/modules/td/decimal'
import { syncRecording } from '../helper/api_harness'
import { closureDifference } from '../helper/m5b_closure'
import { M5B_DIR } from '../helper/recordings'
import { readBlocks } from './recording'

// The m5b recording and its synthetic roles-and-barred fixture
const DIR = M5B_DIR
const suite = describe

const nameOf = (tag: string): string =>
  `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m5b_u0_${tag}`

const databaseOf = (name: string): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

const SLASH = 'slash_participation_trust_deposit'

async function slashEventsIn(files: string[]): Promise<number> {
  let n = 0
  for (const file of files)
    for await (const b of readBlocks(file)) {
      const events = [
        ...(b.block_results.finalize_block_events ?? []),
        ...(b.block_results.txs_results ?? []).flatMap((r) => r.events),
      ]
      n += events.filter((e) => e.type === SLASH).length
    }
  return n
}

interface Live {
  vs_id: string
  schema_id: string
  role: string
  tu: string
}

// The scoped sums of the live deposits, as the metric rows must read at the head
async function expectations(db: Knex): Promise<Map<string, bigint>> {
  const live = (await db('participation_trust_deposit_v').whereNull('valid_to').where('deleted', false)) as Live[]
  const schemas = new Map<string, string>(
    (await db('credential_schema_v').whereNull('valid_to').select('id', 'ecosystem_id')).map(
      (r: { id: string; ecosystem_id: string }) => [String(r.id), String(r.ecosystem_id)]
    )
  )
  const owners = new Map<string, string>(
    (await db('verifiable_service_v').whereNull('valid_to').select('id', 'corporation_id')).map(
      (r: { id: string; corporation_id: string }) => [String(r.id), String(r.corporation_id)]
    )
  )
  const keys = new Map<string, string>(
    (await db('participation_metric_keys').select('id', 'vs_id', 'schema_id', 'role')).map(
      (r: { id: string; vs_id: string; schema_id: string; role: string }) => [
        `${r.vs_id}/${r.schema_id}/${r.role}`,
        String(r.id),
      ]
    )
  )
  const out = new Map<string, bigint>()
  const add = (k: string, v: bigint) => out.set(k, (out.get(k) ?? BigInt(0)) + v)
  for (const d of live) {
    const tu = scaledOf(d.tu)
    const key = keys.get(`${d.vs_id}/${d.schema_id}/${d.role}`)
    if (key !== undefined) add(`PARTICIPATION_KEY/${key}`, tu)
    add(`CREDENTIAL_SCHEMA/${d.schema_id}`, tu)
    const eco = schemas.get(String(d.schema_id))
    if (eco !== undefined) add(`ECOSYSTEM/${eco}`, tu)
    const owner = owners.get(String(d.vs_id))
    if (owner !== undefined) add(`CORPORATION/${owner}`, tu)
    add(`VERIFIABLE_SERVICE/${d.vs_id}`, tu)
    add('GLOBAL/0', tu)
  }
  return out
}

async function checkHead(name: string, slashes: number): Promise<{ scopes: number; live: number }> {
  const db = databaseOf(name)
  try {
    expect(await closureDifference(db)).toEqual({ missing: 0, extra: 0 })
    const want = await expectations(db)
    const rows = (await db('entity_metric_current').where('metric', 'tu')) as {
      kind: string
      id: string
      value: string
    }[]
    const have = new Map(rows.map((r) => [`${r.kind}/${r.id}`, BigInt(r.value)]))
    for (const [k, v] of want) expect([k, have.get(k) ?? BigInt(0)]).toEqual([k, v])
    for (const [k, v] of have) if (!want.has(k)) expect([k, v]).toEqual([k, BigInt(0)])
    const events = (await db('entity_metric_current')
      .where({ kind: 'GLOBAL', id: 0, metric: 'ecosystem_slash_events' })
      .first()) as { value: string } | undefined
    expect(BigInt(events?.value ?? 0)).toBe(BigInt(slashes))
    const live = await db('participation_trust_deposit_v').whereNull('valid_to').where('deleted', false).count('* as n')
    return { scopes: want.size, live: Number((live[0] as { n: string }).n) }
  } finally {
    await db.destroy()
  }
}

suite('the closure and the participation metrics over the m5b recording', () => {
  const seg = (f: string) => path.join(DIR, f)
  const synthetic = (f: string) => path.join(DIR, 'synthetic', f)

  test('the first segment: the closure is the walk of the validators and tu is the sum of the live deposits', async () => {
    const name = nameOf('seg1')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    const seen = await checkHead(name, await slashEventsIn([seg('seg1.jsonl.gz')]))
    expect(seen.live).toBeGreaterThan(0)
    expect(seen.scopes).toBeGreaterThan(0)
  }, 600000)

  test('the restart segment keeps the same', async () => {
    const name = nameOf('seg1_seg2')
    await syncRecording(name, seg('seg1.jsonl.gz'))
    await syncRecording(name, seg('seg2.jsonl.gz'))
    await checkHead(name, await slashEventsIn([seg('seg1.jsonl.gz'), seg('seg2.jsonl.gz')]))
  }, 600000)

  describe('the synthetic roles and barred fixture', () => {
    test('its genesis carries holder and verifier grantor accreditations, and the run loads on the first segment', async () => {
      const genesis = JSON.parse(gunzipSync(readFileSync(synthetic('genesis-roles-barred.json.gz'))).toString('utf8'))
      const entries = (genesis.app_state ?? genesis).ac.accreditations as { role: string }[]
      const roles = new Set(entries.map((e) => e.role))
      expect(roles.has('HOLDER')).toBe(true)
      expect(roles.has('VERIFIER_GRANTOR')).toBe(true)

      const name = nameOf('roles_barred')
      await syncRecording(name, seg('seg1.jsonl.gz'))
      await syncRecording(name, synthetic('run-roles-barred.jsonl.gz'))
      await checkHead(name, await slashEventsIn([seg('seg1.jsonl.gz')]))
      const db = databaseOf(name)
      try {
        const held = await db('accreditation_v')
          .whereNull('valid_to')
          .whereIn('role', ['HOLDER', 'VERIFIER_GRANTOR'])
          .count('* as n')
        expect(Number((held[0] as { n: string }).n)).toBeGreaterThan(0)
        const barred = await db('participation_trust_deposit_v')
          .whereNull('valid_to')
          .where('deleted', false)
          .where((q) => q.where('excluded', true).orWhere('unrepaid_slash', '>', 0))
        expect(barred.length).toBeGreaterThan(0)
      } finally {
        await db.destroy()
      }
    }, 600000)
  })
})
