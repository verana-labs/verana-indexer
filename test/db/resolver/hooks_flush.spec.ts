import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import type { Knex } from 'knex'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { materialHooks } from '../../../src/resolver/hooks'
import type { FetchFn } from '../../../src/resolver/material/fetcher'
import { ResolverRunner } from '../../../src/resolver/runner'
import { WORK_KIND } from '../../../src/resolver/work'
import { party, sign } from '../../helper/resolver/party'
import { didDocument, vp } from '../../helper/resolver/signer'
import { seedSegment, World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

const SERVICE = 'vpr-schemas-service-vtc-vp'
const ENDPOINTS = 12
const KIB = 1024

type Db = Awaited<ReturnType<typeof openTestDb>>
let world: World
let clean: Db
let crashed: Db

beforeEach(async () => {
  world = await World.start()
  clean = await openTestDb()
  crashed = await openTestDb()
})
afterEach(async () => {
  await closeServers()
  await clean.close()
  await crashed.close()
})

// a DID whose Document names endpoints that answer with presentations of 100 KiB, each carrying a credential of one VTJSC
function publish() {
  const a = party(world, 'a.example')
  world.setDid(
    'a.example',
    didDocument({
      did: a.did,
      keys: [{ fragment: 'key-1', key: a.key }],
      services: [
        {
          fragment: SERVICE,
          endpoint: Array.from({ length: ENDPOINTS }, (_, i) => world.url('a.example', `/vp/${i}.json`)),
        },
      ],
    })
  )
  for (let i = 0; i < ENDPOINTS; i++) {
    const credentials = [
      {
        type: ['VerifiableCredential', 'VerifiableTrustCredential'],
        credentialSubject: { id: a.did, pad: `${i}`.repeat(100 * KIB) },
        credentialSchema: { id: world.url('e.example', '/jsc.json'), type: 'JsonSchemaCredential' },
      },
    ]
    world.set('a.example', `/vp/${i}.json`, vp({ holder: a.did, credentials, sign: sign(a) }))
  }
  return a
}

async function prepare(t: Db, did: string) {
  await t.db.raw("UPDATE indexer_state SET vpr_id = 'vna-test' WHERE id = 1")
  await seedSegment(t.db)
  await t.db('verifiable_service_v').insert({
    entry_id: '7',
    id: '7',
    valid_from: '1',
    corporation_id: '1',
    vid: did,
    vs_account: '',
    msg_types: [],
    fee_spend_limit: '[]',
    spend_limit: '[]',
    created: '1',
    modified: '1',
  })
  await t.db('vid_history').insert({ vs_id: '7', vid: did, acquired_at: '2', acquired_height: '2' })
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, 10, 1_000_000)
  await trx('blocks').insert({ height: '10', time_ns: '1000', hash: 'h', tx_count: 0, segment: 1 })
  await trx.commit()
  for (const kind of [WORK_KIND.FETCH_DID, WORK_KIND.REEVALUATE_ENTRY])
    await t.db('resolver_work').insert({
      height: '10',
      kind,
      entity_type: 'VERIFIABLE_SERVICE',
      entity_key: '7',
      entry_id: '7',
      payload: JSON.stringify({ fetch: true, ...(kind === WORK_KIND.FETCH_DID ? { did } : {}) }),
    })
}

const hooks = (fetch: FetchFn, flushBytes: number) => materialHooks({ fetch, concurrency: 4, perHost: 4, flushBytes })

async function phase2(db: Knex, fetch: FetchFn, flushBytes: number) {
  const runner = new ResolverRunner(db, hooks(fetch, flushBytes))
  const prepared = await runner.prepare(10)
  const trx = await db.transaction()
  await runner.commit(trx, 10, prepared)
  await trx.commit()
}

const without = (rows: Record<string, unknown>[]) =>
  rows.map((r) => Object.fromEntries(Object.entries(r).filter(([k]) => k !== 'id' && !k.endsWith('artifact_id'))))

const snapshot = async (db: Knex) => ({
  artifacts: await db('resolver_artifact')
    .orderBy('url')
    .orderBy('kind')
    .select('url', 'kind', 'fetched_height', 'final_url', 'content_type', 'blob_sha256', 'error'),
  blobs: await db('resolver_blob').orderBy('sha256').select('sha256', 'size'),
  presentations: without(await db('did_linked_vp').orderBy('did').orderBy('ord')),
  credentials: without(await db('did_credential').orderBy('did').orderBy('ord')),
  evaluations: without(await db('did_evaluation_v').orderBy('did').orderBy('valid_from')),
  records: without(await db('vtjsc_record_v').orderBy('url')),
  work: await db('resolver_work').orderBy('id').select('kind', 'done', 'done_height'),
})

describe('fetches written ahead of the commit', () => {
  test('a block whose process died after some were written is replayed to the rows of a clean run', async () => {
    const a = publish()
    await prepare(clean, a.did)
    await prepare(crashed, a.did)
    // a flush after about every third body
    const flushBytes = 300 * KIB

    await phase2(clean.db, world.fetchFn(), flushBytes)

    let answered = 0
    const real = world.fetchFn()
    const dying: FetchFn = async (url) => {
      if (url.includes('/vp/') && ++answered > 8) {
        // dies once a write ahead has reached the database
        for (let i = 0; i < 100 && !(await crashed.db('resolver_artifact').first('id')); i++)
          await new Promise((resolve) => setTimeout(resolve, 50))
        throw new Error('process died')
      }
      return real(url)
    }
    await expect(phase2(crashed.db, dying, flushBytes)).rejects.toThrow('process died')
    const written = Number((await crashed.db('resolver_artifact').count('* as n').first())?.n)
    expect(written).toBeGreaterThan(0)
    expect(written).toBeLessThan(ENDPOINTS + 2)
    expect(await crashed.db('did_evaluation_v').count('* as n').first()).toMatchObject({ n: '0' })

    await phase2(crashed.db, world.fetchFn(), flushBytes)

    const expected = await snapshot(clean.db)
    expect(expected.artifacts).toHaveLength(ENDPOINTS + 2)
    expect(expected.records).toHaveLength(1)
    expect(await snapshot(crashed.db)).toEqual(expected)
  })

  test('a block written ahead gives the rows of one written at the commit', async () => {
    const a = publish()
    await prepare(clean, a.did)
    await prepare(crashed, a.did)
    await phase2(clean.db, world.fetchFn(), Number.MAX_SAFE_INTEGER)
    await phase2(crashed.db, world.fetchFn(), 1)
    expect(await snapshot(crashed.db)).toEqual(await snapshot(clean.db))
  })
})

describe('vs_max_document_size at the block of the fetch (IDX-VT-FETCH-5)', () => {
  const version = (t: Db, validFrom: string, validTo: string | null, size: number | null) =>
    t.db('module_params_vs_v').insert({
      entry_id: '1',
      valid_from: validFrom,
      valid_to: validTo,
      vid_rotation_max_transition: '0s',
      vs_creation_fee: '0',
      vs_max_document_size: size === null ? null : JSON.stringify(size),
    })
  const errors = async (t: Db) => {
    const trx = await t.db.transaction()
    const runner = new ResolverRunner(t.db, hooks(world.fetchFn(), Number.MAX_SAFE_INTEGER))
    const prepared = await runner.prepare(10)
    await runner.commit(trx, 10, prepared)
    await trx.commit()
    const rows = await t.db('resolver_artifact').where('kind', 'LINKED_VP').select('error')
    return [...new Set(rows.map((r) => r.error))]
  }
  // each presentation is about 100 KiB
  type Version = [from: string, to: string | null, size: number | null]
  test.each<[string, Version[], (string | null)[]]>([
    ['null is 1,048,576', [['1', null, null]], [null]],
    ['the genesis value', [['1', null, 50 * KIB]], ['TOO_LARGE']],
    [
      'another value from initial_height after a restart',
      [
        ['1', '10', 50 * KIB],
        ['10', null, 300 * KIB],
      ],
      [null],
    ],
    [
      'a change after the block does not apply',
      [
        ['1', '11', 300 * KIB],
        ['11', null, 50 * KIB],
      ],
      [null],
    ],
  ])('%s', async (_, versions, expected) => {
    const a = publish()
    await prepare(clean, a.did)
    for (const [from, to, size] of versions) await version(clean, from, to, size)
    expect(await errors(clean)).toEqual(expected)
  })
})
