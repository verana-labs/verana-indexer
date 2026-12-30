import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { materialHooks } from '../../../src/resolver/hooks'
import { ResolverRunner } from '../../../src/resolver/runner'
import { SqlStateReader } from '../../../src/resolver/state'
import { ENTITY, WORK_KIND, type WorkKind, type WorkPayload } from '../../../src/resolver/work'
import { party, publishParty, publishVtjsc, selfVtc } from '../../helper/resolver/party'
import { createKey, signDocument, sriOracle } from '../../helper/resolver/signer'
import { seedSegment, World } from '../../helper/resolver/world'
import { closeServers } from '../../unit/resolver/fetch/helpers'
import { openTestDb } from '../core/harness'

let t: Awaited<ReturnType<typeof openTestDb>>
let world: World

beforeEach(async () => {
  t = await openTestDb()
  world = await World.start()
  await t.db.raw("UPDATE indexer_state SET vpr_id = 'vna-test' WHERE id = 1")
  await seedSegment(t.db)
})
afterEach(async () => {
  await closeServers()
  await t.close()
})

async function entry(vsId: number, vid: string) {
  await t.db('verifiable_service_v').insert({
    entry_id: String(vsId),
    id: String(vsId),
    valid_from: '1',
    corporation_id: '1',
    vid,
    vs_account: '',
    msg_types: [],
    fee_spend_limit: '[]',
    spend_limit: '[]',
    created: '1',
    modified: '1',
  })
  await t.db('vid_history').insert({ vs_id: String(vsId), vid, acquired_at: '2', acquired_height: '2' })
}

async function block(height: number) {
  const trx = await t.db.transaction()
  await ensureBlockPartitions(trx, height, 1_000_000)
  await trx('blocks').insert({ height: String(height), time_ns: '1000', hash: 'h', tx_count: 0, segment: 1 })
  await trx.commit()
}

async function work(
  height: number,
  kind: WorkKind,
  key: string,
  entryId: number | null,
  payload: Partial<WorkPayload>
) {
  await t.db('resolver_work').insert({
    height: String(height),
    kind,
    entity_type: ENTITY.VERIFIABLE_SERVICE,
    entity_key: key,
    entry_id: entryId === null ? null : String(entryId),
    payload: JSON.stringify({ fetch: true, ...payload }),
  })
}

const SERVICE = 'vpr-schemas-service-vtc-vp'

describe('the fetch wave', () => {
  async function publish(count: number) {
    const eco = party(world, 'e.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const dids: string[] = []
    for (let i = 1; i <= count; i++) {
      const p = party(world, `${'abcd'[i - 1]}.example`)
      publishParty(world, p, [
        {
          fragment: SERVICE,
          path: '/vp.json',
          credentials: [selfVtc(world, p, { id: `urn:uuid:${i}`, schemaUrl: jsc, claims: { name: `n${i}` } })],
        },
      ])
      await entry(i, p.did)
      await work(10, WORK_KIND.FETCH_DID, String(i), i, { did: p.did })
      dids.push(p.did)
    }
    return { jsc, dids }
  }

  function counted(limit: number) {
    const peak = { now: 0, max: 0 }
    const inner = world.fetchFn()
    const fetch: typeof inner = async (url) => {
      peak.now++
      peak.max = Math.max(peak.max, peak.now)
      try {
        return await inner(url)
      } finally {
        peak.now--
      }
    }
    return { peak, hooks: materialHooks({ fetch, concurrency: limit, perHost: limit, chunk: 2 }) }
  }

  test('a wave of many DIDs keeps a bounded set in flight and writes the records of each round before the next', async () => {
    const { jsc, dids } = await publish(4)
    await block(10)
    const { peak, hooks } = counted(2)
    const runner = new ResolverRunner(t.db, hooks)
    const prepared = await runner.prepare(10)
    expect(peak.max).toBeLessThanOrEqual(2)
    expect(prepared.fetched.attempted).toEqual([...dids].sort())
    // the first round is stored already, the records of the last one wait for the commit
    const stored = await t.db('resolver_artifact').count('id as n').first()
    expect(Number(stored?.n)).toBe(5)
    expect(prepared.fetched.records.map((r) => r.kind).sort()).toEqual([
      'DID_DOCUMENT',
      'DID_DOCUMENT',
      'LINKED_VP',
      'LINKED_VP',
    ])
    expect(world.hitsOf('e.example', '/jsc.json')).toBe(1)
    const trx = await t.db.transaction()
    await runner.commit(trx, 10, prepared)
    await trx.commit()
    expect(await t.db('did_evaluation_v').count('did as n').first()).toMatchObject({ n: '4' })
    expect(await t.db('did_credential').count('did as n').first()).toMatchObject({ n: '4' })
    expect(await t.db('vtjsc_record_v').where({ url: jsc })).toHaveLength(1)
    expect(await t.db('resolver_artifact').count('id as n').first()).toMatchObject({ n: '9' })
  })

  test('a wave run again after a crash overwrites the records it wrote', async () => {
    await publish(4)
    await block(10)
    const runner = new ResolverRunner(t.db, counted(2).hooks)
    await runner.prepare(10)
    const again = await runner.prepare(10)
    expect(again.fetched.fetchedDids).toBe(4)
    expect(await t.db('resolver_artifact').count('id as n').first()).toMatchObject({ n: '5' })
  })
})

describe('proofs with two keys (spec L5934)', () => {
  test('the verification method and key of every proof of a credential are stored and read back', async () => {
    const eco = party(world, 'e.example')
    const jsc = publishVtjsc(world, eco, '/jsc.json')
    const p = party(world, 'a.example')
    const second = createKey('ed25519', 'second')
    const one = selfVtc(world, p, { id: 'urn:uuid:a', schemaUrl: jsc })
    const other = signDocument(one, { key: second, verificationMethod: `${p.did}#key-2` })
    const dual = { ...one, proof: [one.proof, other.proof] }
    const doc = publishParty(world, p, [{ fragment: SERVICE, path: '/vp.json', credentials: [dual] }]) as Record<
      string,
      unknown[]
    >
    const id = `${p.did}#key-2`
    doc.verificationMethod.push({ id, type: 'Multikey', controller: p.did, publicKeyMultibase: second.multibase })
    doc.assertionMethod.push(id)
    world.setDid(p.host, doc)
    await entry(1, p.did)
    await block(10)
    await work(10, WORK_KIND.FETCH_DID, '1', 1, { did: p.did })
    const runner = new ResolverRunner(t.db, materialHooks({ fetch: world.fetchFn(), concurrency: 8, perHost: 4 }))
    const prepared = await runner.prepare(10)
    const trx = await t.db.transaction()
    await runner.commit(trx, 10, prepared)
    await trx.commit()
    const row = await t.db('did_credential').where({ did: p.did }).first()
    expect(row.proof_valid).toBe(true)
    expect(row.proof_method).toBe(`${p.did}#key-1`)
    const noEnd = { expires: null, revoked: null }
    expect(row.proof_keys).toEqual([
      { verificationMethod: `${p.did}#key-1`, digestSri: sriOracle(doc.verificationMethod[0]), ...noEnd },
      { verificationMethod: id, digestSri: sriOracle(doc.verificationMethod[1]), ...noEnd },
    ])
    const material = await new SqlStateReader(t.db, { height: 10, timeNs: 1000n, head: false }).material(p.did)
    expect(material?.credentials[0].proof.keys).toEqual(row.proof_keys)
  })
})
