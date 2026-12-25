import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { ensureBlockPartitions } from '../../../src/core/store/partitions'
import { materialHooks } from '../../../src/resolver/hooks'
import { ResolverRunner } from '../../../src/resolver/runner'
import { ENTITY, WORK_KIND } from '../../../src/resolver/work'
import { party, publishParty, publishVtjsc, selfVtc } from '../../helper/resolver/party'
import { didDocument } from '../../helper/resolver/signer'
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

const SERVICE = 'vpr-schemas-service-vtc-vp'
const AGENT = 'https://a.example/agent'
type Kind = 'DID_DOCUMENT' | 'LINKED_VP' | 'VTJSC'

async function phase2(height: number) {
  const trx0 = await t.db.transaction()
  await ensureBlockPartitions(trx0, height, 1_000_000)
  await trx0('blocks').insert({ height: String(height), time_ns: '1000', hash: 'h', tx_count: 0, segment: 1 })
  await trx0.commit()
  await t.db('resolver_work').insert({
    height: String(height),
    kind: WORK_KIND.FETCH_DID,
    entity_type: ENTITY.VERIFIABLE_SERVICE,
    entity_key: '7',
    entry_id: '7',
    payload: JSON.stringify({ fetch: true, did: world.did('a.example') }),
  })
  const runner = new ResolverRunner(t.db, materialHooks({ fetch: world.fetchFn(), concurrency: 8, perHost: 4 }))
  const prepared = await runner.prepare(height)
  const trx = await t.db.transaction()
  await runner.commit(trx, height, prepared)
  await trx.commit()
}

function publish() {
  const eco = party(world, 'e.example')
  const jsc = publishVtjsc(world, eco, '/jsc.json')
  world.setDid('e.example', didDocument({ did: eco.did, keys: [{ fragment: 'key-1', key: eco.key }] }))
  const p = party(world, 'a.example')
  publishParty(
    world,
    p,
    [{ fragment: SERVICE, path: '/vp.json', credentials: [selfVtc(world, p, { id: 'urn:uuid:a', schemaUrl: jsc })] }],
    { services: [{ fragment: 'agent', type: 'X', endpoint: AGENT }] }
  )
  return p
}

const WHERE: Record<Kind, [string, string]> = {
  DID_DOCUMENT: ['a.example', '/.well-known/did.json'],
  LINKED_VP: ['a.example', '/vp.json'],
  VTJSC: ['e.example', '/jsc.json'],
}

const deep = '['.repeat(10_000) + ']'.repeat(10_000)
function good(kind: Kind): Record<string, unknown> {
  const [host, path] = WHERE[kind]
  const doc = world.docs.get(`${host}${path}`)?.body
  return (typeof doc === 'string' ? JSON.parse(doc) : doc) as Record<string, unknown>
}

// the document with `raw`, a JSON value as written in the body, where a member of it is stored or compared
function holding(kind: Kind, raw: string): string {
  const doc = good(kind)
  if (kind === 'DID_DOCUMENT')
    return JSON.stringify({
      ...doc,
      service: [...(doc.service as unknown[]), { id: '#agent', type: 'X', serviceEndpoint: '@@' }],
    }).replace('"@@"', raw)
  if (kind === 'LINKED_VP')
    return JSON.stringify({
      ...doc,
      verifiableCredential: [...(doc.verifiableCredential as unknown[]), { id: 'urn:other', type: ['Other'], x: '@@' }],
    }).replace('"@@"', raw)
  const subject = doc.credentialSubject as Record<string, unknown>
  return JSON.stringify({ ...doc, credentialSubject: { ...subject, digestSRI: '@@' } }).replace('"@@"', raw)
}

const bodies: [string, (kind: Kind) => string][] = [
  ['a body that is not JSON', () => '<html>not json</html>'],
  ['a NUL in a string', (k) => holding(k, '"a\\u0000b"')],
  ['a lone surrogate in a string', (k) => holding(k, '"a\\ud800b"')],
  ['a lone surrogate in a member name', (k) => holding(k, '{"a\\ud800b":1}')],
  ['a number no double holds', (k) => holding(k, '1e999')],
  ['nesting 10,000 levels deep', (k) => holding(k, deep)],
]

const view = async () => ({
  artifacts: (await t.db('resolver_artifact').orderBy(['kind', 'fetched_height'])).map((a) => [
    a.kind,
    a.fetched_height,
    a.error,
  ]),
  evaluations: (await t.db('did_evaluation_v').orderBy('valid_from')).map((e) => [
    e.valid_from,
    e.did_document_fetched_height,
    e.did_document_error,
  ]),
  presentations: await t.db('did_linked_vp').orderBy('eval_from').select('eval_from', 'fetched', 'error'),
  records: await t.db('vtjsc_record_v').orderBy('valid_from').select('valid_from', 'resolves', 'error'),
})

// a refused body is a failed fetch, as a body that is not JSON is: the earlier copy stays through the first
const EXPECTED: Record<Kind, Awaited<ReturnType<typeof view>>> = {
  DID_DOCUMENT: {
    artifacts: [
      ['DID_DOCUMENT', '10', null],
      ['DID_DOCUMENT', '20', 'UNREACHABLE'],
      ['DID_DOCUMENT', '30', 'UNREACHABLE'],
      ['LINKED_VP', '10', null],
      ['LINKED_VP', '20', null],
      ['VTJSC', '10', null],
      ['VTJSC', '20', null],
    ],
    evaluations: [
      ['10', '10', null],
      ['20', '10', 'UNREACHABLE'],
      ['30', null, 'UNREACHABLE'],
    ],
    presentations: [
      { eval_from: '10', fetched: true, error: null },
      { eval_from: '20', fetched: true, error: null },
    ],
    records: [
      { valid_from: '10', resolves: true, error: null },
      { valid_from: '20', resolves: true, error: null },
    ],
  },
  LINKED_VP: {
    artifacts: [
      ['DID_DOCUMENT', '10', null],
      ['DID_DOCUMENT', '20', null],
      ['DID_DOCUMENT', '30', null],
      ['LINKED_VP', '10', null],
      ['LINKED_VP', '20', 'UNREACHABLE'],
      ['LINKED_VP', '30', 'UNREACHABLE'],
      ['VTJSC', '10', null],
      ['VTJSC', '20', null],
    ],
    evaluations: [
      ['10', '10', null],
      ['20', '20', null],
      ['30', '30', null],
    ],
    presentations: [
      { eval_from: '10', fetched: true, error: null },
      { eval_from: '20', fetched: true, error: 'UNREACHABLE' },
      { eval_from: '30', fetched: false, error: 'UNREACHABLE' },
    ],
    records: [
      { valid_from: '10', resolves: true, error: null },
      { valid_from: '20', resolves: true, error: null },
    ],
  },
  VTJSC: {
    artifacts: [
      ['DID_DOCUMENT', '10', null],
      ['DID_DOCUMENT', '20', null],
      ['DID_DOCUMENT', '30', null],
      ['LINKED_VP', '10', null],
      ['LINKED_VP', '20', null],
      ['LINKED_VP', '30', null],
      ['VTJSC', '10', null],
      ['VTJSC', '20', 'UNREACHABLE'],
      ['VTJSC', '30', 'UNREACHABLE'],
    ],
    evaluations: [
      ['10', '10', null],
      ['20', '20', null],
      ['30', '30', null],
    ],
    presentations: [
      { eval_from: '10', fetched: true, error: null },
      { eval_from: '20', fetched: true, error: null },
      { eval_from: '30', fetched: true, error: null },
    ],
    records: [
      { valid_from: '10', resolves: true, error: null },
      { valid_from: '20', resolves: true, error: 'UNREACHABLE' },
      { valid_from: '30', resolves: false, error: 'UNREACHABLE' },
    ],
  },
}

describe.each(['DID_DOCUMENT', 'LINKED_VP', 'VTJSC'] as Kind[])('a refused body of a %s', (kind) => {
  test.each(bodies)('%s', async (_name, make) => {
    const p = publish()
    await t.db('verifiable_service_v').insert({
      entry_id: '7',
      id: '7',
      valid_from: '1',
      corporation_id: '1',
      vid: p.did,
      vs_account: '',
      msg_types: [],
      fee_spend_limit: '[]',
      spend_limit: '[]',
      created: '1',
      modified: '1',
    })
    await t.db('vid_history').insert({ vs_id: '7', vid: p.did, acquired_at: '2', acquired_height: '2' })
    await phase2(10)
    const [host, path] = WHERE[kind]
    world.set(host, path, make(kind))
    await phase2(20)
    await phase2(30)
    expect(await view()).toEqual(EXPECTED[kind])
  })
})
