import { afterAll, beforeAll, expect, test } from '@jest/globals'
import {
  account,
  CORPORATION,
  chainEvent,
  GF_PARAMS_ENTITY,
  type GfWorld,
  GOVERNANCE_FRAMEWORK_VERSION,
  iso,
  NETWORK_GOVERNANCE,
  openGfWorld,
  sec,
} from '../../../helper/gf_world'

jest.setTimeout(120000)

let w: GfWorld
beforeAll(async () => {
  w = await openGfWorld()
  const corporation = (id: number, over: Record<string, unknown> = {}) => ({
    id,
    policy_address: account(100 + id),
    created: sec(1),
    language: 'en',
    vs_id: id,
    active_version: 1,
    sponsor_corporation_id: null,
    accepted_ngf_version: 1,
    acceptance_deadline: null,
    modified: sec(1),
    ...over,
  })
  const params = await w.entry(GF_PARAMS_ENTITY, 'gf')
  await w.put(GF_PARAMS_ENTITY, params, 1, {
    gf_acceptance_grace_min: '2592000s',
    gf_document_creation_fee: '0',
  })
  const network = await w.entry(NETWORK_GOVERNANCE, 'network')
  await w.put(GOVERNANCE_FRAMEWORK_VERSION, 1, 1, {
    id: 1,
    ecosystem_id: null,
    corporation_id: null,
    created: sec(1),
    version: 1,
    active_since: sec(1),
    acceptance_deadline: null,
  })
  await w.put(NETWORK_GOVERNANCE, network, 1, {
    network_governance_framework_versions: [1],
    ngf_acceptance_deadline: null,
  })
  const created = chainEvent(
    'create_corporation',
    { corporation_id: '2', accepted_ngf_version: '1', now: iso(sec(1)) },
    { module: 'co' }
  )
  await w.write(CORPORATION, 1, '1', corporation(1), 1, 'genesis')
  await w.write(CORPORATION, 2, '2', corporation(2), 1, created)
  // a restart re-seeds both with a genesis item, the second one with a changed field
  await w.write(CORPORATION, 1, '1', corporation(1), 41, 'genesis')
  await w.write(CORPORATION, 2, '2', corporation(2, { sponsor_corporation_id: 1 }), 41, 'genesis')
}, 180000)
afterAll(async () => w?.close())

test('a genesis re-seed is not an acceptance: accepted stays the creation time, null only when no event touched the corporation', async () => {
  const reply = await w.get('/v5/governance-framework/acceptances?kind=NETWORK', { 'at-block-height': '50' })
  const accepted = Object.fromEntries(
    (reply.json.acceptances as { corporation_id: string; accepted: string | null }[]).map((r) => [
      r.corporation_id,
      r.accepted,
    ])
  )
  expect(accepted).toEqual({ '1': null, '2': iso(sec(1)) })
})
