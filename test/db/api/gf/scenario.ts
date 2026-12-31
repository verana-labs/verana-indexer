import {
  account,
  CORPORATION,
  chainEvent,
  ECOSYSTEM,
  ECOSYSTEM_ACCEPTANCE,
  GF_PARAMS_ENTITY,
  type GfWorld,
  GOVERNANCE_FRAMEWORK_DOCUMENT,
  GOVERNANCE_FRAMEWORK_VERSION,
  iso,
  NETWORK_GOVERNANCE,
  sec,
  VERIFIABLE_SERVICE,
} from '../../../helper/gf_world'

// The state the tests read. Block h is at second 10h of the clock, block times carry half a second.
//
// network: NGF v1 (gfv 1) from the start; v2 (gfv 2) is added at 5 and activated at 20, grace until second 295
// ecosystem 1 (controller: corporation 1): v1 (gfv 10), v2 (gfv 11) added at 6, activated at 15, grace until 205
// corporation 2 accepts ecosystem 1 v1 at 8 and v2 at 25; corporation 3 accepts v2 at 18; corporation 2 accepts NGF v2 at 22
// corporation 2 has its own framework: v1 (gfv 20), v2 draft (gfv 21)
export const DEADLINE_ECOSYSTEM = sec(15) + 55n * 1_000_000_000n
export const DEADLINE_NETWORK = sec(20) + 95n * 1_000_000_000n

const vs = (id: number, owner: number): Record<string, unknown> => ({
  id,
  corporation_id: owner,
  vid: `did:example:${id}`,
  vs_account: '',
  msg_types: [],
  period: null,
  spend_limit: [],
  fee_spend_limit: [],
  created: sec(1),
  modified: sec(1),
})

const corporation = (id: number): Record<string, unknown> => ({
  id,
  policy_address: account(100 + id),
  created: sec(1),
  language: id === 2 ? 'fr' : 'en',
  vs_id: id,
  active_version: 1,
  sponsor_corporation_id: null,
  accepted_ngf_version: 1,
  acceptance_deadline: null,
  modified: sec(1),
})

const version = (id: number, owner: Record<string, number>, v: number, over: Record<string, unknown> = {}) => ({
  id,
  ecosystem_id: null,
  corporation_id: null,
  created: sec(1),
  version: v,
  active_since: sec(1),
  acceptance_deadline: null,
  ...owner,
  ...over,
})

const document = (id: number, gfv: number, language: string, created: bigint, over: Record<string, unknown> = {}) => ({
  id,
  gfv_id: gfv,
  created,
  language,
  url: `https://example.com/${id}`,
  digest_sri: `sha384-${id}`,
  ...over,
})

const accept = (attrs: Record<string, string>) =>
  chainEvent('accept_governance_framework_version', attrs, { module: 'gf' })

export async function buildScenario(w: GfWorld): Promise<void> {
  const { put, write } = w
  for (const [id, owner] of [
    [1, 1],
    [2, 2],
    [3, 3],
  ])
    await put(VERIFIABLE_SERVICE, id, 1, vs(id, owner))
  // corporation 1 comes from the genesis, 2 and 3 from create_corporation
  await write(CORPORATION, 1, '1', corporation(1), 1, 'genesis')
  for (const id of [2, 3])
    await write(
      CORPORATION,
      id,
      String(id),
      corporation(id),
      1,
      chainEvent(
        'create_corporation',
        { corporation_id: String(id), accepted_ngf_version: '1', now: iso(sec(1)) },
        { module: 'co' }
      )
    )
  await w.t.db('policy_map').insert({
    policy_address: account(250),
    group_id: '1',
    corporation_id: null,
    council: true,
    created_height: 1,
    anchored_height: 1,
  })
  const params = await w.entry(GF_PARAMS_ENTITY, 'gf')
  await put(GF_PARAMS_ENTITY, params, 1, {
    gf_acceptance_grace_min: '2592000s',
    gf_document_creation_fee: '0',
  })

  // the network framework
  const network = await w.entry(NETWORK_GOVERNANCE, 'network')
  await put(GOVERNANCE_FRAMEWORK_VERSION, 1, 1, version(1, {}, 1))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 1, 1, document(1, 1, 'en', sec(1)))
  await put(NETWORK_GOVERNANCE, network, 1, {
    network_governance_framework_versions: [1],
    ngf_acceptance_deadline: null,
  })

  // ecosystem 1 and its v1, corporation 2 and its v1
  await put(ECOSYSTEM, 1, 2, {
    id: 1,
    vs_id: 1,
    created: sec(2),
    archived: false,
    language: 'en',
    active_version: 1,
    acceptance_deadline: null,
    archived_at: null,
    creation_fee: null,
    modified: sec(2),
  })
  await put(
    GOVERNANCE_FRAMEWORK_VERSION,
    10,
    2,
    version(10, { ecosystem_id: 1 }, 1, { created: sec(2), active_since: sec(2) })
  )
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 10, 2, document(10, 10, 'en', sec(2)))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 11, 2, document(11, 10, 'FR', sec(3)))
  await put(
    GOVERNANCE_FRAMEWORK_VERSION,
    20,
    2,
    version(20, { corporation_id: 2 }, 1, { created: sec(2), active_since: sec(2) })
  )
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 12, 2, document(12, 20, 'en', sec(2)))

  // ecosystem 2 (controller: corporation 2) is at v3, a version the index holds no row for
  await put(ECOSYSTEM, 2, 3, {
    id: 2,
    vs_id: 2,
    created: sec(3),
    archived: false,
    language: 'en',
    active_version: 3,
    acceptance_deadline: sec(40),
    archived_at: null,
    creation_fee: null,
    modified: sec(3),
  })

  // corporation 3: no document in its own language (en); the earliest is the lowest creation time, then the lowest id
  await put(
    GOVERNANCE_FRAMEWORK_VERSION,
    30,
    3,
    version(30, { corporation_id: 3 }, 1, { created: sec(2), active_since: sec(2) })
  )
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 20, 3, document(20, 30, 'fr', sec(3)))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 21, 3, document(21, 30, 'de', sec(3)))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 22, 3, document(22, 30, 'it', sec(2)))

  // 5: a draft of the NGF with one document
  await put(GOVERNANCE_FRAMEWORK_VERSION, 2, 5, version(2, {}, 2, { created: sec(5), active_since: null }))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 2, 5, document(2, 2, 'en', sec(5)))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 3, 5, document(3, 2, 'ES', sec(5)))
  await put(NETWORK_GOVERNANCE, network, 5, { network_governance_framework_versions: [1, 2] })

  // 6: a draft v2 of ecosystem 1 with two documents; a draft v2 of corporation 2
  await put(
    GOVERNANCE_FRAMEWORK_VERSION,
    11,
    6,
    version(11, { ecosystem_id: 1 }, 2, { created: sec(6), active_since: null })
  )
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 13, 6, document(13, 11, 'en', sec(6)))
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 14, 6, document(14, 11, 'de', sec(6)))
  await put(
    GOVERNANCE_FRAMEWORK_VERSION,
    21,
    6,
    version(21, { corporation_id: 2 }, 2, { created: sec(6), active_since: null })
  )
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 15, 6, document(15, 21, 'fr', sec(6)))

  // 8: corporation 2 accepts v1 of ecosystem 1
  const first = await w.entry(ECOSYSTEM_ACCEPTANCE, '1/2')
  await write(
    ECOSYSTEM_ACCEPTANCE,
    first,
    '1/2',
    { ecosystem_id: 1, corporation_id: 2, version: 1, accepted: sec(8) },
    8,
    accept({ corporation_id: '2', ecosystem_id: '1', version: '1', now: iso(sec(8)) })
  )

  // 12: the url of a document changes
  await put(GOVERNANCE_FRAMEWORK_DOCUMENT, 10, 12, {
    url: 'https://example.com/10b',
    modified: 0n + sec(12) + 500_000_000n,
  })

  // 15: ecosystem 1 moves to v2 with a grace period
  await put(GOVERNANCE_FRAMEWORK_VERSION, 11, 15, { active_since: sec(15), acceptance_deadline: DEADLINE_ECOSYSTEM })
  await put(ECOSYSTEM, 1, 15, { active_version: 2, acceptance_deadline: DEADLINE_ECOSYSTEM })

  // 18: corporation 3 accepts v2
  const second = await w.entry(ECOSYSTEM_ACCEPTANCE, '1/3')
  await write(
    ECOSYSTEM_ACCEPTANCE,
    second,
    '1/3',
    { ecosystem_id: 1, corporation_id: 3, version: 2, accepted: sec(18) },
    18,
    accept({ corporation_id: '3', ecosystem_id: '1', version: '2', now: iso(sec(18)) })
  )

  // 20: the NGF moves to v2
  await put(GOVERNANCE_FRAMEWORK_VERSION, 2, 20, { active_since: sec(20), acceptance_deadline: DEADLINE_NETWORK })
  await put(NETWORK_GOVERNANCE, network, 20, { ngf_acceptance_deadline: DEADLINE_NETWORK })

  // 22: corporation 2 accepts NGF v2
  await write(
    CORPORATION,
    2,
    '2',
    { accepted_ngf_version: 2 },
    22,
    accept({ corporation_id: '2', network: 'true', version: '2', now: iso(sec(22)) })
  )

  // 25: corporation 2 accepts v2 of ecosystem 1
  await write(
    ECOSYSTEM_ACCEPTANCE,
    first,
    '1/2',
    { version: 2, accepted: sec(25) },
    25,
    accept({ corporation_id: '2', ecosystem_id: '1', version: '2', now: iso(sec(25)) })
  )

  // 28: corporation 3 accepts v2 again
  await write(
    ECOSYSTEM_ACCEPTANCE,
    second,
    '1/3',
    { accepted: sec(28) },
    28,
    accept({ corporation_id: '3', ecosystem_id: '1', version: '2', now: iso(sec(28)) })
  )
}
