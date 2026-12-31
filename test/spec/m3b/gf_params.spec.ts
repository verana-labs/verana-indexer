// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-GF-QRY-5 Get Governance Framework Params (L2259-2278) and IDX-INDEXER-QRY-8 Get Network Parameters (L5447-5471)
import { RE } from '../m1b/_expect'
import { AT, expectOk, expectProblem, get } from '../m1b/_http'
import { loadRecording, type ModuleName, paramsAt, updateHeights } from '../m1b/_recording'
import { alive, around, close, type Fx, getAt, interesting, open, shape, spread, WHOLE_TIME } from './_fixture'
import { DATASETS, loadChain, rawEvents } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(240_000)

const GF = '/v5/governance-framework/params'
const NET = '/v5/indexer/params'
const SRC: Record<string, string> = {
  vs: '/v5/verifiable-service/params',
  cs: '/v5/credential-schema/params',
  ac: '/v5/accreditation/params',
  td: '/v5/trust-deposit/params',
  ds: '/v5/distribution/params',
}
const SRC_XR = '/v5/exchange-rate/params'

describe.each(DATASETS)('GF-QRY-5 $name', (ds) => {
  const w = worldOf(ds)
  const chains = ds.files.map((f) => loadChain(f))
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'gfparams')
    await alive(fx, GF)
  }, 600_000)
  afterAll(() => close(fx))

  it('answers params, council_account, the NGF versions, the deadline, the version in force and block_height, exactly', async () => {
    const body = expectOk(await getAt(fx, GF))
    expect(Object.keys(body).sort()).toEqual(
      [
        'block_height',
        'council_account',
        'network_governance_framework_versions',
        'ngf_acceptance_deadline',
        'ngf_version',
        'params',
        'vpr_id',
      ].sort()
    )
    shape('GovernanceFrameworkParams', body)
    expect(Object.keys(body.params)).toEqual(['gf_acceptance_grace_min', 'gf_document_creation_fee'])
    expect(body.params.gf_acceptance_grace_min).toMatch(RE.duration)
    expect(body.block_height).toBe(String(w.lastHeight))
  })

  it('E1-E7 encodings: version ids as strings, ngf_version a number, the deadline a whole-second time or null', async () => {
    const body = expectOk(await getAt(fx, GF))
    expect(Array.isArray(body.network_governance_framework_versions)).toBe(true)
    for (const id of body.network_governance_framework_versions) expect(id).toMatch(RE.id)
    expect(Number.isInteger(body.ngf_version)).toBe(true)
    if (body.ngf_acceptance_deadline !== null) expect(body.ngf_acceptance_deadline).toMatch(WHOLE_TIME)
    expect(body.council_account).toMatch(RE.account)
  })

  it('L2272 council_account is the policy of the council group of the genesis, at every block', async () => {
    const want = (chains[0].appState.group.group_policies as any[]).find((p) => String(p.group_id) === '1').address
    expect(w.councilAccount).toBe(want)
    for (const h of [w.firstHeight, w.lastHeight]) expect(expectOk(await getAt(fx, GF, h)).council_account).toBe(want)
  })

  it.each(
    spread(interesting(w), 16).map((h) => [h])
  )('block %i: the values equal the model (list in version order, deadline, version in force)', async (h) => {
    expect(expectOk(await getAt(fx, GF, h))).toEqual(w.ngfParams(h))
  })

  it('L2273 the NGF list holds the versions of the network in version order, and ngf_version is the last one with active_since set', async () => {
    const body = expectOk(await getAt(fx, GF))
    const versions = body.network_governance_framework_versions
    const s = w.stateAt(w.lastHeight)
    expect(versions).toEqual(s.ngfVersions)
    const active = versions.map((id: string) => s.gfv[id]).filter((v: any) => v.active_since !== null)
    expect(body.ngf_version).toBe(active[active.length - 1].version)
    // the first genesis activates version 1 at the genesis time
    expect(versions.length).toBeGreaterThanOrEqual(1)
  })

  it('L2274 the deadline is that of the last NGF activation: the network increase event, null until one happens', async () => {
    const increases = rawEvents(chains, 'gf', 'increase_active_governance_framework_version').filter(
      (e) => e.attrs.network === 'true'
    )
    for (const e of increases) {
      const after = expectOk(await getAt(fx, GF, e.height))
      expect(after.ngf_acceptance_deadline).toBe(e.attrs.acceptance_deadline)
      expect(after.ngf_version).toBe(Number(e.attrs.version))
      if (e.height - 1 >= w.firstHeight)
        expect(expectOk(await getAt(fx, GF, e.height - 1)).ngf_version).toBeLessThan(Number(e.attrs.version))
    }
  })

  it('L2273 the network add appends the new draft to the list and changes nothing else until the increase', async () => {
    const adds = rawEvents(chains, 'gf', 'add_governance_framework_document').filter((e) => e.body?.network === true)
    for (const e of adds) {
      if (e.height - 1 < w.firstHeight) continue
      const before = expectOk(await getAt(fx, GF, e.height - 1))
      const after = expectOk(await getAt(fx, GF, e.height))
      expect(after.network_governance_framework_versions).toContain(e.attrs.gfv_id)
      // a proposal can add and increase in one block
      if (rawEvents(chains, 'gf', 'increase_active_governance_framework_version').some((x) => x.height === e.height))
        continue
      expect(after.ngf_version).toBe(before.ngf_version)
      expect(after.ngf_acceptance_deadline).toBe(before.ngf_acceptance_deadline)
    }
  })

  it('L2268 gf_acceptance_grace_min follows the update_module_parameters events that name it', async () => {
    const updates = rawEvents(chains, 'gf', 'update_module_parameters')
    for (const e of updates) {
      const msg = JSON.parse(e.attrs.msg)
      const keys: string[] = msg.keys ?? []
      const named = keys.length === 0 || keys.includes('gf_acceptance_grace_min')
      const before = expectOk(await getAt(fx, GF, e.height - 1)).params.gf_acceptance_grace_min
      const after = expectOk(await getAt(fx, GF, e.height)).params.gf_acceptance_grace_min
      expect(after).toBe(named ? msg.params.gf_acceptance_grace_min : before)
    }
    expect(expectOk(await getAt(fx, GF)).params.gf_acceptance_grace_min).toBe(w.stateAt(w.lastHeight).graceMin)
  })

  it('the genesis value of the grace minimum is served from the first block', async () => {
    const g = chains[0].appState.gf.params.gf_acceptance_grace_min
    expect(expectOk(await getAt(fx, GF, w.firstHeight)).params.gf_acceptance_grace_min).toBe(
      String(g).replace(/^(\d+)s$/, '$1s')
    )
  })

  it('there are no method-specific parameters: any query parameter is 400', async () => {
    expectOk(await getAt(fx, GF))
    for (const q of ['bogus=1', 'limit=1', 'min_id=1', 'sort=id', 'ecosystem_id=1', 'network=true'])
      expectProblem(await getAt(fx, `${GF}?${q}`), 400)
  })

  it('At-Block-Height: below the first block, above the last, zero and non-numeric are 400; the pinned block is echoed', async () => {
    for (const v of [String(w.firstHeight - 1), String(w.lastHeight + 1), '0', 'abc'])
      expectProblem(await get(fx.api, GF, { [AT]: v }), 400)
    expect(expectOk(await getAt(fx, GF, w.firstHeight)).block_height).toBe(String(w.firstHeight))
  })
})

describe.each(DATASETS)('INDEXER-QRY-8 $name', (ds) => {
  const w = worldOf(ds)
  const recs = ds.files.map((f) => loadRecording(f))
  const recOf = (h: number) => recs.find((r) => h >= r.initialHeight && h <= r.lastHeight) ?? recs[recs.length - 1]
  let fx: Fx

  beforeAll(async () => {
    fx = await open(ds, 'netparams')
    await alive(fx, NET)
  }, 600_000)
  afterAll(() => close(fx))

  const pick = (o: any, keys: string[]) => Object.fromEntries(keys.map((k) => [k, o[k]]))

  // Corporation, Ecosystem, Delegation and Digests have no method: genesis and the update events of the recording
  const genesisOnlyGroups = (r: any, h: number) => ({
    corporation: paramsAt(r, 'co', h).params,
    ecosystem: paramsAt(r, 'ec', h).params,
    delegation: paramsAt(r, 'de', h).params,
    digests: paramsAt(r, 'di', h).params,
  })

  // The groups the spec lists, built from the source methods at the same block
  async function composed(h: number): Promise<any> {
    const src: Record<string, any> = {}
    for (const [m, p] of Object.entries(SRC)) src[m] = expectOk(await getAt(fx, p, h))
    src.xr = expectOk(await getAt(fx, SRC_XR, h))
    src.gf = expectOk(await getAt(fx, GF, h))
    const status = expectOk(await get(fx.api, '/v5/indexer/status'))
    return {
      credential_schema: src.cs.params,
      accreditation: {
        accreditation_max_entries_per_participation: src.ac.params.accreditation_max_entries_per_participation,
      },
      trust_deposit: {
        ...pick(src.td.params, [
          'trust_deposit_rate',
          'main_fiat_currency',
          'tu_peg_value_genesis',
          'tu_decay_rate',
          'epoch_length',
          'vua_reward_rate',
        ]),
        pending_tu_decay_rate: src.td.pending_tu_decay_rate,
      },
      distribution: src.ds.params,
      native_denom: { vna_total_supply: src.td.params.vna_total_supply },
      exchange_rate: { twap_window: src.xr.params.twap_window },
      verifiable_service: src.vs.params,
      ...genesisOnlyGroups(recOf(h), h),
      network_fees: pick(src.td.params, ['network_gas_price', 'max_gas_per_msg_type']),
      network_governance: {
        vpr_id: status.vpr_id,
        council_account: src.gf.council_account,
        network_governance_framework_versions: src.gf.network_governance_framework_versions,
        ngf_acceptance_deadline: src.gf.ngf_acceptance_deadline,
        ngf_version: src.gf.ngf_version,
      },
      governance_framework: src.gf.params,
    }
  }

  const GROUPS = [
    'corporation',
    'ecosystem',
    'credential_schema',
    'accreditation',
    'trust_deposit',
    'distribution',
    'native_denom',
    'exchange_rate',
    'delegation',
    'digests',
    'verifiable_service',
    'network_fees',
    'network_governance',
    'governance_framework',
  ]

  it('answers { params, block_height } with the fourteen groups of NetworkParams and no other', async () => {
    const body = expectOk(await getAt(fx, NET))
    expect(Object.keys(body).sort()).toEqual(['block_height', 'params'])
    expect(body.block_height).toBe(String(w.lastHeight))
    expect(Object.keys(body.params).sort()).toEqual([...GROUPS].sort())
    shape('NetworkParams', body.params)
  })

  it('the fields of each group are exactly the ones of the spec table', async () => {
    const p = expectOk(await getAt(fx, NET)).params
    const fields: Record<string, string[]> = {
      corporation: ['corporation_creation_fee'],
      ecosystem: ['ecosystem_creation_fee'],
      digests: ['digest_creation_fee'],
      credential_schema: [
        'credential_schema_creation_fee',
        'credential_schema_schema_max_size',
        'credential_schema_issuer_grantor_accreditation_validity_period_max_days',
        'credential_schema_verifier_grantor_accreditation_validity_period_max_days',
        'credential_schema_issuer_accreditation_validity_period_max_days',
        'credential_schema_verifier_accreditation_validity_period_max_days',
        'credential_schema_holder_accreditation_validity_period_max_days',
        'credential_schema_presentation_validity_period_max_days',
      ],
      accreditation: ['accreditation_max_entries_per_participation'],
      trust_deposit: [
        'trust_deposit_rate',
        'main_fiat_currency',
        'tu_peg_value_genesis',
        'tu_decay_rate',
        'epoch_length',
        'vua_reward_rate',
        'pending_tu_decay_rate',
      ],
      distribution: [
        'validator_node_budget',
        'validator_target_uptime',
        'validator_min_uptime',
        'council_budget',
        'foundation_budget',
        'foundation_account',
        'vna_holder_max_yield_rate',
        'unbonding_period',
        'bonding_enabled',
      ],
      native_denom: ['vna_total_supply'],
      exchange_rate: ['twap_window'],
      delegation: ['vs_account_fee_period'],
      verifiable_service: [
        'vs_creation_fee',
        'vid_rotation_max_transition',
        'vs_max_published_credentials',
        'vs_max_document_size',
      ],
      network_fees: ['network_gas_price', 'max_gas_per_msg_type'],
      network_governance: [
        'vpr_id',
        'council_account',
        'network_governance_framework_versions',
        'ngf_acceptance_deadline',
        'ngf_version',
      ],
      governance_framework: ['gf_acceptance_grace_min', 'gf_document_creation_fee'],
    }
    for (const g of GROUPS) expect({ g, keys: Object.keys(p[g]).sort() }).toEqual({ g, keys: [...fields[g]].sort() })
  })

  const heights = (): number[] => {
    const set = new Set<number>(spread(interesting(w), 10))
    for (const m of ['vs', 'cs', 'ac', 'td', 'ds', 'xr'] as ModuleName[]) {
      for (const r of recs) for (const h of updateHeights(r, m)) set.add(h)
    }
    return around(w, [...set], [w.firstHeight, w.lastHeight])
  }

  it.each(
    heights().map((h) => [h])
  )('block %i: every value equals the source method of its group at the same block', async (h) => {
    const got = expectOk(await getAt(fx, NET, h))
    expect(got.block_height).toBe(String(h))
    expect(got.params).toEqual(await composed(h))
  })

  it.each(
    spread(heights(), 8).map((h) => [h])
  )('block %i: the module values equal genesis plus the update events of the recording', async (h) => {
    const p = expectOk(await getAt(fx, NET, h)).params
    const rec = recOf(h)
    const td = paramsAt(rec, 'td', h)
    const vs = paramsAt(rec, 'vs', h).params
    expect(p.credential_schema).toEqual(paramsAt(rec, 'cs', h).params)
    expect(p.accreditation).toEqual(paramsAt(rec, 'ac', h).params)
    expect(p.distribution).toEqual(paramsAt(rec, 'ds', h).params)
    expect(p.exchange_rate).toEqual(paramsAt(rec, 'xr', h).params)
    expect(p.trust_deposit).toEqual({
      ...pick(td.params, [
        'trust_deposit_rate',
        'main_fiat_currency',
        'tu_peg_value_genesis',
        'tu_decay_rate',
        'epoch_length',
        'vua_reward_rate',
      ]),
      pending_tu_decay_rate: td.pending,
    })
    expect(p.native_denom).toEqual({ vna_total_supply: td.params.vna_total_supply })
    expect(p.network_fees).toEqual(pick(td.params, ['network_gas_price', 'max_gas_per_msg_type']))
    expect({
      corporation: p.corporation,
      ecosystem: p.ecosystem,
      delegation: p.delegation,
      digests: p.digests,
    }).toEqual(genesisOnlyGroups(rec, h))
    expect(p.verifiable_service).toEqual(vs)
  })

  it.each(
    spread(interesting(w), 8).map((h) => [h])
  )('block %i: the governance groups equal the model of the gf state', async (h) => {
    const p = expectOk(await getAt(fx, NET, h)).params
    const m = w.ngfParams(h)
    expect(p.governance_framework).toEqual(m.params)
    const { vpr_id: vpr, ...rest } = p.network_governance
    expect(rest).toEqual({
      council_account: m.council_account,
      network_governance_framework_versions: m.network_governance_framework_versions,
      ngf_acceptance_deadline: m.ngf_acceptance_deadline,
      ngf_version: m.ngf_version,
    })
    expect(typeof vpr).toBe('string')
  })

  it('A10 vpr_id is the one INDEXER-QRY-2 serves, at every block (it is not the chain id of a later segment)', async () => {
    const status = expectOk(await get(fx.api, '/v5/indexer/status'))
    for (const h of [w.firstHeight, w.lastHeight]) {
      const v = expectOk(await getAt(fx, NET, h)).params.network_governance.vpr_id
      expect(v).toBe(status.vpr_id)
      expect(v).toBeTruthy()
    }
  })

  it('L5455 the same value is returned by the method of the last column: the two answers equal at one pinned block', async () => {
    const pinned = w.lastHeight
    const a = expectOk(await getAt(fx, NET, pinned))
    const b = expectOk(await getAt(fx, SRC.td, pinned))
    expect(a.params.trust_deposit.tu_decay_rate).toBe(b.params.tu_decay_rate)
    expect(a.params.trust_deposit.pending_tu_decay_rate).toBe(b.pending_tu_decay_rate)
  })

  it('there are no method-specific parameters: any query parameter is 400', async () => {
    expectOk(await getAt(fx, NET))
    for (const q of ['bogus=1', 'limit=1', 'module=td', 'sort=id']) expectProblem(await getAt(fx, `${NET}?${q}`), 400)
  })

  it('At-Block-Height: below the first block, above the last, zero and non-numeric are 400; no header is the last block', async () => {
    for (const v of [String(w.firstHeight - 1), String(w.lastHeight + 1), '0', 'abc'])
      expectProblem(await get(fx.api, NET, { [AT]: v }), 400)
    expect(expectOk(await getAt(fx, NET)).block_height).toBe(String(w.lastHeight))
  })
})
