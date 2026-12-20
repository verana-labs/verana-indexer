// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The resolver change stream: which envelopes a block produces (spec L6452-6500). Pure: state at B-1 and B, the events
// and fetches of B, a subscription.
import {
  type BlockInput,
  type ChannelName,
  changesAt,
  type EventSpec,
  type Selector,
  type State,
  type SubscriptionSpec,
} from './_contract'
import { conforms } from './_expect'
import { baseline, cr, DID, ev, listWorld, mkAccreditation, point, sameInstant, svc, T } from './_world'

jest.setTimeout(60_000)

const TX = (n: number): string => n.toString(16).padStart(64, '0')
const E = (module: string, type: string, attrs: Record<string, string> = {}, n = 1): EventSpec => ({
  module,
  type,
  txHash: TX(n),
  attrs,
})
const ALL: ChannelName[] = [
  'trust',
  'identifiers',
  'credentials',
  'corporation',
  'accreditations',
  'ecosystems',
  'presentations',
  'services',
  'statistics',
  'service',
]

const chan = (names: ChannelName[], deposit = false): SubscriptionSpec['channels'] =>
  Object.fromEntries(
    names.map((n) => [
      n,
      deposit && (n === 'corporation' || n === 'accreditations') ? { includeDepositChanges: true } : true,
    ])
  )

interface Run {
  prev?: () => State
  cur?: () => State
  mut?: (cur: State, prev: State) => void
  block?: Partial<BlockInput>
  channels?: ChannelName[]
  deposit?: boolean
  selector?: Selector
}

async function run(r: Run): Promise<any[]> {
  const prev = (r.prev ?? baseline)()
  const cur = (r.cur ?? baseline)()
  r.mut?.(cur, prev)
  const out = await changesAt(
    point(prev, { height: 99 }),
    point(cur, { height: 100 }),
    { genesis: r.block?.genesis, events: r.block?.events ?? [], fetches: r.block?.fetches ?? [] },
    {
      ...(r.selector ?? {}),
      channels: chan(r.channels ?? ALL, r.deposit ?? false),
    }
  )
  for (const env of out) conforms('changes', 'ChangeEnvelope', env)
  return out
}

const pairOf = (list: any[], did: string, vs: string): any => list.find((e) => e.did === did && e.vsId === vs)
const set = (env: any): string[] =>
  Object.entries(env)
    .filter(([k, v]) => ALL.includes(k as ChannelName) && v !== false)
    .map(([k]) => k)
    .sort()
const ids = (list: any[]): string[] => list.map((e) => `${e.did}|${e.vsId}`)

describe('the pair, the channel and the source', () => {
  it('a block where nothing changed produces no envelope', async () => {
    expect(await run({})).toEqual([])
  })

  it('a source with no change of content sets nothing (a TriggerResolver whose fetch changed nothing)', async () => {
    expect(
      await run({ block: { events: [E('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a })], fetches: [DID.a] } })
    ).toEqual([])
  })

  it('a change of content with no source sets nothing (no time and no other DID is a source)', async () => {
    expect(
      await run({
        mut: (c) => {
          cr(c, 'sc-a').proof.ok = false
        },
      })
    ).toEqual([])
  })

  it('a fetch that changes the evaluation sets trust and credentials with inline trust values and a FETCH trigger', async () => {
    const out = await run({
      mut: (c) => {
        cr(c, 'sc-a').proof.ok = false
      },
      block: { fetches: [DID.a] },
      channels: ['trust', 'credentials'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    const a = out[0]
    expect(set(a)).toEqual(['credentials', 'trust'])
    expect(a.trust).toMatchObject({
      trusted: false,
      failure: null,
      vsId: '2',
      corporationId: '2',
      evaluatedAtBlock: '100',
    })
    expect(sameInstant(a.trust.evaluatedAtTime, T(100))).toBe(true)
    expect(a.triggers).toEqual([{ kind: 'FETCH', event: null, txHash: null, did: DID.a }])
  })

  it('a change of another DID produces no envelope for the DIDs that depend on it', async () => {
    const out = await run({
      mut: (c) => {
        cr(c, 'oc-a').proof.ok = false
      },
      block: { fetches: [DID.a] },
      selector: { dids: [DID.b] },
    })
    expect(out).toEqual([])
  })

  it('...but the issuer is followed with includeIssuers: its trust and credentials are on its own envelope', async () => {
    const out = await run({
      mut: (c) => {
        cr(c, 'oc-a').proof.ok = false
      },
      block: { fetches: [DID.a] },
      selector: { dids: [DID.b], includeIssuers: true },
      channels: ['trust', 'credentials'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(set(out[0])).toEqual(['credentials', 'trust'])
  })

  it('channel fields are present only for the channels subscribed; the others are absent', async () => {
    const out = await run({
      mut: (c) => {
        cr(c, 'sc-a').proof.ok = false
      },
      block: { fetches: [DID.a] },
      channels: ['trust'],
    })
    expect(Object.keys(out[0]).sort()).toEqual(['did', 'triggers', 'trust', 'vsId'])
  })

  it('a subscribed channel that is not set is false (trust, statistics, service) or false as a boolean', async () => {
    const out = await run({
      mut: (c) => {
        cr(c, 'sc-a').proof.ok = false
      },
      block: { fetches: [DID.a] },
      channels: ['trust', 'statistics', 'service', 'identifiers', 'ecosystems'],
    })
    const a = out[0]
    expect(a.statistics).toBe(false)
    expect(a.service).toBe(false)
    expect(a.identifiers).toBe(false)
    expect(a.ecosystems).toBe(false)
    expect(a.trust).not.toBe(false)
  })
})

describe('a date that passes is never a source', () => {
  const expiring = (c: State) => {
    cr(c, 'sc-a').validUntil = T(100)
  }
  it('a credential that expires at the block, without a source: no envelope', async () => {
    expect(await run({ mut: expiring, prev: () => baseline() })).toEqual([])
  })
  it('...with a source of the same channel at the same block it is reported', async () => {
    const out = await run({
      mut: expiring,
      block: { events: [E('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a })], fetches: [DID.a] },
      channels: ['trust'],
    })
    expect(out[0].trust).toMatchObject({ trusted: false })
  })
  it('an Accreditation entry that becomes EXPIRED by its window gives no notification', async () => {
    const prev = () => {
      const s = baseline()
      s.accreditations.push(mkAccreditation('10', '2', '4', 'ISSUER', { effectiveUntil: T(100) }))
      return s
    }
    const out = await run({
      prev,
      cur: () => {
        const s = prev()
        Object.assign(s.accreditations[0], { accreditationState: 'EXPIRED', recognized: false })
        return s
      },
      channels: ['accreditations', 'trust'],
    })
    expect(out).toEqual([])
  })
  it('...and is reported when an event of the channel for that entry occurs at the same block', async () => {
    const prev = () => {
      const s = baseline()
      s.accreditations.push(mkAccreditation('10', '2', '4', 'ISSUER', { effectiveUntil: T(100) }))
      return s
    }
    const out = await run({
      prev,
      cur: () => {
        const s = prev()
        Object.assign(s.accreditations[0], { accreditationState: 'EXPIRED', recognized: false })
        return s
      },
      block: { events: [E('ac', 'set_accreditation_effective_until', { vs_id: '2' })] },
      channels: ['accreditations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].accreditations).toBe(true)
  })
  it('a new WL-ECS version produces no envelope', async () => {
    const out = await run({ mut: (c) => void Object.assign(c, { ecsWhitelist: [], ecsWhitelistFromHeight: 100 }) })
    expect(out).toEqual([])
  })
})

describe('accreditations channel', () => {
  const withEntry = (c: State) => void c.accreditations.push(mkAccreditation('10', '2', '4', 'ISSUER'))
  it('an entry created for the DID entry', async () => {
    const out = await run({
      mut: withEntry,
      block: { events: [E('ac', 'start_onboarding', { vs_id: '2' })] },
      channels: ['accreditations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].accreditations).toBe(true)
    expect(out[0].triggers).toEqual([
      { kind: 'EVENT', event: { module: 'ac', type: 'start_onboarding' }, txHash: TX(1), did: null },
    ])
  })
  it('an entry of another entry is not a source for this one', async () => {
    const out = await run({
      mut: (c) => void c.accreditations.push(mkAccreditation('10', '4', '4', 'ISSUER')),
      block: { events: [E('ac', 'start_onboarding', { vs_id: '4' })] },
      channels: ['accreditations'],
      selector: { dids: [DID.a] },
    })
    expect(out).toEqual([])
  })
  it.each([
    ['ac', 'validate_onboarding'],
    ['ac', 'renew_onboarding'],
    ['ac', 'withdraw_onboarding_request'],
    ['ac', 'create_root_accreditation'],
    ['ac', 'self_create_accreditation'],
    ['ac', 'set_accreditation_effective_until'],
    ['ac', 'revoke_accreditation'],
  ])('(%s, %s) on the entry changes the channel', async (m, t) => {
    const out = await run({
      mut: withEntry,
      block: { events: [E(m, t, { vs_id: '2' })] },
      channels: ['accreditations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })
  it('a participation slashed, including one that lists no entry', async () => {
    const out = await run({
      mut: (c) =>
        void c.participations.push({
          vsId: '2',
          schemaId: '4',
          role: 'ISSUER',
          tu: '1.000000000000000000',
          fiatCost: '1.000000000000000000',
          unrepaidSlash: '0.500000000000000000',
          slashCount: 1,
          excluded: false,
        }),
      block: { events: [E('ac', 'slash_participation_trust_deposit', { vs_id: '2', schema_id: '4', role: 'ISSUER' })] },
      channels: ['accreditations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })
  it('a participation excluded and then lifted', async () => {
    const p = (excluded: boolean) => () => {
      const s = baseline()
      s.participations.push({
        vsId: '2',
        schemaId: '4',
        role: 'ISSUER',
        tu: '1.000000000000000000',
        fiatCost: '1.000000000000000000',
        unrepaidSlash: '0.000000000000000000',
        slashCount: 0,
        excluded,
      })
      return s
    }
    const ex = await run({
      prev: p(false),
      cur: p(true),
      block: { events: [E('ac', 'set_participation_exclusion', { vs_id: '2', schema_id: '4', role: 'ISSUER' })] },
      channels: ['accreditations'],
    })
    expect(ex).toHaveLength(1)
    const lift = await run({
      prev: p(true),
      cur: p(false),
      block: { events: [E('ac', 'set_participation_exclusion', { vs_id: '2', schema_id: '4', role: 'ISSUER' })] },
      channels: ['accreditations'],
    })
    expect(lift).toHaveLength(1)
  })
  it('a plain participation tu change needs includeDepositChanges', async () => {
    const tu = (v: string) => () => {
      const s = baseline()
      s.participations.push({
        vsId: '2',
        schemaId: '4',
        role: 'ISSUER',
        tu: v,
        fiatCost: '1.000000000000000000',
        unrepaidSlash: '0.000000000000000000',
        slashCount: 0,
        excluded: false,
      })
      return s
    }
    const block = { events: [E('ac', 'credential_issuance', { vs_id: '2' })] }
    expect(
      await run({
        prev: tu('1.000000000000000000'),
        cur: tu('2.000000000000000000'),
        block,
        channels: ['accreditations'],
      })
    ).toEqual([])
    const out = await run({
      prev: tu('1.000000000000000000'),
      cur: tu('2.000000000000000000'),
      block,
      channels: ['accreditations'],
      deposit: true,
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })
  it('an exclusion above the HOLDER entry of the DID sets accreditations through the flag, and trust and credentials when they change', async () => {
    const w = (excl: boolean) => () => {
      const s = baseline()
      s.schemas[1].holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
      s.accreditations.push(
        mkAccreditation('10', '2', '2', 'ISSUER'),
        mkAccreditation('20', '2', '2', 'HOLDER', { validatorAccreditationId: '10', excludedAbove: excl })
      )
      const a = s.anchorings.find((x) => x.digest === cr(s, 'oc-a').digests?.sha384)
      if (a) Object.assign(a, { issuerAccreditationId: '10', issuerVsId: null })
      return s
    }
    const out = await run({
      prev: w(false),
      cur: w(true),
      block: { events: [E('ac', 'set_participation_exclusion', { vs_id: '2', schema_id: '2', role: 'ISSUER' })] },
      channels: ['accreditations', 'trust', 'credentials'],
    })
    const a = pairOf(out, DID.a, '2')
    expect(set(a)).toEqual(['accreditations', 'credentials', 'trust'])
    expect(a.trust.trusted).toBe(false)
  })
})

describe('corporation channel', () => {
  const corp2 = (s: State) => {
    const c = s.corporations.find((x) => x.id === '2')
    if (!c) throw new Error('no corporation')
    return c
  }
  it('the owner corporation slashed, excluded: its entries get corporation and trust', async () => {
    const out = await run({
      mut: (c) => void Object.assign(corp2(c).deposit as object, { excluded: true }),
      block: { events: [E('td', 'set_corporation_exclusion', { corporation_id: '2' })] },
      channels: ['corporation', 'trust'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
    for (const e of out) expect(e.corporation).toBe(true)
    expect(out[0].trust).toMatchObject({ trusted: false })
  })
  it.each([
    ['slash_trust_deposit', { unrepaidSlash: '1.000000000000000000', slashCount: 1 }],
    ['repay_slash', { unrepaidSlash: '0.000000000000000000', slashCount: 1 }],
  ])('(td, %s)', async (type, patch) => {
    const prev = () => {
      const s = baseline()
      if (type === 'repay_slash')
        Object.assign(corp2(s).deposit as object, { unrepaidSlash: '1.000000000000000000', slashCount: 1 })
      return s
    }
    const out = await run({
      prev,
      mut: (c) => void Object.assign(corp2(c).deposit as object, patch),
      block: { events: [E('td', type, { corporation_id: '2' })] },
      channels: ['corporation'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
  })
  it('a corporation of another owner is not touched', async () => {
    const out = await run({
      mut: (c) => void Object.assign(corp2(c).deposit as object, { excluded: true }),
      block: { events: [E('td', 'set_corporation_exclusion', { corporation_id: '2' })] },
      channels: ['corporation'],
      selector: { dids: [DID.c] },
    })
    expect(out).toEqual([])
  })
  it('a sponsor, governance framework version or documents change', async () => {
    for (const patch of [{ sponsorCorporationId: '3' }, { activeVersion: 2 }, { acceptedNgfVersion: 2 }]) {
      const out = await run({
        mut: (c) => void Object.assign(corp2(c), patch),
        block: { events: [E('co', 'update_corporation', { corporation_id: '2' })] },
        channels: ['corporation'],
      })
      expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
    }
  })
  it('accepting an ecosystem governance framework version sets corporation (signal only)', async () => {
    const out = await run({
      mut: (c) => {
        const a = c.acceptances.find((x) => x.corporationId === '2')
        if (a) Object.assign(a, { versionInForce: 2, acceptedVersion: 2 })
      },
      block: { events: [E('gf', 'accept_governance_framework_version', { corporation_id: '2', ecosystem_id: '1' })] },
      channels: ['corporation'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
    expect(out[0].corporation).toBe(true)
  })
  it('a re-acceptance of the same version changes no content: no envelope', async () => {
    expect(
      await run({
        block: { events: [E('gf', 'accept_governance_framework_version', { corporation_id: '2', ecosystem_id: '1' })] },
        channels: ['corporation'],
      })
    ).toEqual([])
  })
  it('a plain tu or fiat_cost change needs includeDepositChanges', async () => {
    const mint = (c: State) => void Object.assign(corp2(c).deposit as object, { tu: '2.000000000000000000' })
    const block = { events: [E('ac', 'validate_onboarding', { corporation_id: '2' })] }
    expect(await run({ mut: mint, block, channels: ['corporation'] })).toEqual([])
    expect(ids(await run({ mut: mint, block, channels: ['corporation'], deposit: true }))).toEqual([
      `${DID.a}|2`,
      `${DID.b}|3`,
    ])
  })
})

describe('ecosystems, presentations, services channels', () => {
  it('an ecosystem archived: the Ecosystem DID gets ecosystems', async () => {
    const out = await run({
      mut: (c) => {
        c.ecosystems[0].archived = true
      },
      block: { events: [E('ec', 'update_ecosystem', { ecosystem_id: '1' })] },
      channels: ['ecosystems'],
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
    expect(out[0].ecosystems).toBe(true)
  })
  it('the creation of a schema a VTJSC record names: ecosystems of the Ecosystem DID', async () => {
    const out = await run({
      mut: (c) => void c.schemas.push({ ...structuredClone(c.schemas[3]), id: '9' }),
      block: { events: [E('cs', 'create_credential_schema', { ecosystem_id: '1', schema_id: '9' })] },
      channels: ['ecosystems'],
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
  })
  it('a move of an ecosystem: ecosystems of the Ecosystem DID (and identifiers on rotation)', async () => {
    const out = await run({
      mut: (c) => {
        c.services.push({
          ...structuredClone(svc(c, '2')),
          id: '8',
          vids: [{ vid: 'did:web:ecs8.test', acquiredHeight: 12, replacedHeight: null, transitionUntil: null }],
        })
        c.ecosystems[0].vsId = '8'
        c.ecosystems[0].vsHistory = [
          { vsId: '1', fromHeight: 5, untilHeight: 100, transitionUntil: T(200) },
          { vsId: '8', fromHeight: 100, untilHeight: null, transitionUntil: null },
        ]
      },
      block: { events: [E('ec', 'update_ecosystem', { ecosystem_id: '1' })] },
      channels: ['ecosystems'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
  })
  it('a Linked VP entry added at a fetch: presentations', async () => {
    const out = await run({
      mut: (c) =>
        void ev(c, DID.a).presentations.push({
          serviceId: `${DID.a}#vpr-schemas-9-vtc-vp`,
          endpoint: 'https://a.test/vp/9.json',
          fetched: true,
          signatureValid: true,
          error: null,
          credentialKeys: [],
        }),
      block: { fetches: [DID.a] },
      channels: ['presentations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].presentations).toBe(true)
  })
  it('a fetch of any DID that changes a VTJSC record naming a schema of the ecosystem: presentations of the Ecosystem DID', async () => {
    const out = await run({
      mut: (c) => {
        c.vtjsc[0].digestSri = 'sha384-changed'
      },
      block: { fetches: [DID.a] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
  })
  it('another service entry or a verification method of the DID Document changes: services', async () => {
    const svcOut = await run({
      mut: (c) =>
        void ev(c, DID.a).services.push({
          id: `${DID.a}#chat`,
          type: 'DIDCommMessaging',
          serviceEndpoint: 'https://a.test/x',
        }),
      block: { fetches: [DID.a] },
      channels: ['services'],
    })
    expect(ids(svcOut)).toEqual([`${DID.a}|2`])
    const keyOut = await run({
      mut: (c) => {
        ev(c, DID.b).keys = []
      },
      block: { fetches: [DID.b] },
      channels: ['services'],
    })
    expect(ids(keyOut)).toEqual([`${DID.b}|3`])
  })
  it('channels other than trust, statistics and service carry a signal only (a boolean)', async () => {
    const out = await run({
      mut: (c) => {
        ev(c, DID.b).keys = []
      },
      block: { fetches: [DID.b] },
      channels: ['services'],
    })
    expect(out[0].services).toBe(true)
  })
})

describe('statistics channel', () => {
  it('(ac, credential_issuance): the changed counter inline, the four arrays always present', async () => {
    const out = await run({
      mut: (c) => {
        svc(c, '2').issued = 8
      },
      block: { events: [E('ac', 'credential_issuance', { vs_id: '2' })] },
      channels: ['statistics'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].statistics).toEqual({
      service: { issued: 8, verified: 0 },
      accreditations: [],
      participations: [],
      ecosystems: [],
      credentialSchemas: [],
    })
  })
  it('only the items that changed: an Accreditation entry, a participation tu, the corporation tu, ecosystem and schema counters', async () => {
    const prev = () => {
      const s = baseline()
      s.accreditations.push(mkAccreditation('10', '2', '4', 'ISSUER'))
      s.participations.push({
        vsId: '2',
        schemaId: '4',
        role: 'ISSUER',
        tu: '1.000000000000000000',
        fiatCost: '1.000000000000000000',
        unrepaidSlash: '0.000000000000000000',
        slashCount: 0,
        excluded: false,
      })
      return s
    }
    const out = await run({
      prev,
      mut: (c) => {
        c.accreditations[0].issued = 3
        c.participations[0].tu = '2.000000000000000000'
        const corp = c.corporations.find((x) => x.id === '2')
        if (corp?.deposit) corp.deposit.tu = '5.000000000000000000'
      },
      cur: prev,
      block: { events: [E('ac', 'validate_onboarding', { vs_id: '2' })] },
      channels: ['statistics'],
    })
    expect(out[0].statistics.accreditations).toEqual([{ id: '10', issued: 3, verified: 0 }])
    expect(out[0].statistics.participations).toEqual([{ schemaId: '4', role: 'ISSUER', tu: '2.000000000000000000' }])
    expect(out[0].statistics.corporation).toEqual({ id: '2', tu: '5.000000000000000000' })
    expect(out[0].statistics.service).toBeUndefined()
    const eco = await run({
      mut: (c) => {
        c.ecosystems[0].issued = 2
        c.schemas[0].verified = 4
      },
      block: { events: [E('ac', 'credential_presentation', { vs_id: '1' })] },
      channels: ['statistics'],
    })
    expect(pairOf(eco, DID.ecs, '1').statistics).toMatchObject({
      ecosystems: [{ id: '1', issued: 2, verified: 0 }],
      credentialSchemas: [{ id: '1', issued: 0, verified: 4 }],
    })
  })
  it.each([
    ['ac', 'credential_presentation'],
    ['ac', 'validate_onboarding'],
    ['ac', 'slash_participation_trust_deposit'],
    ['td', 'repay_slash'],
    ['td', 'slash_trust_deposit'],
  ])('(%s, %s) is a source', async (m, t) => {
    const out = await run({
      mut: (c) => {
        svc(c, '2').verified = 1
      },
      block: { events: [E(m, t, { vs_id: '2' })] },
      channels: ['statistics'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })
  it('an event that is not a source of statistics sets nothing, even if a counter moved', async () => {
    expect(
      await run({
        mut: (c) => {
          svc(c, '2').issued = 8
        },
        block: { events: [E('vs', 'update_verifiable_service', { vs_id: '2' })] },
        channels: ['statistics'],
      })
    ).toEqual([])
  })
  it('the current identifier only: none for a subscriber that names only a former identifier, false on a FORMER envelope', async () => {
    const rot = (c: State) => {
      svc(c, '3').vids = [
        { vid: DID.b, acquiredHeight: 10, replacedHeight: 80, transitionUntil: T(200) },
        { vid: 'did:web:b2.test', acquiredHeight: 80, replacedHeight: null, transitionUntil: null },
      ]
      svc(c, '3').issued = 4
      const copy = structuredClone(ev(c, DID.b))
      copy.did = 'did:web:b2.test'
      c.evaluations.push(copy)
    }
    const only = await run({
      prev: () =>
        (() => {
          const s = baseline()
          rot(s)
          svc(s, '3').issued = 0
          return s
        })(),
      cur: () =>
        (() => {
          const s = baseline()
          rot(s)
          return s
        })(),
      block: { events: [E('ac', 'credential_issuance', { vs_id: '3' })] },
      channels: ['statistics'],
      selector: { dids: [DID.b] },
    })
    expect(only).toEqual([])
    const both = await run({
      prev: () =>
        (() => {
          const s = baseline()
          rot(s)
          svc(s, '3').issued = 0
          return s
        })(),
      cur: () =>
        (() => {
          const s = baseline()
          rot(s)
          return s
        })(),
      block: { events: [E('ac', 'credential_issuance', { vs_id: '3' })], fetches: [DID.b] },
      channels: ['statistics', 'identifiers'],
      selector: { dids: [DID.b, 'did:web:b2.test'] },
    })
    const cur = pairOf(both, 'did:web:b2.test', '3')
    expect(cur.statistics.service).toEqual({ issued: 4, verified: 0 })
    const former = pairOf(both, DID.b, '3')
    if (former) expect(former.statistics).toBe(false)
  })
})

describe('service channel', () => {
  const terms = (c: State) => {
    const s = svc(c, '2')
    s.vsAccount = 'verana1newaccountxyz'
    s.msgTypes = ['MSG_TYPE_DELEGATE_ACCOUNT_AUTHZ']
    s.period = 3600
    s.spendLimit = [{ denom: 'uvna', amount: '100' }]
    s.feeSpendLimit = [{ denom: 'uvna', amount: '10' }]
  }
  it.each([
    ['vs', 'update_verifiable_service'],
    ['vs', 'register_verifiable_service'],
    ['co', 'create_corporation'],
  ])('(%s, %s) with changed terms: all five terms inline', async (m, t) => {
    const out = await run({ mut: terms, block: { events: [E(m, t, { vs_id: '2' })] }, channels: ['service'] })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].service).toEqual({
      vsAccount: 'verana1newaccountxyz',
      msgTypes: ['MSG_TYPE_DELEGATE_ACCOUNT_AUTHZ'],
      period: '3600s',
      spendLimit: [{ denom: 'uvna', amount: '100' }],
      feeSpendLimit: [{ denom: 'uvna', amount: '10' }],
    })
  })
  it('a cleared account renders "" and no period renders null', async () => {
    const prev = () => {
      const s = baseline()
      terms(s)
      return s
    }
    const out = await run({
      prev,
      cur: baseline,
      block: { events: [E('vs', 'update_verifiable_service', { vs_id: '2' })] },
      channels: ['service'],
    })
    expect(out[0].service).toEqual({ vsAccount: '', msgTypes: [], period: null, spendLimit: [], feeSpendLimit: [] })
  })
  it('a rotation and a move of Corporation.vs_id are sources of neither statistics nor service', async () => {
    const out = await run({
      mut: (c) => {
        const corp = c.corporations.find((x) => x.id === '2')
        if (corp) corp.vsId = '3'
      },
      block: { events: [E('co', 'update_corporation', { corporation_id: '2' })] },
      channels: ['service', 'statistics'],
    })
    expect(out).toEqual([])
  })
})

describe('rotation: envelopes for both identifiers', () => {
  const rotate = (c: State) => {
    svc(c, '3').vids = [
      { vid: DID.b, acquiredHeight: 10, replacedHeight: 100, transitionUntil: T(200) },
      { vid: 'did:web:b2.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null },
    ]
    const copy = structuredClone(ev(c, DID.b))
    copy.did = 'did:web:b2.test'
    copy.keys = ['did:web:b2.test#k1']
    c.evaluations.push(copy)
  }
  const block = {
    events: [E('vs', 'rotate_verifiable_identifier', { vs_id: '3', former: DID.b, vid: 'did:web:b2.test' })],
    fetches: ['did:web:b2.test'],
  }
  it('identifiers on both; trust of the former is FORMER with transitionUntil, of the new one has no match member', async () => {
    const out = await run({ mut: rotate, block, channels: ['identifiers', 'trust'] })
    expect(ids(out)).toEqual(['did:web:b2.test|3', `${DID.b}|3`].sort())
    const former = pairOf(out, DID.b, '3')
    const current = pairOf(out, 'did:web:b2.test', '3')
    expect(former.identifiers).toBe(true)
    expect(current.identifiers).toBe(true)
    expect(former.trust).toMatchObject({ match: 'FORMER' })
    expect(sameInstant(former.trust.transitionUntil, T(200))).toBe(true)
    expect(current.trust.match).toBeUndefined()
    expect(current.trust.transitionUntil).toBeUndefined()
  })
  it('the pair that did not exist at B-1 has empty content there: the new identifier is set', async () => {
    const out = await run({ mut: rotate, block, channels: ['identifiers'] })
    expect(pairOf(out, 'did:web:b2.test', '3').identifiers).toBe(true)
  })
  it('a rotated issuer: its identifiers are on the issuer envelope for a follower with includeIssuers', async () => {
    const out = await run({
      mut: (c) => {
        svc(c, '2').vids = [
          { vid: DID.a, acquiredHeight: 10, replacedHeight: 100, transitionUntil: T(200) },
          { vid: 'did:web:a2.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null },
        ]
        const copy = structuredClone(ev(c, DID.a))
        copy.did = 'did:web:a2.test'
        c.evaluations.push(copy)
      },
      block: {
        events: [E('vs', 'rotate_verifiable_identifier', { vs_id: '2', former: DID.a, vid: 'did:web:a2.test' })],
        fetches: ['did:web:a2.test'],
      },
      selector: { dids: [DID.b], includeIssuers: true },
      channels: ['identifiers'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, 'did:web:a2.test|2'])
  })
  it('registration of a new entry: identifiers and trust (DID_DOCUMENT_NOT_FETCHED with no material), triggers include the FETCH', async () => {
    const out = await run({
      mut: (c) =>
        void c.services.push({
          ...structuredClone(svc(c, '2')),
          id: '7',
          vids: [{ vid: 'did:web:new.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null }],
        }),
      block: {
        events: [E('vs', 'register_verifiable_service', { vs_id: '7', vid: 'did:web:new.test' })],
        fetches: ['did:web:new.test'],
      },
      channels: ['identifiers', 'trust'],
      selector: { dids: ['did:web:new.test'] },
    })
    expect(ids(out)).toEqual(['did:web:new.test|7'])
    expect(out[0].identifiers).toBe(true)
    expect(out[0].trust).toMatchObject({ trusted: false, failure: { code: 'DID_DOCUMENT_NOT_FETCHED' } })
    expect(out[0].triggers.map((t: any) => t.kind).sort()).toEqual(['EVENT', 'FETCH'])
  })
  it('a string re-registered by another entry: the new pair and the pair of the former holder are set (L6466)', async () => {
    const prev = listWorld
    const out = await run({
      prev,
      cur: () => {
        const s = listWorld()
        svc(s, '6').vids = [
          { vid: 'did:web:d-old.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null },
        ]
        return s
      },
      mut: () => undefined,
      block: { events: [E('vs', 'register_verifiable_service', { vs_id: '6', vid: 'did:web:d-old.test' })] },
      channels: ['identifiers'],
      selector: { dids: ['did:web:d-old.test'] },
    })
    expect(ids(out)).toEqual(['did:web:d-old.test|5', 'did:web:d-old.test|6'])
  })
})

describe('order of envelopes and of triggers (A12)', () => {
  it('envelopes by vsId ascending then did ascending; triggers in processing order: events, then FETCH by did', async () => {
    const out = await run({
      mut: (c) => {
        svc(c, '2').issued = 1
        svc(c, '3').issued = 1
        cr(c, 'sc-a').proof.ok = false
      },
      block: {
        events: [
          E('ac', 'credential_issuance', { vs_id: '3' }, 2),
          E('ac', 'credential_issuance', { vs_id: '2' }, 1),
          E('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a }, 3),
        ],
        fetches: [DID.a],
      },
      channels: ['statistics', 'trust'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
    expect(out[0].triggers.map((t: any) => t.kind)).toEqual(['EVENT', 'EVENT', 'FETCH'])
    expect(out[0].triggers.filter((t: any) => t.kind === 'EVENT').map((t: any) => t.txHash)).toEqual([TX(1), TX(3)])
  })
  it('a GENESIS item is a source of every channel it changes: kind GENESIS first, then the events', async () => {
    const genesis = { vsIds: ['2'], corporationIds: [], ecosystemIds: [], digests: [] }
    const mut = (c: State) => {
      cr(c, 'sc-a').proof.ok = false
    }
    const out = await run({ mut, block: { genesis }, channels: ['trust', 'credentials'] })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(set(out[0])).toEqual(['credentials', 'trust'])
    expect(out[0].triggers).toEqual([{ kind: 'GENESIS', event: null, txHash: null, did: null }])
    // without a genesis item nor an event the same change is no source
    expect(await run({ mut, channels: ['trust', 'credentials'] })).toEqual([])
    const both = await run({
      mut,
      block: { genesis, events: [E('ac', 'trigger_resolver', { vs_id: '2', vid: DID.a })], fetches: [DID.a] },
      channels: ['trust', 'credentials'],
    })
    expect(both[0].triggers.map((t: any) => t.kind)).toEqual(['GENESIS', 'EVENT', 'FETCH'])
  })
  it('a GENESIS item of an entry whose content is equal sets nothing', async () => {
    const genesis = { vsIds: ['2'], corporationIds: ['2'], ecosystemIds: [], digests: [] }
    expect(await run({ block: { genesis } })).toEqual([])
  })
  it('an end-block event has txHash null', async () => {
    const out = await run({
      mut: (c) => {
        svc(c, '2').issued = 1
      },
      block: { events: [{ module: 'ac', type: 'credential_issuance', txHash: null, attrs: { vs_id: '2' } }] },
      channels: ['statistics'],
    })
    expect(out[0].triggers[0].txHash).toBeNull()
  })
})
