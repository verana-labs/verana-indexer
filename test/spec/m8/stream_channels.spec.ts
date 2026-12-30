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
import {
  ACC,
  after,
  baseline,
  cr,
  DID,
  ev,
  listWorld,
  mkAccreditation,
  mkService,
  point,
  sameInstant,
  svc,
  T,
  vtj,
  withProbe,
} from './_world'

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

describe('accreditations channel: a deleted entry (L6580)', () => {
  const world = (excl: boolean) => () => {
    const s = baseline()
    s.accreditations.push(
      mkAccreditation('10', '3', '2', 'ISSUER'),
      mkAccreditation('20', '2', '2', 'HOLDER', {
        validatorAccreditationId: '10',
        deleted: true,
        endReason: 'EXPIRED',
        excludedAbove: excl,
      })
    )
    return s
  }
  it('an exclusion above a deleted entry sets accreditations on the pair that owns it', async () => {
    const out = await run({
      prev: world(false),
      cur: world(true),
      block: { events: [E('ac', 'set_participation_exclusion', { vs_id: '3', schema_id: '2', role: 'ISSUER' })] },
      channels: ['accreditations'],
    })
    expect(ids(out)).toContain(`${DID.a}|2`)
    expect(set(pairOf(out, DID.a, '2'))).toEqual(['accreditations'])
  })
  it('a lifted exclusion above a deleted entry sets it too, and none without a flag change', async () => {
    const event = E('ac', 'set_participation_exclusion', { vs_id: '3', schema_id: '2', role: 'ISSUER' })
    const lifted = await run({
      prev: world(true),
      cur: world(false),
      block: { events: [event] },
      channels: ['accreditations'],
    })
    expect(ids(lifted)).toContain(`${DID.a}|2`)
    const same = await run({
      prev: world(true),
      cur: world(true),
      block: { events: [event] },
      channels: ['accreditations'],
    })
    expect(ids(same)).not.toContain(`${DID.a}|2`)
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
  it('a fetch that did not read the record that changed is no source: the triggers name the fetch that did', async () => {
    const out = await run({
      prev: withProbe,
      cur: withProbe,
      mut: (c) => {
        vtj(c, '3').digestSri = 'sha384-changed'
      },
      block: { fetches: [DID.a, DID.c] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
    expect(out[0].triggers.map((t: any) => t.did)).toEqual([DID.c])
    const none = await run({
      prev: withProbe,
      cur: withProbe,
      mut: (c) => {
        vtj(c, '3').digestSri = 'sha384-changed'
      },
      block: { fetches: [DID.a] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(none)).toEqual([])
  })
  it('a presentation lists a credential as not yet valid at a fetch: presentations (L6092)', async () => {
    const row = {
      serviceId: `${DID.a}#vpr-schemas-9-vtc-vp`,
      endpoint: 'https://a.test/vp/9.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: [],
    }
    const out = await run({
      prev: () => {
        const w = baseline()
        ev(w, DID.a).presentations.push({ ...row })
        return w
      },
      mut: (c) =>
        void ev(c, DID.a).presentations.push({ ...row, notYetValid: [{ id: 'urn:uuid:1', validFrom: T(300) }] }),
      block: { fetches: [DID.a] },
      channels: ['presentations'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
    expect(out[0].presentations).toBe(true)
  })
  it('a fetch that reads the same Linked VP again sets no presentations: the fetch block and time are not content (L6595)', async () => {
    const row = {
      serviceId: `${DID.a}#vpr-schemas-9-vtc-vp`,
      endpoint: 'https://a.test/vp/9.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: [],
    }
    const out = await run({
      prev: () => {
        const w = baseline()
        ev(w, DID.a).presentations.push({ ...row, fetchedAtBlock: 50, fetchedAtTime: T(50) })
        return w
      },
      mut: (c) => void ev(c, DID.a).presentations.push({ ...row, fetchedAtBlock: 100, fetchedAtTime: T(100) }),
      block: { fetches: [DID.a] },
      channels: ['presentations'],
    })
    expect(ids(out)).toEqual([])
  })
  it('the VTJSC listing of an Ecosystem DID changes: presentations; an unlisted record does not (L6093)', async () => {
    const listed = await run({
      mut: (c) => {
        c.vtjsc[0].digestSri = 'sha384-changed'
      },
      block: { fetches: [DID.a] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(listed)).toEqual([`${DID.ecs}|1`])
    const unlisted = await run({
      mut: (c) => {
        c.vtjsc[0].signerDid = null
        c.vtjsc[0].digestSri = 'sha384-changed'
      },
      prev: () => {
        const w = baseline()
        w.vtjsc[0].signerDid = null
        return w
      },
      block: { fetches: [DID.a] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(unlisted)).toEqual([])
  })
  it('a verification method keeps its id and changes its key: services (L6113)', async () => {
    const out = await run({
      mut: (c) => {
        ev(c, DID.b).keys = ev(c, DID.b).keys.map((k) => `${k}-rotated`)
      },
      block: { fetches: [DID.b] },
      channels: ['services'],
    })
    expect(ids(out)).toEqual([`${DID.b}|3`])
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
  it('a member of a service entry other than id, type and serviceEndpoint changes: services', async () => {
    const out = await run({
      mut: (c, p) => {
        const entry = { id: `${DID.a}#chat`, type: 'DIDCommMessaging', serviceEndpoint: 'https://a.test/x' }
        ev(p, DID.a).services.push({ ...entry, ...{ priority: 0 } })
        ev(c, DID.a).services.push({ ...entry, ...{ priority: 1 } })
      },
      block: { fetches: [DID.a] },
      channels: ['services'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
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

describe('a DID that matches no entry, or not the entry of a pair (L6577)', () => {
  const D_OLD = 'did:web:d-old.test'
  // entry 5 held D_OLD until the block before, within a window that closes between the blocks; entry 6 does not hold it
  const alone = () => {
    const s = listWorld()
    s.services = s.services.filter((x) => x.id !== '6')
    s.services
      .find((x) => x.id === '5')
      ?.vids.splice(0, 1, {
        vid: D_OLD,
        acquiredHeight: 10,
        replacedHeight: 80,
        transitionUntil: after(99, 3),
      })
    return s
  }
  const rotate = E('vs', 'rotate_verifiable_identifier', { vs_id: '5', vid: 'did:web:d.test', former: D_OLD })

  it('keeps the pair of the last entry that held it', async () => {
    const out = await run({ prev: alone, cur: alone, block: { events: [rotate] }, channels: ['identifiers'] })
    expect(ids(out)).toEqual([`${D_OLD}|5`])
  })
  it('a vsAccounts selector reads the identifiers of its entries at the block before too', async () => {
    const out = await run({
      prev: alone,
      cur: alone,
      block: { events: [rotate] },
      channels: ['identifiers'],
      selector: { vsAccounts: [ACC.d] },
    })
    expect(ids(out)).toEqual([`${D_OLD}|5`])
    // a dids selector reaches the pair through the last holder
    const named = await run({
      prev: alone,
      cur: alone,
      block: { events: [rotate] },
      channels: ['identifiers'],
      selector: { dids: [D_OLD] },
    })
    expect(ids(named)).toEqual([`${D_OLD}|5`])
  })
  // entry 6 acquires D_OLD at the block, the window of entry 5 closes
  const taken = () => {
    const s = alone()
    const six = listWorld().services.find((x) => x.id === '6')
    if (six)
      s.services.push({
        ...six,
        vids: [{ vid: D_OLD, acquiredHeight: 100, replacedHeight: null, transitionUntil: null }],
      })
    return s
  }
  const genesis = [
    { entityType: 'VERIFIABLE_SERVICE', vsIds: ['5'], corporationIds: [], ecosystemIds: [], digests: [] },
  ]

  it('a pair whose DID matches other entries but not its own gets one envelope at that block (L6585)', async () => {
    const out = await run({ prev: alone, cur: taken, block: { genesis }, channels: ['identifiers'] })
    const departed = pairOf(out, D_OLD, '5')
    expect(departed.identifiers).toBe(true)
    expect(departed.triggers.map((t: any) => t.kind)).toEqual(['GENESIS'])
  })
  it('a pair that kept the last holder with match null departs when another entry registers the DID (L6585)', async () => {
    const registered = E('vs', 'register_verifiable_service', { vs_id: '6', vid: D_OLD })
    const out = await run({ prev: alone, cur: taken, block: { events: [registered] }, channels: ['identifiers'] })
    expect(pairOf(out, D_OLD, '5').identifiers).toBe(true)
    expect(pairOf(out, D_OLD, '6').identifiers).toBe(true)
  })
  // entry 2 rotates away from the DID at the block and entry 9 registers it
  const departedBlock = () => ({
    cur: () => {
      const s = baseline()
      svc(s, '2').vids = [
        { vid: DID.a, acquiredHeight: 10, replacedHeight: 100, transitionUntil: null },
        { vid: 'did:web:a2.test', acquiredHeight: 100, replacedHeight: null, transitionUntil: null },
      ]
      s.services.push({
        ...svc(s, '3'),
        id: '9',
        vids: [{ vid: DID.a, acquiredHeight: 100, replacedHeight: null, transitionUntil: null }],
      })
      return s
    },
    block: {
      events: [
        E('vs', 'rotate_verifiable_identifier', { vs_id: '2', vid: 'did:web:a2.test', former: DID.a }, 1),
        E('vs', 'register_verifiable_service', { vs_id: '9', vid: DID.a }, 2),
      ],
      fetches: [DID.a],
    },
  })
  it('its envelope carries what Resolve gives at B with match null: trust inline and credentials, not only identifiers (L6585)', async () => {
    const out = await run({ ...departedBlock(), channels: ALL })
    const gone = pairOf(out, DID.a, '2')
    expect(gone.identifiers).toBe(true)
    expect(gone.trust).toMatchObject({ vsId: '2', corporationId: '2', match: null, evaluatedAtBlock: '100' })
    expect(gone.credentials).toBe(true)
    expect(pairOf(out, DID.a, '9').trust.match).toBeUndefined()
  })
  it('...and only the channels subscribed', async () => {
    const out = await run({ ...departedBlock(), channels: ['trust'] })
    expect(pairOf(out, DID.a, '2').trust).toMatchObject({ vsId: '2', match: null })
    expect(pairOf(out, DID.a, '2').identifiers).toBeUndefined()
  })
  it('and none after it: at the next block neither this block nor the one before has the pair, whatever names it', async () => {
    const settled = () => {
      const s = taken()
      s.services
        .find((x) => x.id === '5')
        ?.vids.splice(0, 1, {
          vid: D_OLD,
          acquiredHeight: 10,
          replacedHeight: 80,
          transitionUntil: T(95),
        })
      const six = s.services.find((x) => x.id === '6')
      if (six) six.vids = [{ vid: D_OLD, acquiredHeight: 90, replacedHeight: null, transitionUntil: null }]
      return s
    }
    const named = await run({ prev: settled, cur: settled, block: { events: [rotate] }, channels: ['identifiers'] })
    expect(ids(named)).not.toContain(`${D_OLD}|5`)
    const reached = await run({ prev: settled, cur: settled, block: { genesis }, channels: ['identifiers'] })
    expect(ids(reached)).not.toContain(`${D_OLD}|5`)
  })
  it('a pair that was not one at the block before gets none, whatever event names it', async () => {
    const out = await run({ prev: alone, cur: alone, block: { genesis }, channels: ['identifiers'] })
    expect(ids(out).filter((i) => i.endsWith('|6'))).toEqual([])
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
  const item = (entityType: string, over: Partial<{ vsIds: string[]; corporationIds: string[] }> = {}) => ({
    entityType,
    vsIds: [],
    corporationIds: [],
    ecosystemIds: [],
    digests: [],
    ...over,
  })
  it('a GENESIS item is a source of the channels an event of its entity is one (L5726, L6577): kind GENESIS first, then the events', async () => {
    const genesis = [item('VERIFIABLE_SERVICE', { vsIds: ['2'] })]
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
  it('a GENESIS item sets no channel an event of its entity is no source of', async () => {
    const corp = (c: State) => {
      const x = c.corporations.find((k) => k.id === '2')
      Object.assign(x?.deposit as object, { excluded: true })
    }
    const named = { vsIds: ['2'], corporationIds: ['2'] }
    // a VERIFIABLE_SERVICE or ACCREDITATION item names the corporation, and no event of it changes the corporation
    for (const type of ['VERIFIABLE_SERVICE', 'ACCREDITATION', 'FEE_GRANT', 'DELEGATE_AUTHORIZATION']) {
      expect(await run({ mut: corp, block: { genesis: [item(type, named)] }, channels: ['corporation'] })).toEqual([])
    }
    // the corporation, its deposit and its sponsorship do
    for (const type of ['CORPORATION', 'TRUST_DEPOSIT']) {
      const out = await run({ mut: corp, block: { genesis: [item(type, named)] }, channels: ['corporation'] })
      expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.b}|3`])
    }
    // a type no event of the stream changes is a source of nothing
    expect(
      await run({
        mut: (c) => {
          svc(c, '2').issued = 1
        },
        block: { genesis: [item('EXCHANGE_RATE', named)] },
        channels: ['statistics'],
      })
    ).toEqual([])
  })
  it('the statistics and service of an entry follow the events of its entity too', async () => {
    const mut = (c: State) => {
      svc(c, '2').issued = 1
    }
    // a VERIFIABLE_SERVICE item is a source of service (register), not of statistics; an EXCHANGE_RECORD item of statistics
    expect(
      await run({ mut, block: { genesis: [item('VERIFIABLE_SERVICE', { vsIds: ['2'] })] }, channels: ['statistics'] })
    ).toEqual([])
    const out = await run({
      mut,
      block: { genesis: [item('EXCHANGE_RECORD', { vsIds: ['2'] })] },
      channels: ['statistics'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })
  it('an envelope holds at most one GENESIS trigger, whatever the number of items behind it (L6636)', async () => {
    const mut = (c: State) => {
      cr(c, 'sc-a').proof.ok = false
      const x = c.corporations.find((k) => k.id === '2')
      Object.assign(x?.deposit as object, { excluded: true })
    }
    const genesis = [
      item('VERIFIABLE_SERVICE', { vsIds: ['2'] }),
      item('VERIFIABLE_SERVICE', { vsIds: ['3'] }),
      item('CORPORATION', { corporationIds: ['2'] }),
      item('TRUST_DEPOSIT', { corporationIds: ['2'] }),
    ]
    const out = await run({ mut, block: { genesis }, channels: ['trust', 'credentials', 'corporation'] })
    expect(out.length).toBeGreaterThan(0)
    for (const e of out) expect(e.triggers.filter((t: any) => t.kind === 'GENESIS')).toHaveLength(1)
  })
  it('a GENESIS item of an entry whose content is equal sets nothing', async () => {
    const genesis = [
      item('VERIFIABLE_SERVICE', { vsIds: ['2'], corporationIds: ['2'] }),
      item('CORPORATION', { corporationIds: ['2'] }),
    ]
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

describe('the sources of a block that are not on the pair of the event or of the fetch', () => {
  const A2 = 'did:web:a2.test'
  const NINE = 'did:web:nine.test'
  // entry 2 left DID.a at block 50 for A2, in a window until `until`; entry 9 has its own identifier
  const rotated = (until: string) => {
    const s = baseline()
    svc(s, '2').vids = [
      { vid: DID.a, acquiredHeight: 10, replacedHeight: 50, transitionUntil: until },
      { vid: A2, acquiredHeight: 50, replacedHeight: null, transitionUntil: null },
    ]
    s.services.push(mkService('9', '3', NINE))
    return s
  }
  // entry 9 has DID.a from `height`
  const takenBy9 = (until: string, height: number) => {
    const s = rotated(until)
    svc(s, '9').vids = [
      { vid: NINE, acquiredHeight: 10, replacedHeight: height, transitionUntil: T(height) },
      { vid: DID.a, acquiredHeight: height, replacedHeight: null, transitionUntil: null },
    ]
    return s
  }
  const web = (s: State) =>
    ev(s, DID.a).services.push({ id: `${DID.a}#web`, type: 'LinkedDomains', serviceEndpoint: 'https://a.test' })

  it('a fetch at the block where the window of a pair ends, the DID current of another entry: the pair that departs has it too', async () => {
    const out = await run({
      prev: () => takenBy9(T(100), 60),
      cur: () => takenBy9(T(100), 60),
      mut: web,
      block: { fetches: [DID.a] },
      channels: ['trust', 'services'],
    })
    expect(set(pairOf(out, DID.a, '2'))).toEqual(['services', 'trust'])
    expect(pairOf(out, DID.a, '2').trust).toMatchObject({ vsId: '2', match: null })
    expect(set(pairOf(out, DID.a, '9'))).toEqual(['services'])
  })

  it.each([
    ['in its window', T(200)],
    ['after its window', T(60)],
  ])('a GENESIS item that gives an entry the string another entry held, %s: identifiers of the former holder', async (_label, until) => {
    const genesis = [
      { entityType: 'VERIFIABLE_SERVICE', vsIds: ['9'], corporationIds: ['3'], ecosystemIds: [], digests: [] },
    ]
    const out = await run({
      prev: () => rotated(until),
      cur: () => takenBy9(until, 100),
      block: { genesis },
      channels: ['identifiers'],
    })
    expect(ids(out)).toEqual([`${DID.a}|2`, `${DID.a}|9`, `${NINE}|9`])
    for (const e of out) expect(e.triggers.map((t: any) => t.kind)).toEqual(['GENESIS'])
  })

  it('an event of an entry is no source of the trust of its validator, whose credential ends at the block', async () => {
    const ending = () => {
      const s = baseline()
      cr(s, 'sc-a').validUntil = T(100)
      return s
    }
    const started = E('ac', 'start_onboarding', { vs_id: '4', accreditation_id: '77', schema_id: '1' })
    const at = (vsIds: string[]) =>
      run({ prev: ending, cur: ending, block: { events: [{ ...started, vsIds }] }, channels: ['trust', 'credentials'] })
    expect(await at(['4', '2'])).toEqual([])
    // the entry of the event has it
    const own = { ...started, attrs: { ...started.attrs, vs_id: '2' } }
    const out = await run({ prev: ending, cur: ending, block: { events: [own] }, channels: ['trust', 'credentials'] })
    expect(ids(out)).toEqual([`${DID.a}|2`])
  })

  it.each([
    ['renew_onboarding', {}],
    ['validate_onboarding', { effective_from: '2026-01-01T00:00:00Z' }],
    ['set_accreditation_effective_until', { effective_until: '2027-01-01T00:00:00Z' }],
  ])('%s, which names only the accreditation, is no source for the entry of its validator', async (type, attrs) => {
    const under = () => {
      const s = baseline()
      cr(s, 'sc-a').validUntil = T(100)
      s.accreditations.push(
        mkAccreditation('10', '2', '4', 'ISSUER_GRANTOR'),
        mkAccreditation('11', '4', '4', 'ISSUER', { validatorAccreditationId: '10' })
      )
      return s
    }
    const of = (accreditation_id: string) =>
      run({
        prev: under,
        cur: under,
        block: { events: [{ ...E('ac', type, { accreditation_id, ...attrs }), vsIds: ['4', '2'] }] },
        channels: ['trust', 'credentials'],
      })
    expect(await of('11')).toEqual([])
    // the entry of the accreditation has it
    expect(ids(await of('10'))).toEqual([`${DID.a}|2`])
  })

  it('the same credentials and services in another order are no change', async () => {
    const out = await run({
      prev: () => {
        const s = baseline()
        web(s)
        return s
      },
      mut: (c) => {
        web(c)
        ev(c, DID.a).credentials.reverse()
        ev(c, DID.a).presentations.reverse()
        ev(c, DID.a).services.reverse()
      },
      block: { fetches: [DID.a] },
    })
    expect(out).toEqual([])
  })

  it('a record first read for a credential not yet valid: presentations of the Ecosystem DID', async () => {
    const row = {
      serviceId: `${DID.a}#vpr-schemas-9-vtc-vp`,
      endpoint: 'https://a.test/vp/9.json',
      fetched: true,
      signatureValid: true,
      error: null,
      credentialKeys: [],
      notYetValid: [{ id: 'urn:uuid:1', validFrom: T(300), vtjscUrl: vtj(withProbe(), '3').url }],
    }
    const probed = () => {
      const s = withProbe()
      ev(s, DID.a).presentations.push(row)
      return s
    }
    const out = await run({
      prev: probed,
      cur: probed,
      mut: (c) => {
        vtj(c, '3').digestSri = 'sha384-changed'
      },
      block: { fetches: [DID.a] },
      channels: ['presentations'],
      selector: { dids: [DID.ecs] },
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`])
    expect(out[0].triggers).toEqual([{ kind: 'FETCH', event: null, txHash: null, did: DID.a }])
  })

  it('a record an Ecosystem DID reads again and that now names a schema of another ecosystem: presentations of both', async () => {
    const two = () => {
      const s = withProbe()
      s.services.push(mkService('8', '1', 'did:web:eco8.test'))
      s.ecosystems.push({ ...s.ecosystems[0], id: '8', vsId: '8', vsHistory: [] })
      s.schemas.push({ ...s.schemas[0], id: '80', ecosystemId: '8' })
      return s
    }
    const out = await run({
      prev: two,
      cur: two,
      mut: (c) => {
        const record = vtj(c, '3')
        record.vprRef = (record.vprRef as string).replace(/[0-9]+$/, '80')
        record.signerDid = 'did:web:eco8.test'
        record.listedFrom = { '8': 100 }
      },
      block: { fetches: [DID.ecs] },
      channels: ['presentations'],
    })
    expect(ids(out)).toEqual([`${DID.ecs}|1`, 'did:web:eco8.test|8'])
  })
})
