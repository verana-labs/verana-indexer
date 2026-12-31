// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The `presentations` and `services` contents at each side's T, and dates that pass (spec L6791, L6802, L6812)
import { type ChannelName, changesAt, type EventSpec, type KeyUseSpec, type State } from './_contract'
import { conforms } from './_expect'
import { baseline, clone, cr, DID, digestOf, ev, point, T, withNonEcsProbe } from './_world'

jest.setTimeout(60_000)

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

const world = (): State => withNonEcsProbe(baseline())

// the presentation of `n`, a credential of schema 4 that A does not rely on
const vpN = (s: State) => {
  const found = ev(s, DID.a).presentations.find((p) => p.endpoint === 'https://a.test/vp/4.json')
  if (!found) throw new Error('no presentation')
  return found
}

const key = (over: Partial<KeyUseSpec> = {}): KeyUseSpec => ({
  verificationMethod: `${DID.a}#k1`,
  key: `${DID.a}#k1`,
  ...over,
})

const trigger: EventSpec = {
  module: 'ac',
  type: 'trigger_resolver',
  txHash: '0'.repeat(64),
  attrs: { vs_id: '2', vid: DID.a },
}

interface Run {
  // applied to both sides
  both?: (s: State) => void
  cur?: (s: State) => void
  fetch?: boolean
  channels?: ChannelName[]
}

// Block 100 over block 99: the envelope of (A, 2)
async function envelope(r: Run): Promise<any> {
  const prev = world()
  r.both?.(prev)
  const cur = clone(prev)
  r.cur?.(cur)
  const out = await changesAt(
    point(prev, { height: 99 }),
    point(cur, { height: 100 }),
    r.fetch === false ? { events: [], fetches: [] } : { events: [trigger], fetches: [DID.a] },
    { channels: Object.fromEntries((r.channels ?? ALL).map((c) => [c, true])) }
  )
  for (const env of out) conforms('changes', 'ChangeEnvelope', env)
  return out.find((e) => e.did === DID.a && e.vsId === '2') ?? null
}

const reclaim = (s: State) => {
  cr(s, 'n').claims = { note: 'changed' }
}
const set = async (r: Run, channel: ChannelName): Promise<boolean> => (await envelope(r))?.[channel] === true

describe('presentations: the credential set of each side at its own T (L6791)', () => {
  it('signed at the end of both blocks: by digestSri, so the same ids with another content are a change', async () => {
    expect(await set({ cur: reclaim }, 'presentations')).toBe(true)
    // the key ends at the block after: still signed at both
    expect(
      await set(
        {
          both: (s) => {
            vpN(s).proofKeys = [key({ expires: T(101) })]
          },
          cur: reclaim,
        },
        'presentations'
      )
    ).toBe(true)
  })

  it.each([
    ['at the block', 100],
    ['at the block before', 99],
    ['two blocks before', 98],
  ])('a key that ended %s: not signed on both sides, so by credentialIds', async (_label, end) => {
    const both = (s: State) => {
      vpN(s).proofKeys = [key({ expires: T(end) })]
    }
    expect(await set({ both, cur: reclaim }, 'presentations')).toBe(false)
  })

  it('signatureValid true on one side only, by the re-evaluation: verificationMethods change too', async () => {
    const cur = (s: State) => {
      vpN(s).signatureValid = false
    }
    expect(await set({ cur }, 'presentations')).toBe(true)
  })

  it('a `revoked` added to the verification method of a proof: verificationMethods', async () => {
    const cur = (s: State) => {
      vpN(s).proofKeys = [key({ revoked: T(200) })]
    }
    expect(await set({ cur }, 'presentations')).toBe(true)
  })

  it('notYetValid: a change of its items is a change', async () => {
    const early = (s: State) => {
      vpN(s).notYetValid = [{ id: 'https://creds.test/late.json', validFrom: T(500) }]
    }
    expect(await set({ cur: early }, 'presentations')).toBe(true)
  })

  it('notYetValid is empty from the end of the key: reported with a fetch at that block only', async () => {
    const both = (s: State) => {
      vpN(s).proofKeys = [key({ expires: T(100) })]
      vpN(s).notYetValid = [{ id: 'https://creds.test/late.json', validFrom: T(500) }]
    }
    expect(await set({ both }, 'presentations')).toBe(true)
    expect(await envelope({ both, fetch: false })).toBeNull()
  })

  it('a fetch that reads the same content sets nothing', async () => {
    expect(await envelope({})).toBeNull()
  })
})

describe('a date that passes is never a source (L6802)', () => {
  const passes: [string, (s: State, at: string) => void][] = [
    [
      'the end of the key of a Linked VP',
      (s, at) => {
        vpN(s).proofKeys = [key({ expires: at })]
      },
    ],
    [
      'the `expires` of a Digest entry',
      (s, at) => {
        digestOf(s, 'sc-a').expires = at
      },
    ],
    [
      'the `validUntil` of a credential, an `ownEnds` time',
      (s, at) => {
        cr(s, 'sc-a').validUntil = at
      },
    ],
  ]

  it.each(passes)('%s passes between two blocks: no envelope on any channel', async (_label, end) => {
    expect(await envelope({ both: (s) => end(s, T(100)), fetch: false })).toBeNull()
  })

  it.each(passes)('%s passes at the block of a fetch: the credentials carry the change', async (_label, end) => {
    expect(await set({ both: (s) => end(s, T(100)) }, 'credentials')).toBe(true)
  })

  it.each(
    passes
  )('%s passed earlier: the next source carries the ended values and no change of its own', async (_label, end) => {
    expect(await envelope({ both: (s) => end(s, T(50)) })).toBeNull()
    const other = await envelope({
      both: (s) => end(s, T(50)),
      cur: (s) => {
        cr(s, 'oc-a').claims = { legalName: 'New' }
      },
      channels: ['credentials'],
    })
    expect(other?.credentials).toBe(true)
  })

  it('the trust values of the next source are those derived after the end', async () => {
    const out = await envelope({
      both: (s) => {
        digestOf(s, 'sc-a').expires = T(50)
      },
      cur: (s) => {
        cr(s, 'sc-a').proof.ok = false
      },
    })
    expect(out?.trust ?? false).toBe(false)
  })
})

describe('services: the verification methods of the DID Document (L6792)', () => {
  const methods = (s: State) => {
    ev(s, DID.a).otherKeys = [`${DID.a}#auth`]
  }

  it('a method outside assertionMethod changes: services', async () => {
    const cur = (s: State) => {
      ev(s, DID.a).otherKeys = [`${DID.a}#auth-2`]
    }
    expect(await set({ both: methods, cur }, 'services')).toBe(true)
  })

  it('the same methods: nothing', async () => {
    expect(await envelope({ both: methods })).toBeNull()
  })

  it('an assertionMethod key that gets a `revoked`: services (L6812)', async () => {
    const cur = (s: State) => {
      ev(s, DID.a).keyDates = { [`${DID.a}#k1`]: { revoked: T(200) } }
    }
    expect(await set({ cur }, 'services')).toBe(true)
  })
})

describe('a pair with nothing has empty content (L6782)', () => {
  it('a new entry whose fetch gave nothing sets neither presentations nor services', async () => {
    const out = await changesAt(
      point(baseline(), { height: 99 }),
      point(
        (() => {
          const s = baseline()
          s.services.push({
            ...clone(s.services[1]),
            id: '8',
            vids: [{ ...s.services[1].vids[0], vid: 'did:web:n.test', acquiredHeight: 100 }],
          })
          s.evaluations.push({
            did: 'did:web:n.test',
            didDocumentFetchedAtBlock: null,
            didDocumentError: 'UNREACHABLE',
            keys: [],
            services: [],
            presentations: [],
            credentials: [],
          })
          return s
        })(),
        { height: 100 }
      ),
      {
        events: [
          {
            ...trigger,
            module: 'vs',
            type: 'register_verifiable_service',
            attrs: { vs_id: '8', vid: 'did:web:n.test' },
          },
        ],
        fetches: ['did:web:n.test'],
      },
      { channels: { identifiers: true, presentations: true, services: true } }
    )
    const env = out.find((e) => e.did === 'did:web:n.test')
    expect([env?.identifiers, env?.presentations, env?.services]).toEqual([true, false, false])
  })
})
