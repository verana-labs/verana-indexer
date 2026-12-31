// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// The check table: the order of the checks, where a failure code sits and where an exclusion fails are data, and the
// named switches of what the spec leaves open
import { CHECK_TABLE, type CheckRow, type CheckTable, checkTable } from '../../../src/resolver/eval/check_table'
import { Resolver } from '../../../src/resolver/eval/resolve'
import { contextOf, readerOf } from '../../helper/m8_seams'
import type { State } from './_contract'
import { failureOf, resolved } from './_expect'
import {
  anchoringOf,
  baseline,
  cr,
  DID,
  ev,
  mkAccreditation,
  mkParticipation,
  point,
  resultOf,
  sch,
  T,
  withProbe,
} from './_world'

jest.setTimeout(60_000)

const ORDER = [
  'subject',
  'issuerProof',
  'schema',
  'conformance',
  'vtjscSigner',
  'whitelist',
  'validity',
  'anchoring',
  'issuerAuth',
  'holder',
  'exclusion',
]

// The result of the probe `p` of C: through the evaluator built from `table`
async function evaluated(s: State, table: CheckTable = CHECK_TABLE) {
  const p = point(s)
  const r = new Resolver(readerOf(p), contextOf(p), table)
  const pe = await r.ev.pair({ did: DID.c, vsId: '4' })
  const local = pe.local.creds.find((c) => c.cred.id === cr(s, 'p').id)
  if (!local) throw new Error('no probe')
  return { failedAt: local.failedAt, failure: local.failure, order: local.order, names: local.namesPass }
}

const withRows = (rows: readonly CheckRow[], over: Partial<CheckTable> = {}): CheckTable =>
  checkTable({ ...CHECK_TABLE, rows, ...over })
const swap = (a: string, b: string): CheckRow[] => {
  const rows = [...CHECK_TABLE.rows]
  const i = rows.findIndex((r) => r.id === a)
  const j = rows.findIndex((r) => r.id === b)
  ;[rows[i], rows[j]] = [rows[j], rows[i]]
  return rows
}

describe('the table', () => {
  it('holds the eleven checks in the order of IDX-VT-EVAL-3 with the new check after check 3', () => {
    expect(CHECK_TABLE.rows.map((r) => r.id)).toEqual(ORDER)
  })

  it('refuses a table that lacks a check or holds one twice', () => {
    expect(() => checkTable({ ...CHECK_TABLE, rows: CHECK_TABLE.rows.slice(1) })).toThrow(/every check once/)
    expect(() => checkTable({ ...CHECK_TABLE, rows: [...CHECK_TABLE.rows.slice(1), CHECK_TABLE.rows[1]] })).toThrow(
      /every check once/
    )
  })
})

describe('an evaluator built from an altered table', () => {
  // schema 3 revocable with its digest revoked (check 7) and an issuer the schema does not authorize (check 8)
  const failsSevenAndEight = (): State => {
    const s = withProbe()
    sch(s, '3').credentialAnchoring = 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST'
    sch(s, '3').issuerOnboardingMode = 'ISSUER_ONBOARDING_MODE_ECOSYSTEM_ONBOARDING_PROCESS'
    const a = anchoringOf(s, 'p')
    a.digestEntryId = '900'
    s.digests.push({
      id: '900',
      digest: cr(s, 'p').digests?.sha384 ?? '',
      vsId: '3',
      schemaId: '3',
      createdHeight: 50,
      revoked: T(70),
      expires: null,
      deleted: false,
      deletedHeight: null,
      endReason: null,
    })
    return s
  }

  it('the default table reports check 7 before check 8', async () => {
    const r = await evaluated(failsSevenAndEight())
    expect(r.failedAt).toBe('anchoring')
    expect(r.failure).toEqual({ rule: 'TR-4', code: 'DIGEST_REVOKED' })
  })

  it('checks 7 and 8 swapped: check 8 is reported first', async () => {
    const r = await evaluated(failsSevenAndEight(), withRows(swap('anchoring', 'issuerAuth')))
    expect(r.failedAt).toBe('issuerAuth')
    expect(r.failure).toEqual({ rule: 'TR-5', code: 'ISSUER_NOT_AUTHORIZED' })
  })

  // an issuer DID no entry holds, whose DID Document is in force and lists the key of the proof
  const ghostIssuer = (): State => {
    const s = withProbe()
    cr(s, 'p').issuerDid = 'did:web:ghost.test'
    cr(s, 'p').proof = { ok: true, verificationMethod: 'did:web:ghost.test#k1', key: 'did:web:ghost.test#k1' }
    s.evaluations.push({ ...ev(s, DID.b), did: 'did:web:ghost.test', keys: ['did:web:ghost.test#k1'] })
    return s
  }

  it('IDENTIFIER_NOT_MATCHED is reported at check 2 by default', async () => {
    const r = await evaluated(ghostIssuer())
    expect(r.failedAt).toBe('issuerProof')
    expect(r.failure).toEqual({ rule: 'TR-10', code: 'IDENTIFIER_NOT_MATCHED' })
  })

  it('only check 2 names it by default: check 7 does not', () => {
    const named = (id: string) =>
      CHECK_TABLE.rows.find((r) => r.id === id)?.needs.some((n) => n.code === 'IDENTIFIER_NOT_MATCHED')
    expect(named('issuerProof')).toBe(true)
    expect(named('anchoring')).toBe(false)
  })

  it('moved out of check 2 into check 7 (one line of the table) it is reported there', async () => {
    const unmatched = { input: 'issuerMatch', code: 'IDENTIFIER_NOT_MATCHED', rule: 'TR-10' } as const
    const rows = CHECK_TABLE.rows.map((r) =>
      r.id === 'issuerProof'
        ? { ...r, needs: r.needs.filter((n) => n.input !== 'issuerMatch') }
        : r.id === 'anchoring'
          ? { ...r, needs: [unmatched, ...r.needs] }
          : r
    )
    const r = await evaluated(ghostIssuer(), withRows(rows))
    expect(r.failedAt).toBe('anchoring')
    expect(r.failure).toEqual({ rule: 'TR-10', code: 'IDENTIFIER_NOT_MATCHED' })
  })

  it('moved out of every check, the next failing need decides', async () => {
    const rows = CHECK_TABLE.rows.map((r) =>
      r.id === 'issuerProof' ? { ...r, needs: r.needs.filter((n) => n.input !== 'issuerMatch') } : r
    )
    const r = await evaluated(ghostIssuer(), withRows(rows))
    expect(r.failedAt).toBe('anchoring')
    expect(r.failure).toEqual({ rule: 'TR-4', code: 'NOT_ANCHORED' })
  })

  // a recognized HOLDER entry whose participation is excluded
  const excludedHolder = (): State => {
    const s = withProbe()
    sch(s, '3').holderOnboardingMode = 'HOLDER_ONBOARDING_MODE_ISSUER_ONBOARDING_PROCESS'
    s.accreditations.push(
      mkAccreditation('10', '3', '3', 'ISSUER'),
      mkAccreditation('20', '4', '3', 'HOLDER', { validatorAccreditationId: '10' })
    )
    Object.assign(anchoringOf(s, 'p'), { issuerAccreditationId: '10', issuerVsId: null })
    s.participations.push(mkParticipation('4', '3', 'HOLDER', { excluded: true }))
    return s
  }

  it("a HOLDER exclusion fails check 10 by default, under TR-9 when it is the HOLDER entry's own participation", async () => {
    const r = await evaluated(excludedHolder())
    expect(r.failedAt).toBe('exclusion')
    expect(r.failure).toEqual({ rule: 'TR-9', code: 'EXCLUDED' })
  })

  it('under TR-12 once another exclusion is found with it', async () => {
    const s = excludedHolder()
    s.participations.push(mkParticipation('3', '3', 'ISSUER', { excluded: true }))
    const r = await evaluated(s)
    expect(r.failedAt).toBe('exclusion')
    expect(r.failure).toEqual({ rule: 'TR-12', code: 'EXCLUDED' })
  })

  it('with the position moved to check 9 it fails there', async () => {
    const r = await evaluated(
      excludedHolder(),
      withRows(CHECK_TABLE.rows, { exclusionAt: { ...CHECK_TABLE.exclusionAt, HOLDER: 'holder' } })
    )
    expect(r.failedAt).toBe('holder')
    expect(r.failure).toEqual({ rule: 'TR-9', code: 'EXCLUDED' })
  })

  it('the names rule follows the table: a check that leaves it stops hiding the names', async () => {
    const s = baseline()
    cr(s, 'sc-a').proof.ok = false
    const rows = CHECK_TABLE.rows.map((r) => (r.id === 'issuerProof' ? { ...r, names: false } : r))
    const p = point(s)
    const names = async (table: CheckTable) => {
      const r = new Resolver(readerOf(p), contextOf(p), table)
      return r.namesOf('2')
    }
    expect((await names(CHECK_TABLE)).service_name).toBeNull()
    expect((await names(withRows(rows))).service_name).toBe('Alpha Service')
  })
})

describe('every field is derived whatever check fails first', () => {
  const evidenceOf = async (s: State): Promise<any> =>
    resultOf(await resolved(point(s), { did: DID.c, evidence: true }), 'p')

  it('check 5 fails: the fields of the later checks are still returned', async () => {
    const s = withProbe()
    s.ecsWhitelist = []
    const p = await evidenceOf(s)
    expect(failureOf(p)).toEqual({ rule: 'TR-7', code: 'ECOSYSTEM_NOT_WHITELISTED' })
    expect(p.issuedAtTime).not.toBeNull()
    expect(p.evidence.anchoring).not.toBeNull()
    expect(p.evidence.digest).not.toBeNull()
    expect(p.evidence.subject).not.toBeNull()
  })

  it('exclusions are read though an earlier check fails', async () => {
    const s = withProbe()
    s.ecsWhitelist = []
    s.participations.push(mkParticipation('3', '3', 'ISSUER', { excluded: true }))
    const p = await evidenceOf(s)
    expect(failureOf(p)?.code).toBe('ECOSYSTEM_NOT_WHITELISTED')
    expect(p.evidence.exclusions.map((e: any) => e.position)).toEqual(['ISSUER'])
  })

  it('an input that no check gave is null, and exclusions are empty', async () => {
    const s = withProbe()
    s.vtjsc = s.vtjsc.map((v) => ({ ...v, resolves: false }))
    const p = await evidenceOf(s)
    expect(failureOf(p)).toEqual({ rule: 'TR-3', code: 'SCHEMA_NOT_RESOLVED' })
    expect(p).toMatchObject({ schemaId: null, issuedAtTime: null })
    expect(p.evidence).toMatchObject({ anchoring: null, digest: null, digestEntry: null, exclusions: [] })
  })
})
