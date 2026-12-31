// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-VS-QRY-6 Check VS Account Message (L1754-1914), the request: the six messages, what each requires and refuses,
// the 400 and 404 matrix. The recording is m6 at its last block.

import { CHK, check, E, MSG, type P, path, type World, world } from './_check'
import { close, expectProblem, type Fx, get, M6_FILES, open } from './_fixture'

jest.setTimeout(900_000)

let fx: Fx
let w: World
let digest = ''

const BASE: Record<string, P> = {
  issuance: { vs_id: E.issuerVs, msg_type: MSG.ISS, schema_id: E.schema, issuer_accreditation_id: E.issuerAcc },
  issuance_open: { vs_id: E.issuerVs, msg_type: MSG.ISS, schema_id: E.schema, issuer_vs_id: E.issuerVs },
  presentation: {
    vs_id: E.verifierVs,
    msg_type: MSG.PRES,
    schema_id: E.schema,
    verifier_accreditation_id: E.verifierAcc,
    issuer_accreditation_id: E.issuerAcc,
  },
  presentation_open: {
    vs_id: E.verifierVs,
    msg_type: MSG.PRES,
    schema_id: E.schema,
    verifier_vs_id: E.verifierVs,
    issuer_vs_id: '45',
  },
  validation: { vs_id: E.validatorVs, msg_type: MSG.VAL, id: E.applicant },
  store: { vs_id: E.storeVs, msg_type: MSG.STORE },
  revoke: { vs_id: E.storeVs, msg_type: MSG.REVOKE, digest: '' },
  revoke_acc: { vs_id: E.issuerVs, msg_type: MSG.REVOKE, digest: '', accreditation_id: E.issuerAcc },
  trigger: { vs_id: E.verifierVs, msg_type: MSG.TRIG },
  trigger_id: { vs_id: E.verifierVs, msg_type: MSG.TRIG, id: E.verifierAcc },
}

const base = (name: string): P => {
  const p = { ...BASE[name] }
  if (p.digest === '') p.digest = digest
  return p
}

beforeAll(async () => {
  fx = await open('chkp', M6_FILES)
  w = await world(fx)
  digest = w.digests[0].digest
})
afterAll(async () => close(fx))

describe('the recording holds what the cases rely on', () => {
  it('has the entries and the digest', () => {
    expect(w.vs.get(E.issuerVs).vs_account).not.toBe('')
    expect(w.vs.get(E.issuerVs).roles.some((r: any) => r.accreditation_ids.includes(E.issuerAcc))).toBe(true)
    expect(w.ac.get(E.issuerAcc)).toMatchObject({ vs_id: E.issuerVs, role: 'ISSUER', schema_id: E.schema })
    expect(w.ac.get(E.verifierAcc)).toMatchObject({ vs_id: E.verifierVs, role: 'VERIFIER', schema_id: E.schema })
    expect(w.ac.get(E.applicant).validator_vs_id).toBe(E.validatorVs)
    expect(w.vs.get('45').vs_account).not.toBe('')
    expect(digest).toMatch(/^[A-Za-z0-9+/=]+$/)
  })
})

describe('a well-formed request of each message is answered 200', () => {
  it.each(Object.keys(BASE))('%s', async (name) => {
    const res = await check(fx, base(name))
    expect(res.status).toBe(200)
    expect(res.json.block_height).toBeDefined()
  })

  it('the optional parameters are accepted where the message takes them', async () => {
    const full: P[] = [
      {
        ...base('issuance'),
        credential_digest: digest,
        vua_issuer_accreditation_id: '9',
        gas_limit: 100000,
        fee_granted: true,
      },
      { ...base('presentation'), anchored: true, vua_issuer_accreditation_id: '9', gas_limit: 1, fee_granted: false },
      { ...base('validation'), gas_limit: 1, fee_granted: true },
      { ...base('store'), gas_limit: 1, fee_granted: true },
      { ...base('revoke_acc'), gas_limit: 1, fee_granted: true },
      { ...base('trigger'), gas_limit: 1, fee_granted: true },
    ]
    for (const p of full) expect((await check(fx, p)).status).toBe(200)
  })

  it('a true or false boolean in either case is a boolean only as written by the spec', async () => {
    for (const v of ['true', 'false']) expect((await check(fx, { ...base('store'), fee_granted: v })).status).toBe(200)
  })
})

describe('400: the request itself', () => {
  const cases: [string, P][] = [
    ['no vs_id', { msg_type: MSG.STORE }],
    ['vs_id empty', { vs_id: '', msg_type: MSG.STORE }],
    ['vs_id not a number', { vs_id: 'x', msg_type: MSG.STORE }],
    ['vs_id negative', { vs_id: '-1', msg_type: MSG.STORE }],
    ['vs_id fractional', { vs_id: '1.5', msg_type: MSG.STORE }],
    ['vs_id beyond uint64', { vs_id: '18446744073709551616', msg_type: MSG.STORE }],
    ['vs_id hex', { vs_id: '0x5', msg_type: MSG.STORE }],
    ['no msg_type', { vs_id: E.storeVs }],
    ['msg_type empty', { vs_id: E.storeVs, msg_type: '' }],
    ['msg_type unknown', { vs_id: E.storeVs, msg_type: 'MSG_TYPE_UPDATE_CORPORATION' }],
    ['msg_type lower case', { vs_id: E.storeVs, msg_type: MSG.STORE.toLowerCase() }],
    ['msg_type a number', { vs_id: E.storeVs, msg_type: '5' }],
    ['msg_type without the prefix', { vs_id: E.storeVs, msg_type: 'STORE_DIGEST' }],
    ['unknown parameter', { vs_id: E.storeVs, msg_type: MSG.STORE, foo: 'bar' }],
    ['gas_limit not a number', { ...BASE.store, gas_limit: 'x' }],
    ['gas_limit negative', { ...BASE.store, gas_limit: '-5' }],
    ['gas_limit fractional', { ...BASE.store, gas_limit: '1.5' }],
    ['gas_limit beyond uint64', { ...BASE.store, gas_limit: '18446744073709551616' }],
    ['fee_granted not a boolean', { ...BASE.store, fee_granted: 'yes' }],
    ['fee_granted 1', { ...BASE.store, fee_granted: '1' }],
    ['fee_granted True', { ...BASE.store, fee_granted: 'True' }],
  ]
  it.each(cases)('%s', async (_n, p) => {
    expectProblem(await check(fx, p), 400)
  })

  it('a parameter given twice', async () => {
    const res = await get(fx.api, `${CHK}?vs_id=${E.storeVs}&vs_id=${E.issuerVs}&msg_type=${MSG.STORE}`)
    expectProblem(res, 400)
  })

  it('an invalid request is a 400 before an unknown vs_id is a 404', async () => {
    expectProblem(await check(fx, { vs_id: '99999', msg_type: 'nope' }), 400)
  })

  it('the 400 is problem+json with status, title and detail', async () => {
    const res = await check(fx, { vs_id: 'x', msg_type: MSG.STORE })
    expectProblem(res, 400)
    expect(typeof res.json.detail).toBe('string')
  })
})

describe('400: what each message requires', () => {
  const missing: [string, string, string][] = [
    ['Issuance without schema_id', 'issuance', 'schema_id'],
    ['Issuance without an issuer reference', 'issuance', 'issuer_accreditation_id'],
    ['Presentation without schema_id', 'presentation', 'schema_id'],
    ['Presentation without a verifier reference', 'presentation', 'verifier_accreditation_id'],
    ['Presentation without an issuer reference', 'presentation', 'issuer_accreditation_id'],
    ['Validation without id', 'validation', 'id'],
    ['Revoke without digest', 'revoke', 'digest'],
  ]
  it.each(missing)('%s', async (_n, name, key) => {
    const p = base(name)
    delete p[key]
    expectProblem(await check(fx, p), 400)
  })

  it('Issuance with both issuer references', async () => {
    expectProblem(await check(fx, { ...base('issuance'), issuer_vs_id: E.issuerVs }), 400)
  })

  it('Presentation with both issuer references', async () => {
    expectProblem(await check(fx, { ...base('presentation'), issuer_vs_id: '45' }), 400)
  })

  it('Presentation with both verifier references', async () => {
    expectProblem(await check(fx, { ...base('presentation'), verifier_vs_id: E.verifierVs }), 400)
  })

  it('a reference of 0 names nothing: it does not count as given', async () => {
    expectProblem(await check(fx, { ...base('issuance'), issuer_accreditation_id: '0' }), 400)
  })
})

describe('400: what a message does not take', () => {
  const extra: Record<string, P> = {
    verifier_accreditation_id: { verifier_accreditation_id: E.verifierAcc },
    verifier_vs_id: { verifier_vs_id: E.verifierVs },
    id: { id: '1' },
    digest: { digest: 'AAAA' },
    accreditation_id: { accreditation_id: E.issuerAcc },
    anchored: { anchored: true },
    credential_digest: { credential_digest: 'AAAA' },
    vua_issuer_accreditation_id: { vua_issuer_accreditation_id: '9' },
    schema_id: { schema_id: E.schema },
    issuer_accreditation_id: { issuer_accreditation_id: E.issuerAcc },
    issuer_vs_id: { issuer_vs_id: '45' },
  }
  const refuses: Record<string, string[]> = {
    issuance: ['verifier_accreditation_id', 'verifier_vs_id', 'id', 'digest', 'accreditation_id', 'anchored'],
    presentation: ['id', 'digest', 'accreditation_id', 'credential_digest'],
    validation: [
      'schema_id',
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'digest',
      'accreditation_id',
      'anchored',
      'credential_digest',
      'vua_issuer_accreditation_id',
    ],
    store: [
      'schema_id',
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'id',
      'accreditation_id',
      'anchored',
      'credential_digest',
      'vua_issuer_accreditation_id',
    ],
    revoke_acc: [
      'schema_id',
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'id',
      'anchored',
      'credential_digest',
      'vua_issuer_accreditation_id',
    ],
    trigger: [
      'schema_id',
      'issuer_accreditation_id',
      'issuer_vs_id',
      'verifier_accreditation_id',
      'verifier_vs_id',
      'digest',
      'accreditation_id',
      'anchored',
      'credential_digest',
      'vua_issuer_accreditation_id',
    ],
  }
  const rows: [string, string][] = Object.entries(refuses).flatMap(([name, keys]) =>
    keys.map((k) => [name, k] as [string, string])
  )
  it.each(rows)('%s refuses %s', async (name, key) => {
    const p = { ...base(name), ...extra[key] }
    // a parameter the base already carries is replaced, not added: skip the pair that would be the message's own
    if (key in base(name)) return
    expectProblem(await check(fx, p), 400)
  })
})

describe('400: a reference to the entry the message acts in is not vs_id', () => {
  it('Issuance: issuer_vs_id other than vs_id', async () => {
    expectProblem(await check(fx, { ...base('issuance_open'), issuer_vs_id: '45' }), 400)
  })

  it('Issuance: the entry of issuer_accreditation_id belongs to another vs_id', async () => {
    expectProblem(await check(fx, { ...base('issuance'), issuer_accreditation_id: '9' }), 400)
  })

  it('Presentation: verifier_vs_id other than vs_id', async () => {
    expectProblem(await check(fx, { ...base('presentation_open'), verifier_vs_id: '43' }), 400)
  })

  it('Presentation: the entry of verifier_accreditation_id belongs to another vs_id', async () => {
    expectProblem(await check(fx, { ...base('presentation'), verifier_accreditation_id: '9' }), 400)
  })

  it('Revoke: the entry of accreditation_id belongs to another vs_id', async () => {
    expectProblem(await check(fx, { ...base('revoke_acc'), accreditation_id: '9' }), 400)
  })

  it('Revoke: an accreditation_id on a service that has none', async () => {
    expectProblem(await check(fx, { ...base('revoke'), accreditation_id: E.issuerAcc }), 400)
  })

  it('Validation: the validator entry of id belongs to another vs_id', async () => {
    expectProblem(await check(fx, { ...base('validation'), vs_id: E.issuerVs }), 400)
  })

  it('the references that may name another service are accepted: the issuer of a Presentation', async () => {
    expect((await check(fx, base('presentation_open'))).status).toBe(200)
    expect((await check(fx, base('presentation'))).status).toBe(200)
  })
})

describe('404', () => {
  // the method must exist for a 404 to mean an unknown entry
  beforeEach(async () => {
    expect((await check(fx, base('store'))).status).toBe(200)
  })

  it.each(['99999', '48', '1000000000'])('vs_id %s names no entry', async (id) => {
    expectProblem(await check(fx, { ...base('store'), vs_id: id }), 404)
  })

  it('schema_id names no schema (Issuance)', async () => {
    expectProblem(await check(fx, { ...base('issuance'), schema_id: '9999' }), 404)
  })

  it('schema_id names no schema (Presentation)', async () => {
    expectProblem(await check(fx, { ...base('presentation'), schema_id: '9999' }), 404)
  })

  it('Validation: id names no entry', async () => {
    expectProblem(await check(fx, { ...base('validation'), id: '99999' }), 404)
  })

  it('an entry that does not exist yet at the requested block', async () => {
    expectProblem(await check(fx, base('store'), 3), 404)
  })

  it('the requested block is above the last one', async () => {
    expectProblem(await check(fx, base('store'), 99999999), 400)
  })

  it('every method of the entry exists at the last block and is 200 there', async () => {
    const res = await check(fx, base('store'), Number(w.gas.block_height))
    expect(res.status).toBe(200)
    expect(res.json.block_height).toBe(String(w.gas.block_height))
  })

  it('a path without the query is 400 and not 404', async () => {
    const res = await get(fx.api, CHK)
    expectProblem(res, 400)
  })

  it('the path helper builds what the cases send', () => {
    expect(path({ vs_id: 1, msg_type: MSG.STORE, x: undefined })).toBe(`${CHK}?vs_id=1&msg_type=${MSG.STORE}`)
  })
})

describe('400: values of the message that are well-formed requests of the method', () => {
  it('a digest that is not standard base64', async () => {
    expectProblem(await check(fx, { ...base('revoke'), digest: '!!not-base64!!' }), 400)
  })

  it('a digest in URL-safe base64 is not standard base64', async () => {
    expectProblem(await check(fx, { ...base('revoke'), digest: 'ab-_' }), 400)
  })

  it('a credential_digest that is not standard base64', async () => {
    expectProblem(await check(fx, { ...base('issuance'), credential_digest: '!!not-base64!!' }), 400)
  })

  it('a percent-encoded digest is decoded once', async () => {
    const d = w.digests.find((x: any) => /[+/=]/.test(x.digest)) ?? w.digests[0]
    const res = await check(fx, { ...base('revoke'), digest: d.digest })
    expect(res.status).toBe(200)
  })
})
