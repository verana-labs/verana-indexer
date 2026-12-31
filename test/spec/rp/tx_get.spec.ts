// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// IDX-INDEXER-QRY-9 Get Transaction (spec L5647-5700): status, log, activity, proposal_executions, the duplicate rule.
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { gunzipSync, gzipSync } from 'node:zlib'
import { dbName, startApi, syncRecording } from '../m1b/_harness'
import { SEG1, SEG2 } from '../m1b/_recording'
import { close, expectOk, expectProblem, type Fx, fresh, get, getAt, M0_FILES, open } from './_fixture'
import { Seeds, sqlOf } from './_sql'
import { hashOf, type RawTx, readTxs, resolve } from './_tx'

jest.setTimeout(900_000)

const TX = '/v5/indexer/tx'
const all = M0_FILES.flatMap(readTxs)
const lower = (h: string): string => h.toLowerCase()
let fx: Fx

beforeAll(async () => {
  fx = await open('tx')
}, 900_000)

afterAll(async () => {
  await close(fx)
})

const tx = (hash: string, h?: number) => getAt(fx, `${TX}/${hash}`, h)
const KEYS = [
  'activity',
  'block_height',
  'code',
  'codespace',
  'height',
  'log',
  'proposal_executions',
  'status',
  'time',
  'tx_hash',
]

describe('the recording', () => {
  it('holds executed, failed and group-executing transactions, none of them in two blocks', () => {
    expect(all.length).toBeGreaterThan(700)
    expect(all.filter((t) => t.code !== 0).map((t) => t.height)).toEqual([337, 439, 633, 647])
    expect(new Set(all.map((t) => t.hash)).size).toBe(all.length)
    const results = new Set(all.flatMap((t) => t.execs.map((e) => e.executor_result)))
    expect(results).toEqual(
      new Set([
        'PROPOSAL_EXECUTOR_RESULT_SUCCESS',
        'PROPOSAL_EXECUTOR_RESULT_FAILURE',
        'PROPOSAL_EXECUTOR_RESULT_NOT_RUN',
      ])
    )
  })
})

describe('L5654-5670 response and status', () => {
  it('every transaction of the recording: status, height, time, code, codespace, log, proposal_executions', async () => {
    const last = 961
    for (const t of all) {
      const body = expectOk(await tx(t.hash))
      expect(Object.keys(body).sort()).toEqual(KEYS)
      expect({
        hash: body.tx_hash,
        status: body.status,
        height: body.height,
        time: body.time,
        code: body.code,
        codespace: body.codespace,
        log: body.log,
        execs: body.proposal_executions,
        at: body.block_height,
      }).toEqual({
        hash: t.hash,
        status: t.code === 0 ? 'EXECUTED' : 'FAILED',
        height: String(t.height),
        time: t.time,
        code: t.code,
        codespace: t.codespace,
        log: t.log,
        execs: t.code === 0 ? t.execs : [],
        at: String(last),
      })
    }
  })

  it('L5654 the hash is hex in any case and answered in upper case', async () => {
    const t = all[40]
    for (const form of [t.hash, lower(t.hash), `${t.hash.slice(0, 30)}${lower(t.hash.slice(30))}`]) {
      expect(expectOk(await tx(form)).tx_hash).toBe(t.hash)
    }
  })

  it('L5662 a failed transaction is FAILED with its code, codespace and log', async () => {
    const t = all.find((x) => x.height === 337) as RawTx
    const body = expectOk(await tx(t.hash))
    expect(body).toMatchObject({
      status: 'FAILED',
      height: '337',
      code: 1121,
      codespace: 'de',
      proposal_executions: [],
    })
    expect(body.log).toBe(t.log)
    expect(body.log.length).toBeGreaterThan(0)
  })

  it('L5663 UNKNOWN is HTTP 200 with null height, time, code, codespace and log, and empty lists', async () => {
    const body = expectOk(await tx('d3a15120c94cbda2f04d8702ddd7a186c65eff75b5b5c444a900a1ec85f9587c'))
    expect(body).toEqual({
      tx_hash: 'D3A15120C94CBDA2F04D8702DDD7A186C65EFF75B5B5C444A900A1EC85F9587C',
      status: 'UNKNOWN',
      height: null,
      time: null,
      code: null,
      codespace: null,
      log: null,
      activity: [],
      proposal_executions: [],
      block_height: '961',
    })
  })

  it('L5690 a transaction in a block after the response block is UNKNOWN at that block, with the block echoed', async () => {
    const t = all.find((x) => x.height === 647) as RawTx
    for (const h of [646, 500, 1]) {
      const body = expectOk(await tx(t.hash, h))
      expect(body).toMatchObject({ status: 'UNKNOWN', height: null, time: null, code: null, block_height: String(h) })
    }
    expect(expectOk(await tx(t.hash, 647)).status).toBe('FAILED')
    expect(expectOk(await tx(t.hash, 648)).status).toBe('FAILED')
  })

  it('the response block is the last processed block without At-Block-Height', async () => {
    expect(expectOk(await tx(all[0].hash)).block_height).toBe('961')
  })
})

describe('L5671 activity', () => {
  const byBlock = new Map<number, any[]>()
  async function changesAt(h: number): Promise<any[]> {
    const hit = byBlock.get(h)
    if (hit) return hit
    const out: any[] = []
    let min = 0n
    for (;;) {
      const page = expectOk(await getAt(fx, `/v5/indexer/changes?limit=1024${min > 0n ? `&min_id=${min}` : ''}`, h))
      out.push(...page.activity)
      if (page.activity.length < 1024) break
      min = BigInt(page.activity.at(-1).id) + 1n
    }
    byBlock.set(h, out)
    return out
  }

  it('an executed transaction lists the items List Changes returns for its hash at its block, in id order', async () => {
    let withItems = 0
    for (const t of all.filter((x) => x.code === 0)) {
      const want = (await changesAt(t.height)).filter((i) => i.tx_hash === t.hash)
      const got = expectOk(await tx(t.hash)).activity
      expect({ h: t.height, got }).toEqual({ h: t.height, got: want })
      if (want.length > 0) withItems++
      const ids = got.map((i: any) => BigInt(i.id))
      expect([...ids].sort((a, b) => (a < b ? -1 : 1))).toEqual(ids)
    }
    expect(withItems).toBeGreaterThan(100)
  })

  it('a failed transaction lists only the items of the x/feegrant events of its fee deduction (no message items)', async () => {
    for (const t of all.filter((x) => x.code !== 0)) {
      const items = (await changesAt(t.height)).filter((i) => i.tx_hash === t.hash)
      const got = expectOk(await tx(t.hash)).activity
      expect(got).toEqual(items.filter((i) => i.entity_type === 'FEE_GRANT' && i.msg_index === null))
      for (const i of got) expect(i.msg).toBeNull()
    }
  })

  it('an item of the same block with another hash is never listed', async () => {
    const t = all.find((x) => x.height === 19) as RawTx
    const got = expectOk(await tx(t.hash)).activity
    expect(got.length).toBeGreaterThan(0)
    expect(new Set(got.map((i: any) => i.tx_hash))).toEqual(new Set([t.hash]))
  })
})

describe('L5672 proposal_executions: one item per EventExec, in event order', () => {
  it('SUCCESS, FAILURE and NOT_RUN are all reported, the proposal id as a string', async () => {
    const want = (h: number): RawTx => all.find((x) => x.height === h) as RawTx
    expect(expectOk(await tx(want(19).hash)).proposal_executions).toEqual([
      { proposal_id: '1', executor_result: 'PROPOSAL_EXECUTOR_RESULT_NOT_RUN' },
    ])
    expect(expectOk(await tx(want(20).hash)).proposal_executions).toEqual([
      { proposal_id: '1', executor_result: 'PROPOSAL_EXECUTOR_RESULT_SUCCESS' },
    ])
    expect(expectOk(await tx(want(31).hash)).proposal_executions).toEqual([
      { proposal_id: '3', executor_result: 'PROPOSAL_EXECUTOR_RESULT_FAILURE' },
    ])
    expect(expectOk(await tx(want(34).hash)).proposal_executions).toEqual([
      { proposal_id: '3', executor_result: 'PROPOSAL_EXECUTOR_RESULT_FAILURE' },
    ])
  })

  it('a transaction that executes no proposal has []', async () => {
    const t = all.find((x) => x.execs.length === 0 && x.code === 0) as RawTx
    expect(expectOk(await tx(t.hash)).proposal_executions).toEqual([])
  })

  it('a transaction with several EventExec lists them in event order', async () => {
    const many = all.filter((x) => x.execs.length > 1)
    for (const t of many) expect(expectOk(await tx(t.hash)).proposal_executions).toEqual(t.execs)
  })

  it('the item keys are exactly proposal_id and executor_result', async () => {
    const t = all.find((x) => x.height === 31) as RawTx
    expect(Object.keys(expectOk(await tx(t.hash)).proposal_executions[0]).sort()).toEqual([
      'executor_result',
      'proposal_id',
    ])
  })
})

describe('L5700 errors', () => {
  const ok = 'a'.repeat(64)
  it.each([
    ['63 characters', 'a'.repeat(63)],
    ['65 characters', 'a'.repeat(65)],
    ['non-hex', `${'a'.repeat(63)}g`],
    ['0x prefix', `0x${'a'.repeat(62)}`],
    ['sign', `-${'a'.repeat(63)}`],
  ])('400 for a tx_hash of %s', async (_n, v) => {
    expectOk(await tx(ok))
    expectProblem(await tx(v), 400)
  })

  it('400 for a tx_hash of base64 sent percent-encoded, 404 when its slash stays unencoded', async () => {
    const b64 = 'KV/6lbKNn1ISqxS5SnTAp6bGWYKl2vz/R1HYd0kRXVs='
    expectProblem(await tx(encodeURIComponent(b64)), 400)
    expectProblem(await tx(b64), 404)
  })

  it('400 for an unknown query parameter and for an At-Block-Height above the last block', async () => {
    expectProblem(await get(fx.api, `${TX}/${ok}?foo=1`), 400)
    expectProblem(await tx(ok, 962), 400)
  })

  it('an unknown hash is never 404', async () => {
    expect((await tx(ok)).status).toBe(200)
  })
})

describe('L5676 the transaction is recorded whatever its result, a restart from an export is not complete', () => {
  it('a database that starts at the exported genesis holds the later transactions and answers UNKNOWN for the earlier ones', async () => {
    const db = dbName('rp_tx_export')
    await syncRecording(db, SEG2)
    const api = await startApi(db)
    try {
      const old = all.find((t) => t.height < 919) as RawTx
      const newer = all.find((t) => t.height >= 919) as RawTx
      expect(expectOk(await get(api, `${TX}/${old.hash}`)).status).toBe('UNKNOWN')
      expect(expectOk(await get(api, `${TX}/${newer.hash}`))).toMatchObject({
        status: 'EXECUTED',
        height: String(newer.height),
      })
      expect(expectOk(await get(api, '/v5/indexer/status')).history_complete).toBe(false)
    } finally {
      await api.close()
    }
  })
})

describe('L5677 a hash in more than one block', () => {
  let dir = ''
  let file = ''
  let dbApi: { url: string; wsUrl: string; close(): Promise<void> }
  const plan = { g1: '', g2: '', g3: '', g4: '', g5: '' }
  const at = { a1: 0, b1: 0, a2: 647, b2: 700, a3: 337, b3: 760, a4: 0, b4: 790, a5: 633, b5: 800, b5ok: 820 }

  beforeAll(async () => {
    dir = mkdtempSync(path.join(tmpdir(), 'rp-tx-'))
    const lines = gunzipSync(readFileSync(SEG1)).toString('utf8').split('\n')
    const rows = lines.slice(1).map((l) => (l ? JSON.parse(l) : null))
    const rowOf = (h: number) => rows.find((r) => r && Number(r.height) === h)
    const b64Of = (h: number, hash: string): string => {
      const r = rowOf(h)
      const b = (r.block.block.data.txs as string[]).find((x) => hashOf(x) === hash)
      if (!b) throw new Error('tx not found')
      return b
    }
    const failed = (h: number): RawTx => all.find((t) => t.height === h) as RawTx
    // two bank-only transactions: not needed by any later state
    const quiet = all.filter((t) => t.code === 0 && t.height < 300)
    const events = (t: RawTx): string[] => {
      const r = rowOf(t.height)
      return (r.block_results.txs_results[t.index].events ?? []).map((e: any) => e.type)
    }
    const simple = quiet.filter((t) =>
      events(t).every((e) => ['tx', 'message', 'coin_spent', 'coin_received', 'transfer'].includes(e))
    )
    expect(simple.length).toBeGreaterThanOrEqual(2)
    const [t1, t4] = simple
    plan.g1 = t1.hash
    plan.g4 = t4.hash
    plan.g2 = failed(647).hash
    plan.g3 = failed(337).hash
    plan.g5 = failed(633).hash
    at.a1 = t1.height
    at.a4 = t4.height
    at.b1 = 710
    const seqMismatch = { code: 32, codespace: 'sdk', log: 'account sequence mismatch, expected 9, got 8', events: [] }
    const add = (h: number, b64: string, result: any) => {
      const r = rowOf(h)
      r.block.block.data.txs = [...(r.block.block.data.txs ?? []), b64]
      r.block_results.txs_results = [
        ...(r.block_results.txs_results ?? []),
        { ...result, data: null, gas_wanted: '0', gas_used: '0' },
      ]
    }
    // the original of the fourth group is itself a sequence mismatch
    {
      const r = rowOf(t4.height)
      r.block_results.txs_results[t4.index] = { ...r.block_results.txs_results[t4.index], ...seqMismatch }
    }
    add(at.b1, b64Of(t1.height, t1.hash), seqMismatch)
    add(at.b2, b64Of(647, plan.g2), seqMismatch)
    add(at.b3, b64Of(337, plan.g3), { code: 5, codespace: 'sdk', log: 'insufficient funds', events: [] })
    add(at.b4, b64Of(t4.height, t4.hash), seqMismatch)
    add(at.b5, b64Of(633, plan.g5), seqMismatch)
    add(at.b5ok, b64Of(633, plan.g5), { code: 0, codespace: '', log: '', events: [] })
    file = path.join(dir, 'dups.jsonl.gz')
    writeFileSync(file, gzipSync([lines[0], ...rows.map((r) => (r ? JSON.stringify(r) : ''))].join('\n')))
    const db = dbName('rp_tx_dups')
    await syncRecording(db, file)
    await syncRecording(db, SEG2)
    dbApi = await startApi(db)
  }, 900_000)

  afterAll(async () => {
    await dbApi?.close()
    rmSync(dir, { recursive: true, force: true })
  })

  const q = async (hash: string, h?: number) =>
    expectOk(await get(dbApi, `${TX}/${hash}`, h === undefined ? {} : { 'At-Block-Height': String(h) }))

  it('the occurrence with result code 0 wins over a later sequence mismatch', async () => {
    for (const h of [at.b1, 961])
      expect(await q(plan.g1, h)).toMatchObject({ status: 'EXECUTED', height: String(at.a1), code: 0 })
  })

  it('a failure keeps its place over a later sequence mismatch (sdk, 32)', async () => {
    expect(await q(plan.g2)).toMatchObject({ status: 'FAILED', height: '647', code: 1104, codespace: 'vs' })
  })

  it('a later failure that is not a sequence mismatch replaces the earlier one, from its block on', async () => {
    expect(await q(plan.g3, at.b3 - 1)).toMatchObject({ status: 'FAILED', height: '337', code: 1121, codespace: 'de' })
    expect(await q(plan.g3, at.b3)).toMatchObject({
      status: 'FAILED',
      height: String(at.b3),
      code: 5,
      codespace: 'sdk',
    })
    expect(await q(plan.g3)).toMatchObject({ height: String(at.b3), code: 5 })
  })

  it('when every occurrence is a sequence mismatch, the last one is reported', async () => {
    expect(await q(plan.g4, at.b4 - 1)).toMatchObject({
      status: 'FAILED',
      height: String(at.a4),
      code: 32,
      codespace: 'sdk',
    })
    expect(await q(plan.g4)).toMatchObject({ status: 'FAILED', height: String(at.b4), code: 32, codespace: 'sdk' })
  })

  it('a success after failures and mismatches wins, from its block on; before it the real failure shows', async () => {
    expect(await q(plan.g5, at.b5ok - 1)).toMatchObject({ status: 'FAILED', height: '633', code: 1121 })
    expect(await q(plan.g5, at.b5ok)).toMatchObject({ status: 'EXECUTED', height: String(at.b5ok), code: 0 })
    expect(await q(plan.g5)).toMatchObject({ status: 'EXECUTED', height: String(at.b5ok) })
  })

  it('the oracle of the rule agrees with every case', () => {
    const t = (height: number, code: number, codespace = ''): RawTx => ({
      height,
      index: 0,
      time: '',
      hash: 'H',
      code,
      codespace,
      log: '',
      execs: [],
    })
    expect(resolve([t(1, 0), t(2, 32, 'sdk')], 'H', 9)?.height).toBe(1)
    expect(resolve([t(1, 7, 'x'), t(2, 32, 'sdk')], 'H', 9)?.height).toBe(1)
    expect(resolve([t(1, 7, 'x'), t(2, 5, 'sdk'), t(3, 32, 'sdk')], 'H', 9)?.height).toBe(2)
    expect(resolve([t(1, 32, 'sdk'), t(2, 32, 'sdk')], 'H', 9)?.height).toBe(2)
    expect(resolve([t(1, 32, 'sdk'), t(2, 32, 'sdk')], 'H', 1)?.height).toBe(1)
  })
})

describe('L5675 a failed transaction keeps only the items of the x/feegrant events of its fee deduction', () => {
  const failed = all.find((x) => x.height === 337) as RawTx
  let seeds: Seeds

  beforeAll(() => {
    seeds = new Seeds(sqlOf(fx.db), 961)
  })
  afterAll(async () => {
    await seeds.db.destroy()
  })
  afterEach(async () => {
    await seeds.reset()
  })

  const item = (id: number, over: Record<string, unknown>) => ({
    id: String(id),
    height: '337',
    time_ns: '1',
    origin: 'TX',
    tx_hash: failed.hash,
    entity_type: 'FEE_GRANT',
    entity_key: '99',
    attributes: JSON.stringify({}),
    changes: JSON.stringify({}),
    previous: JSON.stringify({}),
    ...over,
  })
  const put = (rows: Record<string, unknown>[]) =>
    Promise.all(rows.map((r) => seeds.insert('activity_items', r, ['id'])))
  const activity = async (h?: number) => (expectOk(await getAt(fx, `${TX}/${failed.hash}`, h)) as any).activity

  it('the fee-deduction items are kept, those of a message and of other entities are not', async () => {
    const base = 9_000_000
    await put([
      item(base + 1, { event_module: 'feegrant', event_type: 'revoke_feegrant', entity_key: '98' }),
      item(base + 2, {
        msg: 'MsgGrantDelegateAuthorization',
        msg_index: 0,
        event_module: 'de',
        event_type: 'grant_fee_allowance',
      }),
      item(base + 3, {
        entity_type: 'DELEGATE_AUTHORIZATION',
        event_module: 'de',
        event_type: 'grant_delegate_authorization',
      }),
      item(base + 4, { event_module: 'feegrant', event_type: 'set_feegrant', entity_key: '99' }),
    ])
    await fresh(fx)
    const body = expectOk(await getAt(fx, `${TX}/${failed.hash}`))
    expect(body.status).toBe('FAILED')
    expect(body.activity.map((i: any) => i.id)).toEqual([String(base + 1), String(base + 4)])
    expect(body.activity.every((i: any) => i.entity_type === 'FEE_GRANT' && i.msg === null)).toBe(true)
    expect(body.activity[0]).toMatchObject({
      event: { module: 'feegrant', type: 'revoke_feegrant' },
      tx_hash: failed.hash,
    })
  })

  it('the items are those List Changes returns for them, in id order', async () => {
    const base = 9_100_000
    await put([
      item(base + 2, { event_module: 'feegrant', event_type: 'set_feegrant' }),
      item(base + 1, { event_module: 'feegrant', event_type: 'revoke_feegrant' }),
    ])
    await fresh(fx)
    const listed = expectOk(await getAt(fx, '/v5/indexer/changes?limit=1024', 337)).activity.filter(
      (i: any) => i.tx_hash === failed.hash
    )
    expect(listed.length).toBe(2)
    expect(await activity()).toEqual(listed)
  })

  it('the same items of a transaction that executed are all kept', async () => {
    const executed = all.find((x) => x.code === 0 && x.height === 337) ?? (all.find((x) => x.code === 0) as RawTx)
    const base = 9_200_000
    await put([
      item(base + 1, {
        tx_hash: executed.hash,
        height: String(executed.height),
        msg: 'MsgX',
        msg_index: 0,
        event_module: 'de',
        event_type: 'grant_fee_allowance',
      }),
    ])
    await fresh(fx)
    const body = expectOk(await getAt(fx, `${TX}/${executed.hash}`))
    expect(body.activity.map((i: any) => i.id)).toContain(String(base + 1))
  })
})
