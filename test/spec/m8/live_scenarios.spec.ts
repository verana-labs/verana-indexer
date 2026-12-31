// IDX-VT-FETCH scenarios that need the did:web test server and a live chain. They run only when IDX5_M8_TESTSERVER names the admin API
// of the test server; the rest of the environment names what they drive:
//   IDX5_M8_API       the indexer API of the live run
//   IDX5_M8_CHAIN     the chain container, where the kit scenario library (/opt/rts) is installed
//   IDX5_M8_APP       the applier container of the indexer
//   IDX5_M8_DB, IDX5_M8_CATCHUP_DB  the database of the indexer and that of a second indexer that caught up from block 1 over the whole run (optional)
import { execFileSync } from 'node:child_process'
import type { Knex } from 'knex'
import knexFactory from 'knex'
import { getConfigForEnv } from '../../../src/knexfile'
import { LIVE_KIT } from './_contract'

jest.setTimeout(240_000)

const live = LIVE_KIT ? it : it.skip
const TS = process.env.IDX5_M8_TESTSERVER ?? ''
const API = process.env.IDX5_M8_API ?? ''
const CHAIN = process.env.IDX5_M8_CHAIN ?? ''
const APP = process.env.IDX5_M8_APP ?? ''
const CATCHUP_DB = process.env.IDX5_M8_CATCHUP_DB ?? ''
const RUN = `${Date.now()}`.slice(-9)
let seq = 0
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
const fresh = (p: string): string => `${p}${RUN}${++seq}`

interface Row {
  host: string
  path: string
  seq: number
  time: string
  status: number | null
}
// an idle connection of the port forward may be closed by its other side: the call is made again
async function again<T>(call: () => Promise<T>): Promise<T> {
  for (let i = 0; ; i++)
    try {
      return await call()
    } catch (e) {
      if (i >= 3) throw e
      await sleep(300)
    }
}
const admin = async (method: string, path: string, body?: unknown): Promise<any> =>
  again(async () => {
    const r = await fetch(TS + path, {
      method,
      headers: body === undefined ? {} : { 'content-type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
    })
    return r.json()
  })
const requests = async (host?: string): Promise<Row[]> =>
  (await admin('GET', `/admin/requests${host ? `?host=${host}` : ''}`)).requests as Row[]

// a snippet of the kit scenario library, run in the chain container
function kit(snippet: string): string {
  return execFileSync(
    'docker',
    ['exec', '-w', '/work', CHAIN, 'bash', '-c', `SCN=live; . /opt/rts/m8-lib.sh; ${snippet}`],
    {
      encoding: 'utf8',
      timeout: 200_000,
    }
  )
}
const printed = (out: string, key: string): string => {
  const m = new RegExp(`^${key}=(.*)$`, 'm').exec(out)
  if (!m) throw new Error(`no ${key} in ${out.slice(-400)}`)
  return m[1] as string
}
const sh = (cmd: string, ...args: string[]): string => execFileSync(cmd, args, { encoding: 'utf8', timeout: 120_000 })

const resolve = async (did: string, extra: object = {}, height?: string, api = API): Promise<any> =>
  again(async () => {
    const r = await fetch(`${api}/v5/verifiable-trust/resolve`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...(height ? { 'At-Block-Height': height } : {}) },
      body: JSON.stringify({ did, ...extra }),
    })
    return r.json()
  })
const processed = async (api = API): Promise<number> =>
  Number(((await again(async () => (await fetch(`${api}/v5/indexer/status`)).json())) as any).last_processed_height)
async function waitProcessed(height: number, api = API): Promise<void> {
  for (let i = 0; i < 600; i++) {
    if ((await processed(api).catch(() => 0)) >= height) return
    await sleep(500)
  }
  throw new Error(`the indexer did not reach block ${height}`)
}

// a trusted party of the controller corporation W1, with a Service and an Organization credential; prints DID, VS and the trigger height
function party(prefix: string): { did: string; vs: string; host: string } {
  const out = kit(
    `m8_party ${prefix} W1 ${prefix.toLowerCase()} >/dev/null; ` +
      `m8_self ${prefix} - service vpr-schemas-service-vtc-vp '{"claims":{"name":"live ${prefix}"}}' >/dev/null; ` +
      `m8_self ${prefix} - org vpr-schemas-org-vtc-vp '{"claims":{"legalName":"Live ${prefix} Ltd"},"validUntil":"2099-01-01T00:00:00Z"}' >/dev/null; ` +
      `m8_trigger ${prefix} "$(state_get ${prefix}_VS)" >/dev/null; m8_wait >/dev/null; ` +
      `echo DID=$(state_get ${prefix}_SVC_DID); echo VS=$(state_get ${prefix}_VS); echo HOST=$(state_get RTHOST_${prefix.toLowerCase()})`
  )
  return { did: printed(out, 'DID'), vs: printed(out, 'VS'), host: printed(out, 'HOST') }
}
// triggers the entry and waits for the block; returns its height
const trigger = (prefix: string, vs: string): number =>
  Number(printed(kit(`m8_trigger ${prefix} ${vs} >/dev/null; m8_wait >/dev/null; echo H=$LAST_HEIGHT`), 'H'))
const mode = (host: string, name: string, params: object = {}, path = '*') =>
  admin('POST', '/admin/mode', { host, path, mode: name, ...params })

describe('fetching (spec FETCH-1..8)', () => {
  live(
    'a TriggerResolver event fetches the DID Document and each credential once, and persists the evaluation',
    async () => {
      const p = fresh('LA')
      const a = party(p)
      await admin('DELETE', '/admin/requests')
      const h = trigger(p, a.vs)
      const rows = await requests(a.host)
      expect(rows.filter((r) => r.path.endsWith('/.well-known/did.json'))).toHaveLength(1)
      for (const frag of ['service', 'org'])
        expect(rows.filter((r) => r.path.endsWith(`/vp/vpr-schemas-${frag}-vtc-vp.json`))).toHaveLength(1)
      const now = await resolve(a.did, { evidence: true, presentations: true })
      expect(now.trusted).toBe(true)
      expect(now.evidence.didDocumentFetchedAtBlock).toBe(String(h))
      expect(now.presentations.map((x: any) => x.fetched)).toEqual([true, true])
      // persisted: the answer at the block equals the answer after later blocks
      kit(`m8_trigger ${p} ${a.vs} >/dev/null`)
      const at = await resolve(a.did, { evidence: true }, String(h))
      expect(at.evidence.didDocumentFetchedAtBlock).toBe(String(h))
      expect(at.trusted).toBe(true)
    }
  )

  live(
    'a DID Document that is not valid JSON, too large, slow or redirected off-host gives the failure of check 1 and keeps the last good evaluation',
    async () => {
      const p = fresh('LB')
      const a = party(p)
      const cases: [string, object, string][] = [
        ['garbage', {}, 'UNREACHABLE'],
        ['toolarge', {}, 'TOO_LARGE'],
        ['delay', { delayMs: 12000 }, 'TIMEOUT'],
        ['private-redirect', {}, 'ADDRESS_NOT_ALLOWED'],
        ['redirect', { hops: 4 }, 'TOO_MANY_REDIRECTS'],
      ]
      for (const [name, params, code] of cases) {
        await mode(a.host, name, params)
        trigger(p, a.vs)
        const r = await resolve(a.did, { evidence: true })
        expect(r.evidence.didDocumentError).toBe(code)
        expect(r.evidence.didDocumentFetchedAtBlock).not.toBeNull()
        expect(r.trusted).toBe(true)
        await mode(a.host, 'ok')
        trigger(p, a.vs)
        expect((await resolve(a.did, { evidence: true })).evidence.didDocumentError).toBeNull()
      }
      // an entry with no earlier copy: the DID Document counts as not fetched
      const q = fresh('LC')
      const out = kit(`rt_did ${q.toLowerCase()} >/dev/null; echo DID=$RT_DID; echo HOST=$RT_HOST`)
      const did = printed(out, 'DID')
      await mode(printed(out, 'HOST'), 'garbage')
      kit(`use_corp CA; one "register ${q}" "$(msg_register "$POLICY" "${did}")" >/dev/null; m8_wait >/dev/null`)
      const first = await resolve(did, { evidence: true })
      expect(first.trusted).toBe(false)
      expect(first.failure).toEqual({ rule: 'VS-REQ-1', code: 'DID_DOCUMENT_NOT_FETCHED' })
      expect(first.evidence.didDocumentError).toBe('UNREACHABLE')
    }
  )

  live(
    'only did:web and did:webvh are fetched; a did:example identifier gives DID_METHOD_NOT_ALLOWED without a request',
    async () => {
      const did = `did:example:${fresh('live')}`
      await admin('DELETE', '/admin/requests')
      kit(`use_corp CA; one "register example" "$(msg_register "$POLICY" "${did}")" >/dev/null; m8_wait >/dev/null`)
      const r = await resolve(did)
      expect(r.trusted).toBe(false)
      expect(r.failure).toEqual({ rule: 'VS-REQ-1', code: 'DID_METHOD_NOT_ALLOWED' })
      expect(await requests()).toEqual([])
    }
  )

  live(
    'a fetch failure of a credential gives the failure of its check and does not drop the DID evaluation',
    async () => {
      const p = fresh('LD')
      const a = party(p)
      // a Linked VP that fails to be fetched: the earlier copy stays in force once, then it is dropped
      const vp = '/vp/vpr-schemas-service-vtc-vp.json'
      await mode(a.host, 'status', { code: 500 }, vp)
      trigger(p, a.vs)
      let r = await resolve(a.did, { evidence: true, presentations: true })
      const service = r.presentations.find((x: any) => x.endpoint.endsWith(vp))
      expect(service).toMatchObject({ fetched: true, error: 'UNREACHABLE' })
      expect(r.trusted).toBe(true)
      trigger(p, a.vs)
      r = await resolve(a.did, { evidence: true, presentations: true })
      expect(r.presentations.find((x: any) => x.endpoint.endsWith(vp))).toMatchObject({
        fetched: false,
        error: 'UNREACHABLE',
      })
      expect(r.failure).toEqual({ rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_MISSING' })
      expect(r.evidence.didDocumentError).toBeNull()
      expect(r.evidence.didDocumentFetchedAtBlock).not.toBeNull()
      await mode(a.host, 'ok', {}, vp)
      trigger(p, a.vs)
      expect((await resolve(a.did)).trusted).toBe(true)
      // a credential whose VTJSC is not served fails check 3 and the DID evaluation stays
      const out = kit(
        `use_corp ${p}; rt_vtc "${a.did}" "${a.did}" "https://$(state_get W1_DID | sed 's/did:web://')/vtjsc/missing-${p}.json" '{"claims":{"name":"x"}}' >/dev/null; ` +
          `rt_anchor "anchor" "$(state_get ${p}_KEY)" "$POLICY" "$(state_get W1_S_service)" "$(state_get ${p}_VS)" - - >/dev/null; ` +
          `rt_present "${a.did}" vpr-schemas-extra-vtc-vp "$RT_CRED" >/dev/null; m8_trigger ${p} ${a.vs} >/dev/null; m8_wait >/dev/null; echo C=$RT_CRED`
      )
      const c = (await resolve(a.did)).credentials.find((x: any) => x.id === printed(out, 'C'))
      expect(c).toMatchObject({ trusted: false, failure: { code: 'SCHEMA_NOT_RESOLVED' } })
    }
  )

  const keyed = (did: string, op: 'removeKey' | 'addKey') =>
    admin(
      'POST',
      '/admin/did',
      op === 'removeKey' ? { did, removeKey: 'key-1' } : { did, addKey: did, fragment: 'key-1' }
    )

  live('a removed verification key makes the proof fail at the next re-evaluation only', async () => {
    const p = fresh('LE')
    const a = party(p)
    const out = kit(
      `m8_entry ${p} ${fresh('lh')} >/dev/null; HD=$RT_DID; HV=$NEW_VS; m8_issue ${p} "$HD" "$(state_get W1_S_xopen)" "$(state_get W1_U_xopen)" vpr-schemas-k1-vtc-vp '{"claims":{"case":"key"}}' - 1 >/dev/null; ` +
        `m8_trigger ${p} "$HV" >/dev/null; m8_wait >/dev/null; echo H=$HD; echo HV=$HV; echo C=$RT_CRED`
    )
    const holder = printed(out, 'H')
    const cred = (did = holder, height?: string) =>
      resolve(did, {}, height).then((r: any) => r.credentials.find((x: any) => x.id === printed(out, 'C')))
    expect(await cred()).toMatchObject({ trusted: true })
    await keyed(a.did, 'removeKey')
    trigger(p, a.vs)
    expect(await cred()).toMatchObject({ trusted: false, failure: { code: 'SIGNATURE_INVALID' } })
    await keyed(a.did, 'addKey')
    trigger(p, a.vs)
    expect(await cred()).toMatchObject({ trusted: true })
  })

  live('a restored issuer key helps a holder only after the holder re-evaluates', async () => {
    const p = fresh('LF')
    const a = party(p)
    const out = kit(
      `m8_entry ${p} ${fresh('lh')} >/dev/null; HD=$RT_DID; HV=$NEW_VS; m8_issue ${p} "$HD" "$(state_get W1_S_xopen)" "$(state_get W1_U_xopen)" vpr-schemas-k1-vtc-vp '{"claims":{"case":"key"}}' - 1 >/dev/null; ` +
        `m8_trigger ${p} "$HV" >/dev/null; m8_wait >/dev/null; echo H=$HD; echo HV=$HV; echo C=$RT_CRED`
    )
    const holder = printed(out, 'H')
    const cred = () => resolve(holder).then((r: any) => r.credentials.find((x: any) => x.id === printed(out, 'C')))
    await keyed(a.did, 'removeKey')
    trigger(p, a.vs)
    kit(`m8_trigger ${p} ${printed(out, 'HV')} >/dev/null; m8_wait >/dev/null`)
    expect(await cred()).toMatchObject({ trusted: false, failure: { code: 'SIGNATURE_INVALID' } })
    await keyed(a.did, 'addKey')
    trigger(p, a.vs)
    expect(await cred()).toMatchObject({ trusted: false, failure: { code: 'SIGNATURE_INVALID' } })
    trigger(p, printed(out, 'HV'))
    expect(await cred()).toMatchObject({ trusted: true })
  })

  const caughtUp = CATCHUP_DB ? live : it.skip
  caughtUp('the tip fetches, replay and catch-up do not', async () => {
    // a second indexer caught up from block 1 over the whole run: one bootstrap fetch per DID at the tip, none for the old triggers
    const base = getConfigForEnv('test') as { connection: object }
    const open = (database: string) =>
      knexFactory({ ...base, connection: { ...base.connection, database } } as Knex.Config)
    const caught = open(CATCHUP_DB)
    const main = open(process.env.IDX5_M8_DB ?? '')
    try {
      const rows = (await caught('did_evaluation_v').select('did', 'did_document_fetched_height')) as {
        did: string
        did_document_fetched_height: string | null
      }[]
      const state = await caught('indexer_state').first('material_from_height', 'processed_height')
      expect(Number(state.processed_height)).toBeGreaterThan(1000)
      expect(new Set(rows.map((r) => r.did)).size).toBe(rows.length)
      for (const r of rows)
        if (r.did_document_fetched_height !== null)
          expect(Number(r.did_document_fetched_height)).toBeGreaterThanOrEqual(Number(state.material_from_height))
      const live = (await main('did_evaluation_v').count('* as n').first()) as { n: string }
      expect(Number(live.n)).toBeGreaterThan(rows.length)
    } finally {
      await caught.destroy()
      await main.destroy()
    }
  })

  live('a restart carries the persisted evaluations over and fetches nothing at start', async () => {
    const dids: string[] = []
    for (let cursor = ''; ; ) {
      const r = (await (
        await fetch(
          `${API}/v5/verifiable-trust/dids?limit=10000${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`
        )
      ).json()) as any
      dids.push(...r.dids.map((d: any) => d.did))
      if (!r.nextCursor) break
      cursor = r.nextCursor
    }
    const before = new Map<string, string>()
    const withMaterial: string[] = []
    for (const did of [...new Set(dids)]) {
      const r = await resolve(did, { evidence: true })
      before.set(did, JSON.stringify({ ...r, evaluatedAtTime: null }))
      if (r.evidence?.didDocumentFetchedAtBlock) withMaterial.push(did.replace('did:web:', ''))
    }
    const total = (await requests()).length
    const h = await processed()
    sh('docker', 'restart', APP)
    await waitProcessed(h)
    await sleep(5000)
    const after = await requests()
    const fetched = after.slice(total).filter((r) => withMaterial.includes(r.host))
    expect(fetched).toEqual([])
    for (const did of before.keys()) {
      const r = await resolve(did, { evidence: true }, String(h))
      const was = JSON.parse(before.get(did) as string)
      expect({ trusted: r.trusted, failure: r.failure }).toEqual({ trusted: was.trusted, failure: was.failure })
    }
  })

  live(
    'kill -9 between the block commit and the fetch loses no trigger: the pair is fetched after the restart',
    async () => {
      const p = fresh('LK')
      const a = party(p)
      await mode(a.host, 'hang')
      const before = (await requests(a.host)).length
      const out = kit(`m8_trigger ${p} ${a.vs} >/dev/null; echo H=$LAST_HEIGHT`)
      const h = Number(printed(out, 'H'))
      for (let i = 0; i < 60 && (await requests(a.host)).length === before; i++) await sleep(500)
      expect((await requests(a.host)).length).toBeGreaterThan(before)
      expect(await processed()).toBeLessThan(h)
      sh('docker', 'kill', '--signal', 'KILL', APP)
      await mode(a.host, 'ok')
      sh('docker', 'start', APP)
      await waitProcessed(h)
      const r = await resolve(a.did, { evidence: true }, String(h))
      expect(r.evidence.didDocumentFetchedAtBlock).toBe(String(h))
      expect(r.evidence.didDocumentError).toBeNull()
      expect(r.trusted).toBe(true)
    }
  )

  live('a Resolve at a past block equals the answer served then, after a later evaluation', async () => {
    const p = fresh('LR')
    const a = party(p)
    trigger(p, a.vs)
    const served = await resolve(a.did, { evidence: true, presentations: true, credentialClaims: true })
    kit(`m8_trigger ${p} ${a.vs} >/dev/null; m8_wait >/dev/null`)
    const again = await resolve(
      a.did,
      { evidence: true, presentations: true, credentialClaims: true },
      served.evaluatedAtBlock
    )
    expect(again).toEqual(served)
  })

  live('the slots of one host hold under many DIDs on it, and a slow answer gives its slot to the next', async () => {
    const host = kit(`rt_host ${fresh('lh').toLowerCase()} >/dev/null; echo HOST=$RT_HOST`)
    const h = printed(host, 'HOST')
    const n = 40
    const dids = Array.from({ length: n }, (_, i) => `did:web:${h}:u:${fresh('d')}${i}`)
    for (const did of dids) await admin('POST', '/admin/did', { did, seed: did })
    await mode(h, 'delay', { delayMs: 700 })
    await admin('DELETE', '/admin/requests')
    const msgs = dids.map((d) => `"$(msg_register "$POLICY" "${d}")"`).join(' ')
    const out = kit(`use_corp CA; one "register many" ${msgs} >/dev/null; m8_wait >/dev/null; echo H=$LAST_HEIGHT`)
    expect(Number(printed(out, 'H'))).toBeGreaterThan(0)
    const rows = (await requests(h)).filter((r) => r.path.endsWith('did.json'))
    expect(rows.length).toBe(n)
    // started within 200 ms of one another: the most that held a slot together
    const t = rows.map((r) => Date.parse(r.time)).sort((x, y) => x - y)
    let most = 0
    for (let i = 0; i < t.length; i++)
      most = Math.max(most, t.filter((x) => (t[i] as number) <= x && x < (t[i] as number) + 200).length)
    expect(most).toBeLessThanOrEqual(16)
    for (const did of dids)
      expect((await resolve(did, { evidence: true })).evidence.didDocumentFetchedAtBlock).not.toBeNull()
    await mode(h, 'ok')
  })

  live(
    'a Linked Verifiable Presentation and each VTJSC are verified with the proof suites of VT-SIG-2 only',
    async () => {
      // eddsa-jcs-2022 on an Ed25519 key: a trusted service
      const q = fresh('LQ')
      const listed = party(q)
      const good = await resolve(listed.did, { presentations: true })
      expect(good.trusted).toBe(true)
      expect(good.presentations.map((x: any) => x.signatureValid)).toEqual([true, true])
      // ecdsa-jcs-2019 on a P-256 key is no suite of VT-SIG-2: the Linked VPs are not signed
      const label = fresh('lp').toLowerCase()
      const host = printed(kit(`rt_host ${label} >/dev/null; echo HOST=$RT_HOST`), 'HOST')
      const created = await admin('POST', '/admin/did', { did: `did:web:${host}`, keyType: 'p256' })
      expect(created.document.verificationMethod[0].publicKeyMultibase).toMatch(/^zDn/)
      const p = fresh('LP')
      kit(`m8_party ${p} W1 ${label} >/dev/null`)
      kit(
        `m8_self ${p} - service vpr-schemas-service-vtc-vp '{"claims":{"name":"p256"}}' >/dev/null; ` +
          `m8_self ${p} - org vpr-schemas-org-vtc-vp '{"claims":{"legalName":"P256 Ltd"},"validUntil":"2099-01-01T00:00:00Z"}' >/dev/null; m8_trigger ${p} "$(state_get ${p}_VS)" >/dev/null; m8_wait >/dev/null`
      )
      const did = `did:web:${host}`
      const r = await resolve(did, { presentations: true })
      expect(r.trusted).toBe(false)
      expect(r.failure).toEqual({ rule: 'VS-REQ-2', code: 'SERVICE_CREDENTIAL_MISSING' })
      expect(r.presentations.map((x: any) => x.signatureValid)).toEqual([false, false])
      expect(r.credentials).toEqual([])
      // a suite the indexer does not verify fails the check it belongs to
      const out = kit(
        `m8_entry ${q} ${fresh('lh')} >/dev/null; HD=$RT_DID; HV=$NEW_VS; m8_issue ${q} "$HD" "$(state_get W1_S_xopen)" "$(state_get W1_U_xopen)" vpr-schemas-rdfc-vtc-vp '{"claims":{"case":"rdfc"},"cryptosuite":"eddsa-rdfc-2022"}' - 1 >/dev/null; ` +
          `m8_trigger ${q} "$HV" >/dev/null; m8_wait >/dev/null; echo H=$HD; echo C=$RT_CRED`
      )
      const c = (await resolve(printed(out, 'H'))).credentials.find((x: any) => x.id === printed(out, 'C'))
      expect(c).toMatchObject({ trusted: false, failure: { code: 'SIGNATURE_INVALID' } })
    }
  )

  live('a fetch that answers after the deadline is dropped and the next trigger retries', async () => {
    const p = fresh('LT')
    const label = fresh('lt').toLowerCase()
    const out = kit(`rt_did ${label} >/dev/null; echo DID=$RT_DID; echo HOST=$RT_HOST`)
    const did = printed(out, 'DID')
    const host = printed(out, 'HOST')
    await mode(host, 'delay', { delayMs: 12000 })
    const reg = kit(
      `use_corp CA; one "register ${p}" "$(msg_register "$POLICY" "${did}")" >/dev/null; m8_wait >/dev/null; echo VS=$(ev register_verifiable_service vs_id)`
    )
    const first = await resolve(did, { evidence: true })
    expect(first.evidence.didDocumentError).toBe('TIMEOUT')
    expect(first.evidence.didDocumentFetchedAtBlock).toBeNull()
    await mode(host, 'ok')
    kit(`use_corp CA; m8_trigger CA ${printed(reg, 'VS')} >/dev/null; m8_wait >/dev/null`)
    const second = await resolve(did, { evidence: true })
    expect(second.evidence.didDocumentError).toBeNull()
    expect(second.evidence.didDocumentFetchedAtBlock).not.toBeNull()
  })
})
