import { execFile } from 'node:child_process'
import { type NotFound, ProxyClient } from '../../src/core/proxy/client'
import { NodeStatusClient } from '../../src/core/proxy/node_status'
import type { Transport } from '../../src/core/proxy/transport'

// IDX5_LIVE_CHAIN=<name> reaches the node's REST gateway through `docker exec idx5-chain-<name> curl`, no published ports
const chain = process.env.IDX5_LIVE_CHAIN
const BASE = 'http://localhost:1317'

const dockerTransport: Transport = (url, init) =>
  new Promise((resolve, reject) => {
    const args = ['exec', `idx5-chain-${chain}`, 'curl', '-s', '-w', '\n%{http_code}']
    for (const [k, v] of Object.entries(init.headers)) args.push('-H', `${k}: ${v}`)
    args.push(url)
    execFile('docker', args, { maxBuffer: 64 * 1024 * 1024, signal: init.signal }, (err, stdout) => {
      if (err) return reject(err)
      const i = stdout.lastIndexOf('\n')
      resolve({ status: Number(stdout.slice(i + 1)), body: stdout.slice(0, i) })
    })
  })

const live = chain ? it : it.skip

const isNotFound = (v: unknown): v is NotFound => (v as NotFound | null)?.notFound === true

jest.setTimeout(120000)

describe('live ProxyClient', () => {
  let tip = 0
  let client: ProxyClient
  let status: NodeStatusClient

  beforeAll(async () => {
    if (!chain) return
    status = new NodeStatusClient(BASE, { transport: dockerTransport, timeoutMs: 5000 })
    tip = (await status.nodeLatestHeight()) ?? 0
    client = new ProxyClient({
      segmentFor: () => ({ chainId: 'live', initialHeight: 1 }),
      urls: { live: BASE },
      processedHeight: () => tip + 1,
      transport: dockerTransport,
      timeoutMs: 5000,
    })
  })

  live('reads node info and the latest height', async () => {
    expect(tip).toBeGreaterThan(0)
    const info = await status.nodeInfo()
    expect(info?.chain_id).toMatch(/^vna-/)
    expect(info?.cosmos_sdk_version).toMatch(/^v0\./)
    expect(typeof info?.app_name).toBe('string')
    expect(typeof info?.node_version).toBe('string')
  })

  live('earliestProxyHeight is the initial height on an archive node', async () => {
    expect(await client.earliestProxyHeight(1)).toBe(1)
  })

  live('a height above the tip gives null', async () => {
    expect(await client.get('/td/v1/params', tip + 1000)).toBeNull()
    expect(await client.get('/td/v1/params', tip)).not.toBeNull()
  })

  live('vs budget differs between the height it was created and the tip', async () => {
    type Vs = { budget: { spend_limit: Array<{ amount: string }>; remaining_spend: Array<{ amount: string }> } | null }
    let id = 0
    for (let i = 1; i <= 400 && !id; i++) {
      const v = await client.get<Vs>(`/vs/v1/get?id=${i}`, tip)
      if (v?.budget && v.budget.remaining_spend[0]?.amount !== v.budget.spend_limit[0]?.amount) id = i
    }
    expect(id).toBeGreaterThan(0)
    const route = `/vs/v1/get?id=${id}`
    let lo = 1
    let hi = tip
    while (lo < hi) {
      const mid = Math.floor((lo + hi) / 2)
      if (isNotFound(await client.getOrNotFound(route, mid))) lo = mid + 1
      else hi = mid
    }
    const first = await client.get<Vs>(route, lo)
    const last = await client.get<Vs>(route, tip)
    expect(first?.budget?.remaining_spend[0]?.amount).toBeDefined()
    expect(first?.budget?.remaining_spend[0]?.amount).not.toBe(last?.budget?.remaining_spend[0]?.amount)
    // past heights are cached after the first read
    expect(await client.get(route, lo)).toEqual(first)
  })

  live('de authorization: existing, and the node answer for a missing one', async () => {
    type List = { delegate_authorizations: Array<{ corporation_id: string; delegate: string }> }
    let found: { corporation_id: string; delegate: string } | undefined
    for (let c = 1; c <= 80 && !found; c++) {
      const l = await client.get<List>(`/de/v1/authz/list?corporation_id=${c}`, tip)
      found = l?.delegate_authorizations[0]
    }
    expect(found).toBeDefined()
    const { corporation_id, delegate } = found as { corporation_id: string; delegate: string }
    const ok = await client.get<{ delegate_authorization: { delegate: string } }>(
      `/de/v1/authz/get?corporation_id=${corporation_id}&delegate=${delegate}`,
      tip
    )
    expect(ok?.delegate_authorization.delegate).toBe(delegate)
    const missing = await client.getOrNotFound(`/de/v1/authz/get?corporation_id=999999&delegate=${delegate}`, tip)
    expect(isNotFound(missing)).toBe(true)
    expect((missing as NotFound).message).toMatch(/not found/)
    expect(await client.get(`/de/v1/authz/get?corporation_id=999999&delegate=${delegate}`, tip)).toBeNull()
  })

  live('sponsorship get answers NotFound for a missing pair', async () => {
    const missing = await client.getOrNotFound(
      '/de/v1/sponsorship/get?sponsor_corporation_id=999998&sponsored_corporation_id=999999',
      tip
    )
    expect(isNotFound(missing)).toBe(true)
  })

  live('feegrant allowance for a missing grant gives null and does not trip the breaker', async () => {
    const a = 'verana1w8nvflquavxu9aeylcqgu2hkfe6tgpk3xndfst'
    for (let i = 0; i < 8; i++) expect(await client.get(`/cosmos/feegrant/v1beta1/allowance/${a}/${a}`, tip)).toBeNull()
    expect(await client.get('/td/v1/params', tip)).not.toBeNull()
  })

  live('beneficiaries: an entry list, and NotFound for a missing accreditation', async () => {
    type Acc = { accreditation: { id: string; schema_id: string; role: string } | null }
    let issuer: { id: string; schema_id: string } | undefined
    for (let i = 1; i <= 200 && !issuer; i++) {
      const a = await client.get<Acc>(`/ac/v1/get?id=${i}`, tip)
      if (a?.accreditation?.role === 'ISSUER') issuer = a.accreditation
    }
    expect(issuer).toBeDefined()
    const list = await client.getOrNotFound<{ accreditations: unknown[] }>(
      `/ac/v1/beneficiaries?schema_id=${issuer?.schema_id}&issuer_accreditation_id=${issuer?.id}`,
      tip
    )
    expect(Array.isArray((list as { accreditations: unknown[] }).accreditations)).toBe(true)
    const missing = await client.getOrNotFound(
      `/ac/v1/beneficiaries?schema_id=${issuer?.schema_id}&issuer_accreditation_id=999999`,
      tip
    )
    expect(isNotFound(missing)).toBe(true)
  })

  live('council', async () => {
    const c = await client.get<{ group_id: string; members: string[] }>('/poa/v1/council', tip)
    expect(c?.members.length).toBeGreaterThan(0)
  })
})
