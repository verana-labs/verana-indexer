// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// Budgets of the list methods and of the selection over a VPR of 1,500 entries that each present credentials
import type { Api } from '../m1b/_harness'
import { startWorldApi } from './_contract'
import { CHANGES, DIDS, get, PRESENTED } from './_http'
import { BASE_HEIGHT, Chain, EVT } from './_scenario'
import { anchoring, baseline, DID, ev, mkCred, mkEvaluation, mkService, single } from './_world'

jest.setTimeout(600_000)
const N = 1500

let api: Api
let chain: Chain
beforeAll(async () => {
  const s = baseline()
  for (let i = 0; i < N; i++) {
    const id = String(100 + i)
    const did = `did:web:n${i}.test`
    const sc = mkCred({ key: `sc-n${i}`, issuer: did, subject: did, schema: '1', claims: { name: `Svc ${i}` } })
    const oc = mkCred({ key: `oc-n${i}`, issuer: did, subject: did, schema: '2', claims: { legalName: `Org ${i}` } })
    s.corporations.push({ ...s.corporations[1], id, vsId: id, policyAddress: `verana1n${i}`.padEnd(45, 'q') })
    s.services.push(mkService(id, id, did))
    s.anchorings.push(
      anchoring(sc, id, '1', 10 * i + 100, String(1000 + i)),
      anchoring(oc, id, '2', 10 * i + 101, null)
    )
    s.digests.push({ ...s.digests[0], id: String(1000 + i), digest: sc.digests?.sha384 ?? '', vsId: id })
    s.evaluations.push(mkEvaluation(did, [sc, oc]))
    s.acceptances.push({ ...s.acceptances[0], corporationId: id })
  }
  api = await startWorldApi(single(s, { head: BASE_HEIGHT + 10 }), 'rv_speed_lists')
  chain = new Chain(api, s, BASE_HEIGHT + 10)
})
afterAll(async () => {
  await api?.close()
})

const timed = async (path: string): Promise<{ ms: number; status: number }> => {
  const t = Date.now()
  const res = await get(api, path)
  return { ms: Date.now() - t, status: res.status }
}

it('List Indexed DIDs: a page of 10 costs the page, not the VPR', async () => {
  const r = await timed(`${DIDS}?limit=10`)
  expect(r.status).toBe(200)
  expect(r.ms).toBeLessThan(1500)
})

it('List Presented Credentials: a schema that few DIDs present does not scan every entry', async () => {
  const r = await timed(`${PRESENTED}?schemaIds=3&limit=100`)
  expect(r.status).toBe(200)
  expect(r.ms).toBeLessThan(3000)
})

it('List Changes with schemaIds over three blocks stays within the request budget', async () => {
  for (let k = 0; k < 3; k++) {
    await chain.step(
      (st) => {
        ev(st, DID.c).credentials[0].proof.ok = k % 2 === 1
      },
      { events: [EVT('ac', 'trigger_resolver', { vs_id: '4', vid: DID.c }, 200 + k)], fetches: [DID.c] }
    )
  }
  const r = await timed(`${CHANGES}?fromBlock=${BASE_HEIGHT + 11}&schemaIds=1&channels=trust`)
  expect(r.status).toBe(200)
  expect(r.ms).toBeLessThan(3000)
})
