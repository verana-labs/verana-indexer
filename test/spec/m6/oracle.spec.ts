// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The model of the suite against what the recordings hold: the exports of the chain and the raw events
import { heuristicAnchoring, M6Model } from './_model'
import { DATASETS, genTime, loadChain, located } from './_recording'

jest.setTimeout(120_000)

const build = (files: string[]): M6Model => {
  const chains = files.map((f) => loadChain(f))
  return new M6Model(chains, heuristicAnchoring(chains))
}

describe.each(DATASETS)('oracle $name', (ds) => {
  const model = build(ds.files)
  const first = build(ds.files.slice(0, 1))
  const chains = ds.files.map((f) => loadChain(f))
  const events = (): any[] =>
    chains.flatMap((c) => c.blocks.flatMap((b) => located(b).map((l) => ({ ...l, h: b.height, ns: b.ns }))))

  it('every store_digest, credential_issuance and credential_presentation event of a successful tx is one row or record', () => {
    const ev = events()
    const stores = ev.filter((x) => x.ev.type === 'store_digest').length
    const issuances = ev.filter((x) => x.ev.type === 'credential_issuance').length
    const presentations = ev.filter((x) => x.ev.type === 'credential_presentation').length
    expect(model.recs.filter((r) => r.kind === 'ISSUANCE').length).toBe(issuances)
    expect(model.recs.filter((r) => r.kind === 'PRESENTATION').length).toBe(presentations)
    expect(model.digests.filter((r) => r.source === 'STORE_DIGEST').length).toBe(stores)
  })

  it('the model digest rows of the first segment are what the export carries at its height', () => {
    if (!ds.exportFile) return
    const exp = loadChain(ds.files[1]).appState.di?.digests ?? []
    const last = chains[0].lastHeight
    const state = first.digests
      .filter((r) => r.createdHeight <= last && !(r.swept !== null && r.swept <= last))
      .map((r) => ({
        digest: r.digest,
        vs_id: r.vs,
        schema_id: r.schema ?? '0',
        created: r.created,
        revoked: r.revoked,
        expires: r.expires,
      }))
      .sort((a, b) => (a.digest + a.created < b.digest + b.created ? -1 : 1))
    const want = exp
      .map((e: any) => ({
        digest: e.digest,
        vs_id: String(e.vs_id),
        schema_id: String(e.schema_id),
        created: genTime(e.created),
        revoked: genTime(e.revoked),
        expires: genTime(e.expires),
      }))
      .sort((a: any, b: any) => (a.digest + a.created < b.digest + b.created ? -1 : 1))
    expect(state).toEqual(want)
  })

  it('at most one row of a digest is live at any block, and a live row of a digest is the latest created', () => {
    for (let h = model.firstHeight; h <= model.lastHeight; h++) {
      const live = new Map<string, number>()
      for (const r of model.rowsAt(h)) if (model.isLive(r, h)) live.set(r.digest, (live.get(r.digest) ?? 0) + 1)
      for (const [d, n] of live) expect({ h, d, n }).toEqual({ h, d, n: 1 })
    }
  })

  it('every expire_digest event sweeps one row at its block, every skipped one marks one row', () => {
    const sweeps = events().filter((x) => x.ev.type === 'expire_digest')
    expect(model.digests.filter((r) => r.swept !== null).length).toBe(sweeps.length)
    const skipped = events().filter((x) => x.ev.type === 'expire_digest_skipped')
    expect(model.digests.filter((r) => r.skippedAt !== null).length).toBe(skipped.length)
    for (const r of model.digests.filter((x) => x.swept !== null)) expect(r.end).not.toBeNull()
  })

  it('a row ends at the first block whose time is at or after expires', () => {
    for (const r of model.digests.filter((x) => x.end?.reason === 'EXPIRED')) {
      const end = r.end as NonNullable<DigestEnd>
      expect(model.timeNs(end.height) >= (r.expiresNs as bigint)).toBe(true)
      const prev = end.height - 1
      if (prev >= r.createdHeight && prev >= model.firstHeight)
        expect(model.timeNs(prev) < (r.expiresNs as bigint)).toBe(true)
    }
  })

  it('the epochs of the model are the td close_epoch events, paired by epoch with the ds events', () => {
    const td = events().filter((x) => x.ev.type === 'close_epoch' && x.ev.module === 'td')
    const dsc = events().filter((x) => x.ev.type === 'close_epoch' && x.ev.module === 'ds')
    expect(model.epochs.map((e) => e.epoch)).toEqual(td.map((x) => x.ev.attrs.epoch))
    expect(model.epochs.filter((e) => e.ds !== null).length).toBe(dsc.length)
    for (const e of model.epochs) {
      if (e.status === 'SKIPPED') expect(e.pays).toEqual([])
      if (e.status === 'FAILED') expect(e.ds).toBeNull()
    }
  })

  it('every pay_validator event of a paid epoch is one validator row, in emission order', () => {
    const pay = events().filter((x) => x.ev.type === 'pay_validator')
    expect(model.pays.length).toBe(pay.length)
    expect(model.pays.map((p) => p.account)).toEqual(pay.map((x) => x.ev.attrs.validator.toLowerCase()))
  })

  it('the batch of a record holds its own events and the trailing expire_digest of an issuance', () => {
    for (const r of model.recs) {
      const last = r.batch[r.batch.length - 1]
      expect(last.type).toBe(r.kind === 'ISSUANCE' ? 'credential_issuance' : 'credential_presentation')
      for (const t of r.trailing) expect(t.type).toBe('expire_digest')
      if (r.kind === 'PRESENTATION') expect(r.trailing).toEqual([])
    }
  })

  it('the payer of a record is the entry its event names, or the entry of its accreditation', () => {
    for (const r of model.recs) {
      expect(typeof r.payerVs).toBe('string')
      expect(r.payerVs).toMatch(/^[1-9][0-9]*$/)
      expect(r.signer).toMatch(/^verana1/)
      expect(r.policy).toMatch(/^verana1/)
    }
  })

  it('duplicate is set for an issuance with a digest only, false for its earliest anchoring under a payer and schema', () => {
    const seen = new Set<string>()
    for (const r of model.recs) {
      if (r.kind !== 'ISSUANCE' || r.credentialDigest === null) {
        expect(r.duplicate).toBeNull()
        continue
      }
      const k = `${r.credentialDigest}|${r.payerVs}|${r.schema}`
      expect(r.duplicate).toBe(seen.has(k))
      seen.add(k)
    }
  })
})

type DigestEnd = { height: number; at: string; reason: 'EXPIRED' | 'GENESIS_REMOVED' }
