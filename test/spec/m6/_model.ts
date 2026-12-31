// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of recordings
// The expected digests, exchange records, epoch payouts and validator payouts, built from the recordings by the
// rules of the spec. No src/ import.
import {
  type BlockR,
  type ChainR,
  type Ev,
  encodeTime,
  genTime,
  located,
  msgOfEvent,
  NS,
  parseNs,
  renderNs,
  type TxR,
  wholeSecond,
} from './_recording'

export const ANCHORING = {
  none: 'CREDENTIAL_ANCHORING_NO_DIGEST',
  digest: 'CREDENTIAL_ANCHORING_DIGEST',
  revocable: 'CREDENTIAL_ANCHORING_REVOCABLE_DIGEST',
}

export interface DigestRow {
  // creation order
  seq: number
  digest: string
  vs: string
  schema: string | null
  created: string
  expires: string | null
  expiresNs: bigint | null
  source: 'STORE_DIGEST' | 'CREDENTIAL_ISSUANCE' | 'GENESIS'
  // the attribute of store_digest; null for the other sources (L4034)
  creationFee: { denom: string; amount: string } | null
  genesis: boolean
  createdHeight: number
  // index of the exchange record that created the row
  anchorSeq: number | null
  revoked: string | null
  revokedHeight: number | null
  revokedTx: string | null
  revokedPolicy: string | null
  revokedAcc: string | null
  // end by time or by a restart; `at` is the deleted_at
  end: { height: number; at: string; reason: 'EXPIRED' | 'GENESIS_REMOVED' } | null
  // block of the expire_digest event
  swept: number | null
  // block of the expire_digest_skipped event
  skippedAt: number | null
}

export interface ExRec {
  seq: number
  kind: 'ISSUANCE' | 'PRESENTATION'
  exchange_id: string | null
  height: number
  txHash: string
  msgIndex: number
  time: string
  timeNs: bigint
  schema: string
  issuerAcc: string | null
  issuerVs: string | null
  verifierAcc: string | null
  verifierVs: string | null
  vuaAcc: string | null
  credentialDigest: string | null
  validUntil: string | null
  presentationDigest: string | null
  // entries
  payerVs: string
  issuerEntry: string | null
  verifierEntry: string | null
  vuaEntry: string | null
  // msg corporation (policy address) and signer
  policy: string
  signer: string
  anchoring: string
  storedDigest: boolean
  duplicate: boolean | null
  digestEntrySeq: number | null
  // events of the batch up to this record, then its trailing expire_digest events
  batch: Ev[]
  trailing: Ev[]
  // another message of the block updates a schema
  schemaUpdateInBlock: boolean
}

export interface DsClose {
  epoch_blocks: string
  skipped: boolean
  council_payout?: string
  foundation_payout?: string
  burned?: string
  council_payout_error?: string
  foundation_payout_error?: string
  burn_error?: string
}

export interface PayRow {
  seq: number
  epoch: string
  height: number
  time: string
  account: string
  signed_blocks: string
  member_blocks: string
  seat_delay_blocks: string
  validator_payout: string
  payout_error: string | null
}

export type PayoutStatus = 'PAID' | 'SKIPPED' | 'FAILED'

export interface EpochRow {
  epoch: string
  height: number
  closedAt: string
  tdError: string | null
  ds: DsClose | null
  pays: PayRow[]
  status: PayoutStatus
}

// An item of the types this model owns, in processing order
export interface MItem {
  origin: 'TX' | 'PROPOSAL' | 'END_BLOCK' | 'GENESIS'
  height: number
  tx: string | null
  msgIndex: number | null
  type: 'DIGEST' | 'EXCHANGE_RECORD' | 'EPOCH' | 'VALIDATOR'
  // digest, record seq, epoch or account
  key: string
  module: string | null
  event: string | null
  ev: Ev | null
  // what the item sets
  kind: 'create' | 'revoke' | 'delete' | 'seed' | 'payout' | 'pay' | 'skip'
  row: number | null
}

const ACC_CREATE = ['create_root_accreditation', 'self_create_accreditation', 'start_onboarding']

const anchoringOfNumber = (n: number): string =>
  [ANCHORING.none, ANCHORING.none, ANCHORING.digest, ANCHORING.revocable][n] ?? ANCHORING.none

export class M6Model {
  digests: DigestRow[] = []
  recs: ExRec[] = []
  epochs: EpochRow[] = []
  pays: PayRow[] = []
  items: MItem[] = []
  acc = new Map<string, { vs: string; schema: string; role: string }>()
  // heights of every block, with the segment starts
  firstHeight = 0
  lastHeight = 0
  segStarts: number[] = []
  segLasts: number[] = []
  private times = new Map<number, bigint>()

  constructor(
    readonly chains: ChainR[],
    private anchoringOf: (schema: string) => string
  ) {
    this.firstHeight = chains[0].initialHeight
    this.lastHeight = chains[chains.length - 1].lastHeight
    for (const [i, c] of chains.entries()) {
      if (!c.continuation) this.segStarts.push(c.initialHeight)
      if (!c.continuation && i > 0) this.segLasts.push(chains[i - 1].lastHeight)
      if (!c.continuation) this.seed(c, i)
      for (const b of c.blocks) this.block(b)
    }
    this.finish()
  }

  timeNs(h: number): bigint {
    return this.times.get(h) as bigint
  }
  timeOf(h: number): string {
    return renderNs(this.timeNs(h))
  }

  private newRow(
    r: Partial<DigestRow> & Pick<DigestRow, 'digest' | 'vs' | 'schema' | 'created' | 'source'>
  ): DigestRow {
    const row: DigestRow = {
      seq: this.digests.length,
      expires: null,
      expiresNs: null,
      genesis: false,
      createdHeight: 0,
      anchorSeq: null,
      creationFee: null,
      revoked: null,
      revokedHeight: null,
      revokedTx: null,
      revokedPolicy: null,
      revokedAcc: null,
      end: null,
      swept: null,
      skippedAt: null,
      ...r,
    }
    this.digests.push(row)
    return row
  }

  private liveRow(digest: string, nowNs: bigint): DigestRow | undefined {
    return this.digests.find(
      (r) => r.digest === digest && r.end?.reason !== 'GENESIS_REMOVED' && (r.expiresNs === null || r.expiresNs > nowNs)
    )
  }

  private seed(c: ChainR, ci: number): void {
    const exported: any[] = c.appState.di?.digests ?? []
    for (const a of c.appState.ac?.accreditations ?? [])
      this.acc.set(String(a.id), { vs: String(a.vs_id), schema: String(a.schema_id), role: String(a.role) })
    const I = c.initialHeight
    const T = c.genesisTime
    const live = new Set<DigestRow>()
    if (ci > 0) for (const r of this.digests) if (r.end === null) live.add(r)
    const kept = new Set<DigestRow>()
    for (const e of exported) {
      const schema = String(e.schema_id) === '0' ? null : String(e.schema_id)
      const created = genTime(e.created) as string
      const revoked = genTime(e.revoked)
      const expires = genTime(e.expires)
      const L = [...live].find((r) => r.digest === e.digest)
      const same =
        L !== undefined &&
        L.vs === String(e.vs_id) &&
        L.schema === schema &&
        L.created === created &&
        L.revoked === revoked &&
        L.expires === expires
      if (same && L) {
        kept.add(L)
        continue
      }
      if (L) {
        L.end = { height: I, at: T, reason: 'GENESIS_REMOVED' }
        kept.add(L)
      }
      const row = this.newRow({
        digest: e.digest,
        vs: String(e.vs_id),
        schema,
        created,
        expires,
        expiresNs: expires === null ? null : parseNs(expires),
        revoked,
        revokedHeight: revoked === null ? null : I,
        source: 'GENESIS',
        genesis: true,
        createdHeight: I,
      })
      this.items.push({
        origin: 'GENESIS',
        height: I,
        tx: null,
        msgIndex: null,
        type: 'DIGEST',
        key: row.digest,
        module: null,
        event: null,
        ev: null,
        kind: 'seed',
        row: row.seq,
      })
    }
    for (const r of live) {
      if (kept.has(r)) continue
      r.end = { height: I, at: T, reason: 'GENESIS_REMOVED' }
      this.items.push({
        origin: 'GENESIS',
        height: I,
        tx: null,
        msgIndex: null,
        type: 'DIGEST',
        key: r.digest,
        module: null,
        event: null,
        ev: null,
        kind: 'delete',
        row: r.seq,
      })
    }
  }

  private block(b: BlockR): void {
    const h = b.height
    this.times.set(h, b.ns)
    const schemaUpdate = b.txs.some((t) => t.code === 0 && t.events.some((e) => e.type === 'update_credential_schema'))
    for (const tx of b.txs) {
      if (tx.code !== 0) continue
      const groups = new Map<number, Ev[]>()
      for (const e of tx.events) {
        if (e.msgIndex === null) continue
        groups.set(e.msgIndex, [...(groups.get(e.msgIndex) ?? []), e])
      }
      for (const [mi, evs] of groups) this.group(b, tx, mi, evs, schemaUpdate)
    }
    for (const ev of b.finalize) this.endEvent(b, ev)
    for (const r of this.digests) {
      if (r.end === null && r.expiresNs !== null && r.expiresNs <= b.ns)
        r.end = { height: h, at: renderNs(r.expiresNs), reason: 'EXPIRED' }
    }
  }

  // A group message executes a proposal; an authz MsgExec stays a transaction
  private origin(tx: TxR, mi: number): 'TX' | 'PROPOSAL' {
    return tx.msgs[mi]?.url.startsWith('/cosmos.group.v1.') ? 'PROPOSAL' : 'TX'
  }

  private group(b: BlockR, tx: TxR, mi: number, evs: Ev[], schemaUpdate: boolean): void {
    const h = b.height
    let seg: Ev[] = []
    for (let i = 0; i < evs.length; i++) {
      const ev = evs[i]
      seg.push(ev)
      const a = ev.attrs
      if (ev.module === 'ac' && ACC_CREATE.includes(ev.type) && a.accreditation_id && a.vs_id)
        this.acc.set(a.accreditation_id, { vs: a.vs_id, schema: a.schema_id, role: a.role })
      if (ev.module === 'di' && ev.type === 'store_digest') {
        const row = this.newRow({
          digest: a.digest,
          vs: a.vs_id,
          schema: null,
          created: wholeSecond(a.now),
          expires: a.expires ? wholeSecond(a.expires) : null,
          expiresNs: a.expires ? parseNs(wholeSecond(a.expires)) : null,
          source: 'STORE_DIGEST',
          createdHeight: h,
          creationFee: { denom: 'uvna', amount: a.creation_fee },
        })
        this.items.push(this.item(b, tx, mi, ev, 'DIGEST', row.digest, 'create', row.seq))
      } else if (ev.module === 'di' && ev.type === 'revoke_digest') {
        const nowNs = parseNs(wholeSecond(a.now))
        const row = [...this.digests]
          .reverse()
          .find(
            (r) =>
              r.digest === a.digest &&
              r.vs === a.vs_id &&
              r.schema === (a.schema_id ?? null) &&
              r.revoked === null &&
              r.end?.reason !== 'GENESIS_REMOVED' &&
              (r.expiresNs === null || r.expiresNs > nowNs)
          )
        if (row) {
          row.revoked = wholeSecond(a.now)
          row.revokedHeight = h
          row.revokedTx = tx.hash
          row.revokedPolicy = msgOfEvent(tx, ev)?.corporation || null
          row.revokedAcc = a.accreditation_id ?? null
          this.items.push(this.item(b, tx, mi, ev, 'DIGEST', row.digest, 'revoke', row.seq))
        }
      } else if (ev.module === 'di' && (ev.type === 'expire_digest' || ev.type === 'expire_digest_skipped')) {
        this.sweep(b, ev, tx, mi)
      } else if (ev.module === 'ac' && (ev.type === 'credential_issuance' || ev.type === 'credential_presentation')) {
        const trailing: Ev[] = []
        const rec = this.record(b, tx, mi, ev, seg, schemaUpdate)
        const made = this.digests.length
        if (rec.kind === 'ISSUANCE') this.anchor(b, tx, mi, ev, rec)
        const created = this.digests.length > made
        rec.storedDigest = created
        this.items.push(this.item(b, tx, mi, ev, 'EXCHANGE_RECORD', String(rec.seq), 'create', rec.seq))
        while (i + 1 < evs.length && evs[i + 1].module === 'di' && evs[i + 1].type === 'expire_digest') {
          i++
          trailing.push(evs[i])
          this.sweep(b, evs[i], tx, mi)
        }
        rec.trailing = trailing
        seg = []
      }
    }
  }

  private item(
    b: BlockR,
    tx: TxR | null,
    mi: number | null,
    ev: Ev,
    type: MItem['type'],
    key: string,
    kind: MItem['kind'],
    row: number
  ): MItem {
    return {
      origin: tx === null ? 'END_BLOCK' : this.origin(tx, mi as number),
      height: b.height,
      tx: tx?.hash ?? null,
      msgIndex: tx === null ? null : mi,
      type,
      key,
      module: ev.module,
      event: ev.type,
      ev,
      kind,
      row,
    }
  }

  private sweep(b: BlockR, ev: Ev, tx: TxR | null, mi: number | null): void {
    const a = ev.attrs
    const h = b.height
    if (ev.type === 'expire_digest') {
      const exp = a.expires ? parseNs(wholeSecond(a.expires)) : null
      const row = this.digests.find(
        (r) =>
          r.digest === a.digest &&
          r.vs === a.vs_id &&
          r.schema === (a.schema_id ?? null) &&
          r.expiresNs === exp &&
          r.swept === null &&
          r.skippedAt === null &&
          r.end?.reason !== 'GENESIS_REMOVED'
      )
      if (!row) return
      row.swept = h
      this.items.push(this.item(b, tx, mi, ev, 'DIGEST', row.digest, 'delete', row.seq))
    } else {
      const row = this.digests.find(
        (r) =>
          r.digest === a.digest &&
          r.expiresNs !== null &&
          r.expiresNs <= b.ns &&
          r.swept === null &&
          r.skippedAt === null &&
          r.end?.reason !== 'GENESIS_REMOVED'
      )
      if (!row) return
      row.skippedAt = h
      this.items.push(this.item(b, tx, mi, ev, 'DIGEST', row.digest, 'skip', row.seq))
    }
  }

  private record(b: BlockR, tx: TxR, mi: number, ev: Ev, seg: Ev[], schemaUpdate: boolean): ExRec {
    const a = ev.attrs
    const kind = ev.type === 'credential_issuance' ? 'ISSUANCE' : 'PRESENTATION'
    const m = msgOfEvent(tx, ev)
    const vsOf = (acc: string | undefined): string | null => (acc ? (this.acc.get(acc)?.vs ?? null) : null)
    const issuerVs = a.issuer_vs_id ?? null
    const issuerAcc = a.issuer_accreditation_id ?? null
    const verifierVs = a.verifier_vs_id ?? null
    const verifierAcc = a.verifier_accreditation_id ?? null
    const issuerEntry = issuerVs ?? vsOf(issuerAcc ?? undefined)
    const verifierEntry = kind === 'PRESENTATION' ? (verifierVs ?? vsOf(verifierAcc ?? undefined)) : null
    const rec: ExRec = {
      seq: this.recs.length,
      kind,
      exchange_id: a.exchange_id ?? null,
      height: b.height,
      txHash: tx.hash,
      msgIndex: mi,
      time: wholeSecond(a.now),
      timeNs: parseNs(wholeSecond(a.now)),
      schema: a.schema_id,
      issuerAcc,
      issuerVs,
      verifierAcc,
      verifierVs,
      vuaAcc: a.vua_issuer_accreditation_id ?? null,
      credentialDigest: a.credential_digest ?? null,
      validUntil: a.credential_valid_until ? wholeSecond(a.credential_valid_until) : null,
      presentationDigest: a.presentation_digest ?? null,
      payerVs: (kind === 'ISSUANCE' ? issuerEntry : verifierEntry) as string,
      issuerEntry,
      verifierEntry,
      vuaEntry: vsOf(a.vua_issuer_accreditation_id),
      policy: m?.corporation ?? '',
      signer: m?.signer ?? '',
      anchoring: this.anchoringOf(a.schema_id),
      storedDigest: false,
      duplicate: null,
      digestEntrySeq: null,
      batch: [...seg],
      trailing: [],
      schemaUpdateInBlock: schemaUpdate,
    }
    this.recs.push(rec)
    return rec
  }

  // The digest of an issuance: the live entry it meets, or the row it creates
  private anchor(b: BlockR, tx: TxR, mi: number, ev: Ev, rec: ExRec): void {
    if (rec.credentialDigest === null) return
    const earlier = this.recs.some(
      (r) =>
        r.seq < rec.seq &&
        r.kind === 'ISSUANCE' &&
        r.credentialDigest === rec.credentialDigest &&
        r.payerVs === rec.payerVs &&
        r.schema === rec.schema
    )
    rec.duplicate = earlier
    if (rec.anchoring !== ANCHORING.revocable) return
    const live = this.liveRow(rec.credentialDigest, rec.timeNs)
    if (live) {
      rec.digestEntrySeq = live.seq
      return
    }
    const row = this.newRow({
      digest: rec.credentialDigest,
      vs: rec.payerVs,
      schema: rec.schema,
      created: rec.time,
      expires: rec.validUntil,
      expiresNs: rec.validUntil === null ? null : parseNs(rec.validUntil),
      source: 'CREDENTIAL_ISSUANCE',
      createdHeight: b.height,
      anchorSeq: rec.seq,
    })
    rec.digestEntrySeq = row.seq
    this.items.push(this.item(b, tx, mi, ev, 'DIGEST', row.digest, 'create', row.seq))
  }

  private endEvent(b: BlockR, ev: Ev): void {
    const a = ev.attrs
    if (ev.module === 'di') {
      this.sweep(b, ev, null, null)
      return
    }
    if (ev.module === 'ds' && ev.type === 'close_epoch') {
      const pend = this.pending(a.epoch)
      pend.ds = {
        epoch_blocks: a.epoch_blocks,
        skipped: a.skipped === 'true',
        ...(a.council_payout !== undefined ? { council_payout: a.council_payout } : {}),
        ...(a.foundation_payout !== undefined ? { foundation_payout: a.foundation_payout } : {}),
        ...(a.burned !== undefined ? { burned: a.burned } : {}),
        ...(a.council_payout_error !== undefined ? { council_payout_error: a.council_payout_error } : {}),
        ...(a.foundation_payout_error !== undefined ? { foundation_payout_error: a.foundation_payout_error } : {}),
        ...(a.burn_error !== undefined ? { burn_error: a.burn_error } : {}),
      }
      this.items.push(this.item(b, null, null, ev, 'EPOCH', a.epoch, 'payout', -1))
    } else if (ev.module === 'ds' && ev.type === 'pay_validator') {
      const row: PayRow = {
        seq: this.pays.length,
        epoch: a.epoch,
        height: b.height,
        time: renderNs(b.ns),
        account: a.validator.toLowerCase(),
        signed_blocks: a.signed_blocks,
        member_blocks: a.member_blocks,
        seat_delay_blocks: a.seat_delay_blocks ?? '0',
        validator_payout: a.validator_payout,
        payout_error: a.payout_error ?? null,
      }
      this.pays.push(row)
      this.pending(a.epoch).pays.push(row)
      this.items.push(this.item(b, null, null, ev, 'EPOCH', a.epoch, 'pay', row.seq))
      this.items.push(this.item(b, null, null, ev, 'VALIDATOR', row.account, 'pay', row.seq))
    } else if (ev.module === 'td' && ev.type === 'close_epoch') {
      const pend = this.pending(a.epoch)
      const ds = pend.ds
      const tdError = a.payout_error ?? null
      const status: PayoutStatus = ds ? (ds.skipped ? 'SKIPPED' : 'PAID') : 'FAILED'
      this.epochs.push({
        epoch: a.epoch,
        height: b.height,
        closedAt: renderNs(b.ns),
        tdError,
        ds,
        pays: ds ? pend.pays : [],
        status,
      })
      this.pend.delete(a.epoch)
    }
  }

  private pend = new Map<string, { ds: DsClose | null; pays: PayRow[] }>()
  private pending(epoch: string): { ds: DsClose | null; pays: PayRow[] } {
    let p = this.pend.get(epoch)
    if (!p) {
      p = { ds: null, pays: [] }
      this.pend.set(epoch, p)
    }
    return p
  }

  // Rows of a failed epoch are not served: drop them from the validator rows
  private finish(): void {
    const served = new Set<PayRow>(this.epochs.flatMap((e) => e.pays))
    this.pays = this.pays.filter((p) => served.has(p))
  }

  // Reads

  rowsAt(h: number): DigestRow[] {
    return this.digests.filter((r) => r.createdHeight <= h)
  }

  isLive(r: DigestRow, h: number): boolean {
    return r.createdHeight <= h && (r.end === null || r.end.height > h)
  }

  // Get Digest: the live row, else the latest ended one
  getRow(digest: string, h: number): DigestRow | null {
    const rows = this.rowsAt(h).filter((r) => r.digest === digest)
    return rows.find((r) => this.isLive(r, h)) ?? rows[rows.length - 1] ?? null
  }

  recsAt(h: number): ExRec[] {
    return this.recs.filter((r) => r.height <= h)
  }

  epochsAt(h: number): EpochRow[] {
    return this.epochs.filter((e) => e.height <= h)
  }

  paysAt(h: number): PayRow[] {
    return this.pays.filter((p) => p.height <= h)
  }

  // Deleted marker of a row at a height
  marker(r: DigestRow, h: number): Record<string, any> {
    const ended = r.end !== null && r.end.height <= h
    const swept = r.swept !== null && r.swept <= h
    return {
      deleted: ended,
      deleted_at: ended ? (r.end as NonNullable<DigestRow['end']>).at : null,
      deleted_height: ended ? String((r.end as NonNullable<DigestRow['end']>).height) : null,
      swept_height: ended && swept ? String(r.swept) : null,
      end_reason: ended ? (r.end as NonNullable<DigestRow['end']>).reason : null,
      deleted_tx_hash: null,
    }
  }

  // Counters at a height (L376-428, L1456-1461)
  counts(h: number): {
    vs: Map<string, [number, number]>
    acc: Map<string, [number, number]>
    schema: Map<string, [number, number]>
  } {
    const vs = new Map<string, [number, number]>()
    const acc = new Map<string, [number, number]>()
    const schema = new Map<string, [number, number]>()
    const bump = (m: Map<string, [number, number]>, k: string | null, i: 0 | 1) => {
      if (k === null) return
      const v = m.get(k) ?? [0, 0]
      v[i]++
      m.set(k, v)
    }
    for (const r of this.recsAt(h)) {
      const i = r.kind === 'ISSUANCE' ? 0 : 1
      bump(vs, i === 0 ? r.issuerEntry : r.verifierEntry, i)
      bump(acc, i === 0 ? r.issuerAcc : r.verifierAcc, i)
      bump(schema, r.schema, i)
    }
    return { vs, acc, schema }
  }
}

// The anchoring of a schema when the API is not at hand: the genesis, the creating message, then what the
// issuances of the schema show
export function heuristicAnchoring(chains: ChainR[]): (schema: string) => string {
  const map = new Map<string, string>()
  for (const c of chains) {
    for (const s of c.appState.cs?.credential_schemas ?? [])
      if (s.credential_anchoring) map.set(String(s.id), s.credential_anchoring)
    for (const b of c.blocks)
      for (const l of located(b)) {
        if (l.ev.type !== 'create_credential_schema' || !l.ev.attrs.msg) continue
        const n = JSON.parse(l.ev.attrs.msg).credential_anchoring
        if (typeof n === 'number') map.set(l.ev.attrs.schema_id, anchoringOfNumber(n))
      }
  }
  const seen = new Map<string, { digest: boolean; until: boolean }>()
  for (const c of chains)
    for (const b of c.blocks)
      for (const l of located(b)) {
        if (l.ev.type !== 'credential_issuance') continue
        const s = seen.get(l.ev.attrs.schema_id) ?? { digest: false, until: false }
        if (l.ev.attrs.credential_digest) s.digest = true
        if (l.ev.attrs.credential_valid_until) s.until = true
        seen.set(l.ev.attrs.schema_id, s)
      }
  return (schema) => {
    const known = map.get(schema)
    if (known) return known
    const s = seen.get(schema)
    if (s?.until) return ANCHORING.revocable
    if (s?.digest) return ANCHORING.digest
    return ANCHORING.none
  }
}

// Seconds of a duration "3600s"
export const durationSeconds = (d: string | null | undefined): number => (d ? Number(d.replace(/s$/, '')) : 0)

export { encodeTime, NS }
