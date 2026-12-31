// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses and recordings
// The Deleted and Expired Entries rules 1-4 and the end_reason table, over one dataset (L1028-1062, L1030-1050)
import { acJson, expectLike, joinsAt, ptdJson } from './_expected'
import { blockItems, expectOk, type Fx, getAt, ptdKey } from './_fixture'
import type { AcRow, PtdRow, World } from './_model'
import { parseNs } from './_recording'

export interface Open {
  fx: () => Fx
  w: World
}

const HASH = /^[0-9A-F]{64}$/

// The first block at or after a time, from the block the entry exists at
export function firstAtOrAfter(w: World, from: number, until: string): number {
  const ns = parseNs(until)
  for (let h = from; h <= w.lastHeight; h++) if (w.timeNs(h) >= ns) return h
  throw new Error(`no block at or after ${until}`)
}

// The last height at which a skipped entry is still listed: the block before a later sweep event takes it
export const capOf = (r: AcRow, last: number): number => (r.end?.laterSweepAt ? r.end.laterSweepAt - 1 : last)

export function endSuite(o: Open): void {
  const { w } = o
  const last = w.lastHeight
  const fx = () => o.fx()
  const endedAcs = (): AcRow[] => [...w.ac.values()].filter((r) => r.end !== null)
  const endedPtds = (): PtdRow[] => w.ptd.filter((r) => r.end !== null)
  const acAt = (id: string, h: number) => getAt(fx(), `/v5/accreditation/get/${id}`, h)
  const ptdAtH = (r: { vs: string; schema: string; role: string }, h: number) =>
    getAt(fx(), `/v5/trust-deposit/participation?vs_id=${r.vs}&schema_id=${r.schema}&role=${r.role}`, h)
  const rootsAt = async (schema: string, h: number) =>
    expectOk(await getAt(fx(), `/v5/credential-schema/get/${schema}`, h)).schema.root_accreditation_ids as string[]
  const heightsOf = (r: AcRow): number[] => {
    const e = r.end as NonNullable<AcRow['end']>
    const cap = capOf(r, last)
    return [
      ...new Set([e.height - 1, e.height, e.height + 1, ...(e.swept !== null ? [e.swept - 1, e.swept] : []), cap]),
    ]
      .filter((h) => h >= r.createdHeight && h >= w.firstHeight && h <= cap)
      .sort((a, b) => a - b)
  }

  describe('rule 1 the model ends a due entry at the first block at or after its end', () => {
    it('deleted_height is the first block whose time is at or after effective_until, for every entry ended by time', () => {
      const timed = endedAcs().filter((r) => r.end?.reason === 'EXPIRED' && !r.end.carried)
      for (const r of timed) {
        const e = r.end as NonNullable<AcRow['end']>
        const until = w.stateOf(r, e.height).effective_until as string
        expect({ id: r.id, d: e.height }).toEqual({ id: r.id, d: firstAtOrAfter(w, r.createdHeight, until) })
      }
    })
  })

  describe('the end_reason table', () => {
    it('every ended accreditation answers the marker its end_reason gives, at the block of the end, the sweep and the last block', async () => {
      for (const r of endedAcs()) {
        const e = r.end as NonNullable<AcRow['end']>
        for (const h of heightsOf(r)) {
          const st = w.stateOf(r, h)
          const a = expectOk(await acAt(r.id, h)).accreditation
          const j = await joinsAt(fx(), h, [st.schema_id])
          expectLike(a, acJson(w, r, h, j), `${r.id}@${h}`)
          if (h < e.height) {
            expect(a.deleted).toBe(false)
            continue
          }
          expect(a.deleted).toBe(true)
          expect(a.deleted_height).toBe(String(e.height))
          expect(a.end_reason).toBe(e.reason)
          switch (e.reason) {
            case 'REVOKED':
            case 'SLASHED':
            case 'WITHDRAWN':
              expect(a.deleted_at).toBe(w.timeOf(e.height))
              expect(a.deleted_tx_hash).toMatch(HASH)
              expect(a.swept_height).toBeNull()
              break
            case 'EXPIRED':
              expect(a.deleted_at).toBe(w.stateOf(r, e.height).effective_until)
              if (e.carried) expect(a.deleted_tx_hash === null || HASH.test(a.deleted_tx_hash)).toBe(true)
              else expect(a.deleted_tx_hash).toBeNull()
              break
            case 'GENESIS_REMOVED':
              expect(a.deleted_at).toBe(w.timeOf(e.height))
              expect(a.deleted_tx_hash).toBeNull()
              expect(a.swept_height).toBeNull()
              break
            default:
          }
        }
      }
    })

    it('swept_height is null until the block of the sweep and the sweep block from then on, null for good after a skip', async () => {
      for (const r of endedAcs().filter((x) => x.end?.reason === 'EXPIRED')) {
        const e = r.end as NonNullable<AcRow['end']>
        for (const h of heightsOf(r).filter((x) => x >= e.height)) {
          const a = expectOk(await acAt(r.id, h)).accreditation
          const want = e.swept !== null && e.swept <= h && !e.skipped ? String(e.swept) : null
          expect({ id: r.id, h, s: a.swept_height }).toEqual({ id: r.id, h, s: want })
        }
      }
    })

    it('a due entry stays in its participation list from D to the block before its sweep, and leaves it at the sweep', async () => {
      for (const r of endedAcs().filter((x) => x.end?.reason === 'EXPIRED' && !x.end.skipped && x.end.swept !== null)) {
        const e = r.end as NonNullable<AcRow['end']>
        const st = w.stateOf(r, e.height)
        const key = { vs: st.vs_id, schema: st.schema_id, role: st.role }
        const swept = e.swept as number
        if (swept > e.height) {
          const d = expectOk(await ptdAtH(key, swept - 1)).participation_trust_deposit
          expect(d.accreditation_ids).toContain(r.id)
        }
        const after = await ptdAtH(key, swept)
        if (after.status === 200) expect(after.json.participation_trust_deposit.accreditation_ids).not.toContain(r.id)
        if (st.role === 'ECOSYSTEM') {
          if (swept > e.height) expect(await rootsAt(st.schema_id, swept - 1)).toContain(r.id)
          expect(await rootsAt(st.schema_id, swept)).not.toContain(r.id)
        }
      }
    })

    it('after a skipped sweep the id stays in the participation list and the root list', async () => {
      for (const r of endedAcs().filter((x) => x.end?.skipped)) {
        const e = r.end as NonNullable<AcRow['end']>
        const st = w.stateOf(r, e.height)
        const h = capOf(r, last)
        const d = expectOk(
          await ptdAtH({ vs: st.vs_id, schema: st.schema_id, role: st.role }, h)
        ).participation_trust_deposit
        expect(d.accreditation_ids).toContain(r.id)
        if (st.role === 'ECOSYSTEM') expect(await rootsAt(st.schema_id, h)).toContain(r.id)
      }
    })

    it('an end by message ends at the block of the message with the transaction of the batch', async () => {
      for (const r of endedAcs().filter((x) => x.end?.carried && x.end.reason !== 'GENESIS_REMOVED')) {
        const e = r.end as NonNullable<AcRow['end']>
        const items = (await blockItems(fx(), e.height)).filter(
          (i) => i.entity_type === 'ACCREDITATION' && i.entity_key === r.id
        )
        const carrier = items.find((i) => i.changes.deleted === true)
        expect(carrier).toBeDefined()
        expect(carrier.changes.end_reason).toBe(e.reason)
        expect(carrier.changes.deleted_height).toBe(String(e.height))
        expect(carrier.changes.deleted_tx_hash).toBe(e.tx_hash)
      }
    })

    it('the sweep item of an entry swept by time sits at the sweep block, a skip item holds the marker with swept_height null', async () => {
      for (const r of endedAcs().filter(
        (x) => x.end?.reason === 'EXPIRED' && (x.end.swept !== null || x.end.skipped)
      )) {
        const e = r.end as NonNullable<AcRow['end']>
        const at = (e.swept ?? e.height) as number
        if (at > capOf(r, last)) continue
        const items = (await blockItems(fx(), at)).filter(
          (i) => i.entity_type === 'ACCREDITATION' && i.entity_key === r.id
        )
        const sweep = items.find(
          (i) => i.event?.type === (e.skipped ? 'expire_accreditation_skipped' : 'expire_accreditation')
        )
        expect(sweep).toBeDefined()
        expect(sweep.origin).toBe('END_BLOCK')
        expect(sweep.msg).toBeNull()
        expect(sweep.tx_hash).toBeNull()
        if (e.skipped) {
          expect(sweep.changes.swept_height).toBeNull()
          expect(sweep.changes.end_reason).toBe('EXPIRED')
        } else {
          expect(sweep.changes.swept_height).toBe(String(e.swept))
          if (!e.carried) {
            expect(sweep.changes.end_reason).toBe('EXPIRED')
            expect(sweep.changes.deleted_height).toBe(String(e.height))
          } else {
            expect(sweep.changes).not.toHaveProperty('end_reason')
          }
        }
        if (e.swept !== null && e.swept > e.height && !e.carried) {
          for (let h = e.height; h < e.swept; h++) {
            const mid = (await blockItems(fx(), h)).filter(
              (i) => i.entity_type === 'ACCREDITATION' && i.entity_key === r.id
            )
            expect(mid.filter((i) => i.event?.type === 'expire_accreditation')).toEqual([])
          }
        }
      }
    })
  })

  describe('rule 4 EMPTIED is tested after each batch', () => {
    it('an emptied deposit ends at the block of the batch with deleted_at the block time and the batch transaction', async () => {
      for (const r of endedPtds().filter((x) => x.end?.reason === 'EMPTIED')) {
        const e = r.end as NonNullable<PtdRow['end']>
        const h = e.height
        const d = expectOk(await ptdAtH(r, h)).participation_trust_deposit
        expect(d.end_reason).toBe('EMPTIED')
        expect(d.deleted_height).toBe(String(h))
        expect(d.deleted_at).toBe(w.timeOf(h))
        expect(d.accreditation_ids).toEqual([])
        if (e.tx_hash === null) expect(d.deleted_tx_hash).toBeNull()
        else expect(d.deleted_tx_hash).toBe(e.tx_hash)
        if (h - 1 >= r.createdHeight)
          expect(expectOk(await ptdAtH(r, h - 1)).participation_trust_deposit.deleted).toBe(false)
      }
    })

    it('the marker rides the item of the last event of the batch that changed the deposit', async () => {
      for (const r of endedPtds().filter((x) => x.end?.reason === 'EMPTIED')) {
        const e = r.end as NonNullable<PtdRow['end']>
        const items = (await blockItems(fx(), e.height)).filter(
          (i) => i.entity_type === 'PARTICIPATION_TRUST_DEPOSIT' && i.entity_key === ptdKey(r)
        )
        const carrier = items.filter((i) => i.changes.deleted === true)
        expect(carrier.length).toBeLessThanOrEqual(1)
        if (carrier.length === 1) {
          expect(carrier[0].changes.end_reason).toBe('EMPTIED')
          expect(carrier[0].changes.deleted_height).toBe(String(e.height))
          expect(carrier[0].id).toBe(items[items.length - 1].id)
        }
      }
    })

    it('no deposit with an entry is emptied: every ended row holds no id at its end, every live row without ids keeps a ledger', async () => {
      const rows = expectOk(
        await getAt(fx(), '/v5/trust-deposit/participations?include_deleted=true&limit=1024')
      ).participation_trust_deposits
      for (const d of rows.filter((x: any) => x.end_reason === 'EMPTIED')) expect(d.accreditation_ids).toEqual([])
      const liveEntryless = rows.filter((x: any) => !x.deleted && x.accreditation_ids.length === 0)
      const model = w.livePtd(last).filter((x) => x.ids.at(last)?.length === 0)
      expect(liveEntryless.length).toBe(model.length)
    })

    it('every deposit row of the model answers its row in full at the block of its end and the last block', async () => {
      for (const r of w.ptd.filter((x) => x.end !== null)) {
        const e = r.end as NonNullable<PtdRow['end']>
        for (const h of [e.height, last]) {
          if (h < r.createdHeight || h < e.height) continue
          const row = w.ptdOf(r.vs, r.schema, r.role, h) as PtdRow
          if (row !== r) continue
          const j = await joinsAt(fx(), h, [r.schema])
          expectLike(expectOk(await ptdAtH(r, h)).participation_trust_deposit, ptdJson(w, r, h, j), `${ptdKey(r)}@${h}`)
        }
      }
    })
  })
}
