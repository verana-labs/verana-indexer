// biome-ignore-all lint/suspicious/noExplicitAny: untyped JSON of responses
// TRQP over the database the applier wrote from the m5b recording: every field of the breadcrumb against a direct read
import path from 'node:path'
import { describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { readApiState } from '../../src/api/framework/state'
import { encodeTimeNs } from '../../src/core/encode'
import { blockTimeNs } from '../../src/core/store/block_time'
import { VersionStore } from '../../src/core/store/store'
import { toNs } from '../../src/core/types'
import { getConfigForEnv } from '../../src/knexfile'
import { checkAcceptance } from '../../src/modules/gf/acceptance_rows'
import { pegInForce } from '../../src/modules/td/epoch_state'
import { fiatValue } from '../../src/modules/td/rounding'
import { authorize, recognize } from '../../src/trqp'
import { dbReader } from '../../src/trqp/db_reader'
import { syncRecording } from '../helper/api_harness'
import { M5B_DIR } from '../helper/recordings'

type Row = Record<string, unknown>

const name = `${(getConfigForEnv('test').connection as { database: string }).database}_trqp_reader`
const databaseOf = (): Knex => {
  const base = getConfigForEnv('test')
  return knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: name },
    pool: { min: 0, max: 2 },
  })
}

const valid = (h: number) => (q: Knex.QueryBuilder) =>
  q.where('valid_from', '<=', String(h)).where((b) => b.whereNull('valid_to').orWhere('valid_to', '>', String(h)))
const dec = (v: unknown): string => String(v).replace(/^(\d+)$/, '$1.000000000000000000')

describe('TRQP over the indexed tables', () => {
  test('the breadcrumb of every entry and schema agrees with the tables at several blocks', async () => {
    await syncRecording(name, path.join(M5B_DIR, 'seg1.jsonl.gz'))
    const db = databaseOf()
    const store = new VersionStore()
    try {
      const state = await readApiState(db)
      const reader = dbReader(db, state)
      const head = state.processedHeight
      let trues = 0
      let falses = 0
      let withEntry = 0
      for (const h of [Math.floor(head / 3), Math.floor((2 * head) / 3), head]) {
        const timeNs = (await blockTimeNs(db, h)) as bigint
        const schemas: Row[] = await db('credential_schema_v').modify(valid(h))
        const ecosystems = new Map<string, Row>(
          (await db('ecosystem_v').modify(valid(h))).map((r: Row) => [String(r.entry_id), r])
        )
        const services: Row[] = await db('verifiable_service_v').modify(valid(h))
        const vidOf = async (vsId: string): Promise<string | undefined> =>
          (
            (await db('vid_history')
              .where('vs_id', vsId)
              .where('acquired_height', '<=', String(h))
              .where((b) => b.whereNull('replaced_height').orWhere('replaced_height', '>', String(h)))
              .first('vid')) as Row | undefined
          )?.vid as string | undefined
        const peg = await pegInForce(db, h)
        for (const cs of schemas) {
          const e = ecosystems.get(String(cs.ecosystem_id)) as Row
          const authority = await vidOf(String(e.vs_id))
          const controllerCo = String(services.find((s) => String(s.entry_id) === String(e.vs_id))?.corporation_id)
          for (const vs of services) {
            const entity = await vidOf(String(vs.entry_id))
            if (!authority || !entity) continue
            const co = String(vs.corporation_id)
            const ctl = co === controllerCo
            for (const [action, role] of [
              ['issue', 'ISSUER'],
              ['verify', 'VERIFIER'],
              ['grant_issue', 'ISSUER_GRANTOR'],
              ['govern', 'ECOSYSTEM'],
            ]) {
              const out = await authorize(
                reader,
                {
                  authority_id: authority,
                  entity_id: entity,
                  action,
                  resource: `vpr:verana:${state.vprId ?? state.segments[0].chainId}:cs:${cs.entry_id}`,
                },
                [String(h)]
              )
              const v = out.body.verana as Record<string, any>
              expect(out.body.message).toBeUndefined()
              expect(v.evaluated_block).toBe(String(h))
              expect(out.body.time_evaluated).toBe(encodeTimeNs(timeNs, 'sub'))
              expect(v).toMatchObject({ schema_id: String(cs.entry_id), ecosystem_id: String(e.entry_id) })
              expect({ vs: v.vs_id, co: v.corporation_id, ctl: v.controller }).toEqual({
                vs: String(vs.entry_id),
                co,
                ctl,
              })
              const dep = (await db('participation_trust_deposit_v')
                .modify(valid(h))
                .where({ vs_id: String(vs.entry_id), schema_id: String(cs.entry_id), role })
                .where('deleted', false)
                .first()) as Row | undefined
              expect(v.tu).toBe(dep ? dec(dep.tu) : '0.000000000000000000')
              expect(v.fiat_value).toBe(fiatValue(v.tu, peg))
              expect(v.participation_barred).toBe(Boolean(dep && (Number(dep.unrepaid_slash) > 0 || dep.excluded)))
              const td = (await db('trust_deposit_v').modify(valid(h)).where('entry_id', co).first()) as Row | undefined
              expect(v.corporation_barred).toBe(Boolean(td && (Number(td.unrepaid_slash) > 0 || td.excluded)))
              const bar = await db('ecosystem_bar_v')
                .modify(valid(h))
                .where({ ecosystem_id: String(e.entry_id), corporation_id: co, deleted: false })
                .first('entry_id')
              expect(v.barred_in_ecosystem).toBe(bar !== undefined)
              const check = await checkAcceptance(store, db, Number(e.entry_id), Number(co), timeNs, h)
              expect(v.gf_accepted).toBe(ctl || check?.passes === true)
              const entries: Row[] = await db('accreditation_v')
                .modify(valid(h))
                .where({ vs_id: String(vs.entry_id), schema_id: String(cs.entry_id), role })
              expect(v.accreditation_id === null).toBe(entries.length === 0)
              if (v.accreditation_id !== null) {
                withEntry++
                expect(entries.map((r) => String(r.entry_id))).toContain(v.accreditation_id)
              }
              if (out.body.authorized) trues++
              else falses++
              if (action === 'govern') expect(out.body.authorized).toBe(ctl)
            }
            const rec = await recognize(
              reader,
              {
                authority_id: entity,
                entity_id: authority,
                action: 'issue',
                resource: `vpr:verana:${state.vprId ?? state.segments[0].chainId}:cs:${cs.entry_id}`,
              },
              undefined
            )
            expect(rec.body.recognized).toBe(ctl)
            expect((rec.body.verana as any).ecosystem_vs_id).toBe(String(e.vs_id))
          }
        }
        const t = encodeTimeNs(timeNs, 'sub')
        const byTime = await authorize(
          reader,
          { authority_id: 'did:x', entity_id: 'did:y', action: 'issue', resource: 'bad', context: { time: t } },
          undefined
        )
        expect((byTime.body.verana as any).evaluated_block).toBe(String(h))
        expect(toNs).toBeDefined()
      }
      expect(trues).toBeGreaterThan(0)
      expect(falses).toBeGreaterThan(0)
      expect(withEntry).toBeGreaterThan(0)
    } finally {
      await db.destroy()
    }
  }, 900000)
})
