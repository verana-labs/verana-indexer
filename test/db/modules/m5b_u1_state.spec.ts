import { afterEach, beforeEach, describe, expect, test } from '@jest/globals'
import { persistedFields } from '../../../src/core/store/entity_table'
import type { EntityDef, Fields, Trx } from '../../../src/core/types'
import { insertEntryClosure } from '../../../src/modules/ac/closure'
import {
  type AccreditationFlags,
  accreditationFlagsAt,
  creationPathsOf,
  flagsFromShadow,
  flagsFromVersions,
  genesisCreationPath,
} from '../../../src/modules/ac/derived'
import { syncShadow } from '../../../src/modules/ac/derived/u1_sync'
import { ACCREDITATION } from '../../../src/modules/ac/entities'
import { CREDENTIAL_SCHEMA } from '../../../src/modules/cs/entities'
import { PARTICIPATION_TRUST_DEPOSIT } from '../../../src/modules/td/participation'
import { TRUST_DEPOSIT } from '../../../src/modules/td/trust_deposit'
import { VERIFIABLE_SERVICE } from '../../../src/modules/vs/entities'
import { openTestDb, type TestDb } from '../core/harness'

let t: TestDb

beforeEach(async () => {
  t = await openTestDb({}, [
    ACCREDITATION,
    PARTICIPATION_TRUST_DEPOSIT,
    TRUST_DEPOSIT,
    VERIFIABLE_SERVICE,
    CREDENTIAL_SCHEMA,
  ])
})
afterEach(async () => {
  await t.close()
})

const SEC = BigInt(1_000_000_000)
const T0 = BigInt(1764597200) * SEC
// every block is 6 s and 400 ms after the one before: the evaluated time carries a fraction of a second
const BLOCK = 6n * SEC + 400_000_000n
const timeOf = (h: number): bigint => T0 + BigInt(h - 1) * BLOCK
const whole = (n: bigint): bigint => n - (n % SEC)
const at = (s: number): bigint => T0 + BigInt(s) * SEC

function blankRow(def: EntityDef, set: Fields): Fields {
  const blank: Record<string, unknown> = {
    int8: 0n,
    int4: 0,
    bool: false,
    text: '',
    'int8[]': [],
    'text[]': [],
    numeric: '0',
  }
  const out: Fields = {}
  if (persistedFields(def).some((f) => f.name === 'modified')) out.modified = 0n
  for (const f of persistedFields(def)) if (f.kind === 'stored' && f.nullable !== true) out[f.name] = blank[f.sql] ?? ''
  return { ...out, ...set }
}

interface EntryM {
  id: number
  vs: number
  schema: number
  role: string
  validator: number | null
  from: bigint | null
  until: bigint | null
  state: 'PENDING' | 'VALIDATED'
  end: string | null
}
interface DepM {
  excluded: boolean
  debt: boolean
}

// The state of the chain as the test writes it, and the flags of the spec read from it by brute force
class Model {
  entries = new Map<number, EntryM>()
  ptd = new Map<string, DepM>()
  td = new Map<number, DepM>()
  owner = new Map<number, number>()
  key = (e: { vs: number; schema: number; role: string }) => `${e.vs}/${e.schema}/${e.role}`
  p = (e: EntryM): DepM => this.ptd.get(this.key(e)) ?? { excluded: false, debt: false }
  c = (e: EntryM): DepM => this.td.get(this.owner.get(e.vs) as number) ?? { excluded: false, debt: false }

  flags(e: EntryM, time: bigint): AccreditationFlags {
    const T = whole(time)
    const deleted = e.end !== null
    const barred = this.p(e).excluded || this.p(e).debt || this.c(e).excluded || this.c(e).debt
    const open = !deleted && e.from !== null && e.from <= T && (e.until === null || e.until > T)
    let state: string
    if (deleted) state = e.end as string
    else if (e.from === null) state = 'PENDING'
    else if (e.until !== null && e.until <= T) state = 'EXPIRED'
    else if (barred) state = 'BARRED'
    else if (e.from > T) state = 'FUTURE'
    else state = 'ACTIVE'
    let above = false
    const seen = new Set<number>([e.id])
    let next = e.validator
    while (next !== null && !seen.has(next)) {
      seen.add(next)
      const a = this.entries.get(next) as EntryM
      if (this.p(a).excluded || this.c(a).excluded) above = true
      next = a.validator
    }
    return {
      accreditation_state: state as AccreditationFlags['accreditation_state'],
      renewal_pending: !deleted && e.state === 'PENDING' && e.from !== null,
      active: state === 'ACTIVE',
      recognized: open && !this.p(e).excluded && !this.c(e).excluded,
      excluded_above: above,
      barred,
    }
  }
}

// One block of writes and the shadow tick that follows, then every check
class Chain {
  m = new Model()
  height = 0
  history = new Map<number, Map<number, AccreditationFlags>>()
  constructor(private readonly db: TestDb) {}

  async block(write: (b: Writer) => Promise<void> | void = () => undefined, empty = 1): Promise<void> {
    for (let i = 0; i < empty - 1; i++) await this.apply(() => undefined)
    await this.apply(write)
  }

  private async apply(write: (b: Writer) => Promise<void> | void): Promise<void> {
    const h = ++this.height
    await this.db.db.transaction(async (trx) => {
      const w = new Writer(trx, this.db, this.m, h)
      await write(w)
      await syncShadow(trx, { height: h, timeNs: timeOf(h), afterNs: h === 1 ? T0 : timeOf(h - 1) })
    })
    await this.check(h)
  }

  async check(h: number): Promise<void> {
    const want = new Map<number, AccreditationFlags>()
    for (const e of this.m.entries.values()) want.set(e.id, this.m.flags(e, timeOf(h)))
    this.history.set(h, want)
    const ids = [...want.keys()]
    expect(await flagsFromShadow(this.db.db, ids)).toEqual(want)
    expect(await flagsFromVersions(this.db.db, ids, { height: h, timeNs: timeOf(h) })).toEqual(want)
  }

  // reads at every past height equal what each block answered
  async checkHistory(): Promise<void> {
    for (const [h, want] of this.history)
      expect(await flagsFromVersions(this.db.db, [...want.keys()], { height: h, timeNs: timeOf(h) })).toEqual(
        // an entry that did not exist at h is absent from the read
        new Map([...want].filter(([, f]) => f !== undefined))
      )
  }
}

class Writer {
  constructor(
    private readonly trx: Trx,
    private readonly db: TestDb,
    private readonly m: Model,
    readonly height: number
  ) {}

  private put(def: EntityDef, id: number, fields: Fields) {
    return this.db.store.write(this.trx, def, id, this.height, fields)
  }

  async service(vs: number, corporation: number): Promise<void> {
    this.m.owner.set(vs, corporation)
    await this.put(VERIFIABLE_SERVICE, vs, blankRow(VERIFIABLE_SERVICE, { id: vs, corporation_id: corporation }))
  }
  async schema(id: number, ecosystem = 1): Promise<void> {
    await this.put(CREDENTIAL_SCHEMA, id, blankRow(CREDENTIAL_SCHEMA, { id, ecosystem_id: ecosystem }))
  }
  // creates or changes an entry
  async entry(id: number, set: Partial<EntryM> & { vs?: number; schema?: number; role?: string }): Promise<void> {
    const held = this.m.entries.get(id)
    const e: EntryM = held ?? {
      id,
      vs: 1,
      schema: 1,
      role: 'ISSUER',
      validator: null,
      from: null,
      until: null,
      state: 'PENDING',
      end: null,
    }
    Object.assign(e, set)
    this.m.entries.set(id, e)
    const fields: Fields = blankRow(ACCREDITATION, {
      id,
      schema_id: e.schema,
      role: e.role,
      vs_id: e.vs,
      effective_from: e.from,
      effective_until: e.until,
      validator_accreditation_id: e.validator,
      onboarding_state: e.state,
      deleted: e.end !== null,
      end_reason: e.end,
      deleted_height: e.end === null ? null : this.height,
      deleted_at: e.end === null ? null : timeOf(this.height),
    })
    if (!held) {
      await this.db.store.newEntry(this.trx, ACCREDITATION, String(id))
      await insertEntryClosure(this.trx, id, e.validator)
    }
    await this.put(ACCREDITATION, id, fields)
  }
  // the deposit of a key: excluded and a debt; `null` ends it
  async deposit(vs: number, schema: number, role: string, set: Partial<DepM> | null): Promise<void> {
    const k = `${vs}/${schema}/${role}`
    const held = this.m.ptd.get(k) ?? { excluded: false, debt: false }
    const next = set === null ? null : { ...held, ...set }
    if (next === null) this.m.ptd.delete(k)
    else this.m.ptd.set(k, next)
    const live = await this.trx('participation_trust_deposit_v')
      .where({ vs_id: String(vs), schema_id: String(schema), role })
      .whereNull('valid_to')
      .where('deleted', false)
      .first('entry_id')
    const id = live
      ? Number(live.entry_id)
      : Number(await this.db.store.newEntry(this.trx, PARTICIPATION_TRUST_DEPOSIT, k))
    await this.put(
      PARTICIPATION_TRUST_DEPOSIT,
      id,
      blankRow(PARTICIPATION_TRUST_DEPOSIT, {
        vs_id: vs,
        schema_id: schema,
        role,
        excluded: next?.excluded ?? false,
        unrepaid_slash: next?.debt ? '1' : '0',
        deleted: next === null,
        end_reason: next === null ? 'EMPTIED' : null,
      })
    )
  }
  async trust(corporation: number, set: Partial<DepM>): Promise<void> {
    const next = { ...(this.m.td.get(corporation) ?? { excluded: false, debt: false }), ...set }
    this.m.td.set(corporation, next)
    if (!(await this.trx('trust_deposit_v').where('entry_id', String(corporation)).first('entry_id')))
      await this.db.store.newEntry(this.trx, TRUST_DEPOSIT, String(corporation))
    await this.put(
      TRUST_DEPOSIT,
      corporation,
      blankRow(TRUST_DEPOSIT, {
        corporation_id: corporation,
        excluded: next.excluded,
        unrepaid_slash: next.debt ? '1' : '0',
      })
    )
  }
}

// vs 1..4 owned by corporations 10, 10, 20, 30; one schema
async function world(c: Chain): Promise<void> {
  await c.block(async (b) => {
    await b.schema(1)
    await b.service(1, 10)
    await b.service(2, 10)
    await b.service(3, 20)
    await b.service(4, 30)
  })
}

describe('S1-S3 the state table and the flags over the blocks', () => {
  test('a pending entry is PENDING, never BARRED, though its corporation is', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.trust(10, { excluded: true }))
    await c.block((b) => b.entry(1, { vs: 1 }))
    expect(c.history.get(3)?.get(1)?.accreditation_state).toBe('PENDING')
    expect(c.history.get(3)?.get(1)?.barred).toBe(true)
    await c.checkHistory()
  })

  test('FUTURE opens to ACTIVE by time alone, and an entry with an end leaves ACTIVE at it (EXPIRED for a pending renewal)', async () => {
    const c = new Chain(t)
    await world(c)
    // opens in 20 s, closes in 50 s, a renewal: it stays stored
    await c.block((b) => b.entry(1, { from: at(20), until: at(50), state: 'VALIDATED' }))
    await c.block((b) => b.entry(2, { vs: 2, from: at(20), until: at(50), state: 'PENDING' }))
    const states = new Set<string>()
    for (let i = 0; i < 12; i++) {
      await c.block()
      states.add(c.history.get(c.height)?.get(2)?.accreditation_state as string)
    }
    expect([...states].sort()).toEqual(['ACTIVE', 'EXPIRED', 'FUTURE'])
    await c.checkHistory()
  })

  test('S2 a barred entry past its end is EXPIRED, one before its start is BARRED, an open one is BARRED then ACTIVE again', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block(async (b) => {
      await b.entry(1, { from: at(-100), until: at(-50) })
      await b.entry(2, { vs: 2, from: at(500) })
      await b.entry(3, { vs: 3, from: at(-10) })
    })
    await c.block(async (b) => {
      await b.deposit(1, 1, 'ISSUER', { debt: true })
      await b.deposit(2, 1, 'ISSUER', { debt: true })
    })
    await c.block((b) => b.deposit(3, 1, 'ISSUER', { excluded: true }))
    const f = (h: number, id: number) => c.history.get(h)?.get(id)
    expect(f(3, 1)?.accreditation_state).toBe('EXPIRED')
    expect(f(3, 2)?.accreditation_state).toBe('BARRED')
    expect(f(4, 3)?.accreditation_state).toBe('BARRED')
    expect(f(2, 3)?.accreditation_state).toBe('ACTIVE')
    await c.block(async (b) => {
      await b.deposit(2, 1, 'ISSUER', { debt: false })
      await b.deposit(3, 1, 'ISSUER', { excluded: false })
    })
    expect(f(c.height, 2)?.accreditation_state).toBe('FUTURE')
    expect(f(c.height, 3)?.accreditation_state).toBe('ACTIVE')
    await c.checkHistory()
  })

  test('S3 a debt bars but does not stop recognition, an exclusion does both', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.entry(1, { from: at(-10) }))
    await c.block((b) => b.deposit(1, 1, 'ISSUER', { debt: true }))
    expect(c.history.get(c.height)?.get(1)).toMatchObject({ barred: true, recognized: true, active: false })
    await c.block((b) => b.deposit(1, 1, 'ISSUER', { excluded: true }))
    expect(c.history.get(c.height)?.get(1)).toMatchObject({ barred: true, recognized: false, active: false })
    await c.block((b) => b.trust(10, { excluded: true }))
    await c.block((b) => b.deposit(1, 1, 'ISSUER', null))
    expect(c.history.get(c.height)?.get(1)).toMatchObject({ barred: true, recognized: false })
    await c.block((b) => b.trust(10, { excluded: false }))
    expect(c.history.get(c.height)?.get(1)).toMatchObject({ barred: false, recognized: true, active: true })
  })

  test('S28 a renewal keeps its window and shows renewal_pending, its state follows the window', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.entry(1, { from: at(-10), state: 'VALIDATED' }))
    await c.block((b) => b.entry(1, { state: 'PENDING' }))
    expect(c.history.get(c.height)?.get(1)).toMatchObject({ renewal_pending: true, accreditation_state: 'ACTIVE' })
    await c.block((b) => b.entry(1, { state: 'VALIDATED' }))
    expect(c.history.get(c.height)?.get(1)?.renewal_pending).toBe(false)
  })

  test('A13 a deleted entry shows its end reason, never active or recognized or renewal pending, and still reads its keys', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.entry(1, { from: at(-10), state: 'PENDING' }))
    await c.block((b) => b.deposit(1, 1, 'ISSUER', { excluded: true }))
    for (const reason of ['REVOKED', 'SLASHED', 'WITHDRAWN', 'EXPIRED', 'GENESIS_REMOVED']) {
      await c.block((b) => b.entry(1, { end: reason }))
      expect(c.history.get(c.height)?.get(1)).toMatchObject({
        accreditation_state: reason,
        renewal_pending: false,
        active: false,
        recognized: false,
        barred: true,
      })
    }
  })
})

describe('S9 and S18 excluded_above', () => {
  async function tree(c: Chain): Promise<void> {
    await world(c)
    // 1 root (vs 1), 2 under 1 (vs 2), 3 under 2 (vs 3), 4 under 3 (vs 4), 5 under 2 (vs 4, another role)
    await c.block(async (b) => {
      await b.entry(1, { vs: 1, role: 'ECOSYSTEM', from: at(-10) })
      await b.entry(2, { vs: 2, role: 'ISSUER_GRANTOR', validator: 1, from: at(-10) })
      await b.entry(3, { vs: 3, role: 'ISSUER', validator: 2, from: at(-10) })
      await b.entry(4, { vs: 4, role: 'ISSUER', validator: 3, from: at(-10) })
      await b.entry(5, { vs: 4, role: 'VERIFIER', validator: 2, from: at(-10) })
    })
  }

  test('an excluded participation or corporation flags every entry below, not the entry itself', async () => {
    const c = new Chain(t)
    await tree(c)
    await c.block((b) => b.deposit(2, 1, 'ISSUER_GRANTOR', { excluded: true }))
    const f = c.history.get(c.height) as Map<number, AccreditationFlags>
    expect([...f].map(([id, x]) => [id, x.excluded_above])).toEqual([
      [1, false],
      [2, false],
      [3, true],
      [4, true],
      [5, true],
    ])
    await c.block((b) => b.trust(20, { excluded: true }))
    expect(
      [...(c.history.get(c.height) as Map<number, AccreditationFlags>)].map(([id, x]) => x.excluded_above)
    ).toEqual([false, false, true, true, true])
    await c.block((b) => b.deposit(2, 1, 'ISSUER_GRANTOR', { excluded: false }))
    await c.block((b) => b.trust(20, { excluded: false }))
    expect([...(c.history.get(c.height) as Map<number, AccreditationFlags>)].every(([, x]) => !x.excluded_above)).toBe(
      true
    )
    await c.checkHistory()
  })

  test('a deleted ancestor still contributes, and a new entry under an excluded ancestor takes the flag at creation', async () => {
    const c = new Chain(t)
    await tree(c)
    await c.block((b) => b.deposit(3, 1, 'ISSUER', { excluded: true }))
    await c.block((b) => b.entry(3, { end: 'REVOKED' }))
    expect(c.history.get(c.height)?.get(4)?.excluded_above).toBe(true)
    await c.block((b) => b.entry(6, { vs: 4, role: 'HOLDER', validator: 4, from: at(-1) }))
    expect(c.history.get(c.height)?.get(6)?.excluded_above).toBe(true)
    // the participation of the deleted ancestor ends with its deposit: nothing excludes any more
    await c.block((b) => b.deposit(3, 1, 'ISSUER', null))
    expect(c.history.get(c.height)?.get(6)?.excluded_above).toBe(false)
    await c.checkHistory()
  })

  test('an entry created in the same block as the exclusion of its ancestor is flagged', async () => {
    const c = new Chain(t)
    await tree(c)
    await c.block(async (b) => {
      await b.deposit(1, 1, 'ECOSYSTEM', { excluded: true })
      await b.entry(7, { vs: 3, role: 'ISSUER', validator: 4, from: at(-1) })
    })
    expect(c.history.get(c.height)?.get(7)?.excluded_above).toBe(true)
  })
})

describe('the shadow follows a random chain', () => {
  const rng = (seed: number) => {
    let s = seed
    return () => {
      s = (s * 1664525 + 1013904223) % 4294967296
      return s / 4294967296
    }
  }

  test('40 entries, 90 blocks of creations, windows, deposits, exclusions, debts and ends: shadow, versions and the walk agree at every block', async () => {
    const c = new Chain(t)
    const next = rng(11)
    const pick = <T>(xs: T[]): T => xs[Math.floor(next() * xs.length)]
    await c.block(async (b) => {
      await b.schema(1)
      for (let vs = 1; vs <= 8; vs++) await b.service(vs, 10 + (vs % 4))
    })
    const roles = ['ISSUER', 'VERIFIER', 'ISSUER_GRANTOR', 'HOLDER']
    let created = 0
    for (let step = 0; step < 90; step++) {
      await c.block(async (b) => {
        const ops = 1 + Math.floor(next() * 3)
        for (let i = 0; i < ops; i++) {
          const r = next()
          const live = [...c.m.entries.values()].filter((e) => e.end === null)
          if (r < 0.3 && created < 40) {
            const id = ++created
            const validator = created === 1 || next() < 0.1 ? null : pick([...c.m.entries.keys()])
            const from = pick([null, at(step * 6 - 30), at(step * 6 + 40)])
            await b.entry(id, {
              vs: 1 + Math.floor(next() * 8),
              role: validator === null ? 'ECOSYSTEM' : pick(roles),
              validator,
              from,
              until: from !== null && next() < 0.3 ? at(step * 6 + 20) : null,
              state: next() < 0.3 ? 'PENDING' : 'VALIDATED',
            })
          } else if (r < 0.4 && live.length > 0) {
            await b.entry(pick(live).id, { end: pick(['REVOKED', 'SLASHED', 'WITHDRAWN', 'EXPIRED']) })
          } else if (r < 0.55 && live.length > 0) {
            const e = pick(live)
            await b.entry(e.id, { until: next() < 0.5 ? null : at(step * 6 + Math.floor(next() * 60) - 10) })
          } else if (r < 0.62 && live.length > 0) {
            const e = pick(live)
            await b.entry(e.id, {
              state: e.state === 'PENDING' ? 'VALIDATED' : 'PENDING',
              from: e.from ?? at(step * 6),
            })
          } else if (r < 0.8 && c.m.entries.size > 0) {
            const e = pick([...c.m.entries.values()])
            const held = c.m.ptd.get(c.m.key(e))
            await b.deposit(
              e.vs,
              e.schema,
              e.role,
              held && next() < 0.2 ? null : { excluded: next() < 0.5, debt: next() < 0.3 }
            )
          } else {
            await b.trust(10 + Math.floor(next() * 4), { excluded: next() < 0.4, debt: next() < 0.3 })
          }
        }
      })
    }
    expect(created).toBe(40)
    await c.checkHistory()
    const shapes = new Set(
      [...(c.history.get(c.height) as Map<number, AccreditationFlags>).values()].map((f) => f.accreditation_state)
    )
    expect(shapes.size).toBeGreaterThan(3)
  })
})

describe('the read at a point', () => {
  test('S11 the last processed block is read from the shadow, any other block from the versions', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.entry(1, { from: at(-10) }))
    await c.block((b) => b.deposit(1, 1, 'ISSUER', { debt: true }))
    const head = c.height
    await t
      .db('indexer_state')
      .where('id', 1)
      .update({ processed_height: String(head), processed_time_ns: timeOf(head).toString() })
    // corrupt the shadow: only a head read can see it
    await t.db('accreditation_shadow').where('entry_id', '1').update({ shadow_state: 'FUTURE' })
    expect(
      (await accreditationFlagsAt(t.db, [1], { height: head, timeNs: timeOf(head) })).get(1)?.accreditation_state
    ).toBe('FUTURE')
    expect(
      (await accreditationFlagsAt(t.db, [1], { height: head - 1, timeNs: timeOf(head - 1) })).get(1)
        ?.accreditation_state
    ).toBe('ACTIVE')
    expect(
      (await accreditationFlagsAt(t.db, [1], { height: head, timeNs: timeOf(head) + 3n * SEC })).get(1)
        ?.accreditation_state
    ).toBe('BARRED')
  })

  test('an entry the shadow lacks is read from the versions, an entry that does not exist is absent', async () => {
    const c = new Chain(t)
    await world(c)
    await c.block((b) => b.entry(1, { from: at(-10) }))
    const head = c.height
    await t
      .db('indexer_state')
      .where('id', 1)
      .update({ processed_height: String(head), processed_time_ns: timeOf(head).toString() })
    await t.db('accreditation_shadow').where('entry_id', '1').delete()
    const read = await accreditationFlagsAt(t.db, [1, 99], { height: head, timeNs: timeOf(head) })
    expect([...read.keys()]).toEqual([1])
    expect(read.get(1)?.accreditation_state).toBe('ACTIVE')
    expect((await accreditationFlagsAt(t.db, [], { height: head, timeNs: timeOf(head) })).size).toBe(0)
  })

  test('S6 the time is read in whole seconds: a start in the next second is FUTURE at T plus 900 ms', async () => {
    const c = new Chain(t)
    await world(c)
    const h = c.height
    await c.block((b) => b.entry(1, { from: whole(timeOf(h + 1)) + SEC }))
    expect(c.history.get(c.height)?.get(1)?.accreditation_state).toBe('FUTURE')
    await c.block()
    expect(c.history.get(c.height)?.get(1)?.accreditation_state).toBe('ACTIVE')
  })
})

describe('creation_path', () => {
  const item = (id: number, key: string, eventType: string | null, origin = 'TX') => ({
    id,
    height: 1,
    time_ns: '1',
    origin,
    entity_type: 'ACCREDITATION',
    entity_key: key,
    event_type: eventType,
  })

  test('A5 the creating event decides, a seeded entry takes the rule of its role and the modes of its schema', async () => {
    const c = new Chain(t)
    await world(c)
    await t.db('credential_schema_v').where('entry_id', '1').update({
      issuer_onboarding_mode: 'ISSUER_ONBOARDING_MODE_OPEN',
      verifier_onboarding_mode: 'VERIFIER_ONBOARDING_MODE_CREDENTIAL',
    })
    await c.block(async (b) => {
      await b.entry(1, { role: 'ECOSYSTEM', from: at(-1) })
      await b.entry(2, { vs: 2, role: 'ISSUER', validator: 1, from: at(-1) })
      await b.entry(3, { vs: 3, role: 'ISSUER', validator: 1, from: at(-1) })
      await b.entry(4, { vs: 3, role: 'VERIFIER', validator: 1, from: at(-1) })
      await b.entry(5, { vs: 4, role: 'VERIFIER_GRANTOR', validator: 1, from: at(-1) })
      await b.entry(6, { vs: 4, role: 'HOLDER', validator: 5, from: at(-1) })
      await b.entry(7, { vs: 4, role: 'ECOSYSTEM', validator: 1, from: at(-1) })
    })
    await t
      .db('activity_items')
      .insert([
        item(1, '2', 'start_onboarding'),
        item(2, '2', 'validate_onboarding'),
        item(3, '3', 'self_create_accreditation'),
        item(4, '4', null, 'GENESIS'),
        item(5, '1', 'create_root_accreditation'),
        item(6, '5', null, 'GENESIS'),
        item(7, '6', null, 'GENESIS'),
        item(8, '7', null, 'GENESIS'),
      ])
    const paths = await creationPathsOf(t.db, [1, 2, 3, 4, 5, 6, 7, 99], c.height)
    expect([...paths]).toEqual([
      [1, 'ROOT'],
      [2, 'ONBOARDING'],
      [3, 'SELF_CREATED'],
      [4, 'SELF_CREATED'],
      [5, 'ONBOARDING'],
      [6, 'ONBOARDING'],
      [7, 'ONBOARDING'],
    ])
  })

  test('the genesis rule, by role and mode', () => {
    const open = 'ISSUER_ONBOARDING_MODE_OPEN'
    const grantor = 'ISSUER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS'
    expect(genesisCreationPath('ECOSYSTEM', false, open, '')).toBe('ROOT')
    expect(genesisCreationPath('ECOSYSTEM', true, open, '')).toBe('ONBOARDING')
    expect(genesisCreationPath('ISSUER', true, open, '')).toBe('SELF_CREATED')
    expect(genesisCreationPath('ISSUER', true, grantor, '')).toBe('ONBOARDING')
    expect(genesisCreationPath('VERIFIER', true, grantor, 'VERIFIER_ONBOARDING_MODE_OPEN')).toBe('SELF_CREATED')
    expect(genesisCreationPath('VERIFIER', true, grantor, 'VERIFIER_ONBOARDING_MODE_CREDENTIAL')).toBe('SELF_CREATED')
    expect(genesisCreationPath('VERIFIER', true, open, 'VERIFIER_ONBOARDING_MODE_GRANTOR_ONBOARDING_PROCESS')).toBe(
      'ONBOARDING'
    )
    for (const role of ['ISSUER_GRANTOR', 'VERIFIER_GRANTOR', 'HOLDER'])
      expect(genesisCreationPath(role, true, open, 'VERIFIER_ONBOARDING_MODE_OPEN')).toBe('ONBOARDING')
  })
})

describe('the scale of one flip', () => {
  const N = 10_000

  test('a corporation that owns 10,000 entries in a tree of depth 9 is excluded and lifted in one statement each, and every flag follows', async () => {
    const c = new Chain(t)
    await c.block(async (b) => {
      await b.schema(1)
      for (let vs = 1; vs <= 50; vs++) await b.service(vs, 10)
      await b.service(51, 20)
      await b.entry(1, { vs: 51, role: 'ECOSYSTEM', from: at(-10) })
    })
    // the other entries are copies of the root, as a genesis seeds them: bulk rows, not one write each
    const { rows: columns } = await t.db.raw(
      `SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'accreditation_v' ORDER BY ordinal_position`
    )
    const names = (columns as { column_name: string }[]).map((r) => r.column_name)
    const pick = (n: string): string => {
      if (n === 'entry_id' || n === 'id') return 'g'
      if (n === 'valid_from') return '3'
      if (n === 'vs_id') return '(1 + g % 50)'
      if (n === 'role') return `'ISSUER'`
      if (n === 'validator_accreditation_id') return '((g - 2) / 3 + 1)'
      return `a.${n}`
    }
    await t.db.transaction(async (trx) => {
      await trx.raw(
        `INSERT INTO accreditation_v (${names.join(', ')})
         SELECT ${names.map(pick).join(', ')} FROM generate_series(2, ${N}) AS g, accreditation_v a WHERE a.entry_id = 1`
      )
      await trx.raw(
        `INSERT INTO accreditation_ancestors (entry_id, ancestor_id, depth)
         WITH RECURSIVE w(entry_id, ancestor_id, depth) AS (
           SELECT g, (g - 2) / 3 + 1, 1 FROM generate_series(2, ${N}) AS g
           UNION ALL
           SELECT w.entry_id, CASE WHEN w.ancestor_id = 1 THEN NULL ELSE (w.ancestor_id - 2) / 3 + 1 END, w.depth + 1
           FROM w WHERE w.ancestor_id > 1
         ) SELECT entry_id, ancestor_id, depth FROM w WHERE ancestor_id IS NOT NULL`
      )
    })
    const depth = (await t.db('accreditation_ancestors').max('depth as d').first()) as { d: number }
    expect(depth.d).toBeGreaterThanOrEqual(8)
    const sync = async (height: number, write: (b: Writer) => Promise<void> | void = () => undefined) => {
      const started = Date.now()
      await t.db.transaction(async (trx) => {
        await write(new Writer(trx, t, c.m, height))
        await syncShadow(trx, { height, timeNs: timeOf(height), afterNs: timeOf(height - 1) })
      })
      return Date.now() - started
    }
    const count = async (column: string): Promise<number> =>
      Number(((await t.db('accreditation_shadow').where(column, true).count('* as n').first()) as { n: string }).n)
    const seeded = await sync(3)
    expect(await t.db('accreditation_shadow').count('* as n').first()).toEqual({ n: String(N) })
    expect(await count('shadow_active')).toBe(N)
    expect(await count('shadow_excluded_above')).toBe(0)
    const excluded = await sync(4, async (b) => b.trust(10, { excluded: true }))
    expect(await count('shadow_barred')).toBe(N - 1)
    expect(await count('shadow_recognized')).toBe(1)
    // every entry but the root has an ancestor of the corporation, except the three children of the root's own tree whose
    // ancestors are only the root (owned by corporation 20)
    expect(await count('shadow_excluded_above')).toBe(N - 1 - 3)
    const lifted = await sync(5, async (b) => b.trust(10, { excluded: false }))
    expect(await count('shadow_barred')).toBe(0)
    expect(await count('shadow_recognized')).toBe(N)
    expect(await count('shadow_excluded_above')).toBe(0)
    process.stdout.write(`10,000 entries: seed ${seeded} ms, exclude ${excluded} ms, lift ${lifted} ms\n`)
  }, 120_000)
})
