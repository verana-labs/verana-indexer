// The fetches that are a source of `presentations` on an Ecosystem DID: only those that change a stored VTJSC record
// naming a schema of one of its ecosystems, whoever's material they read (spec: Resolver Change Stream, channel table).
// The real recorder over the seeded tables; the stored envelopes are read back and recomputed from the stored rows.
import knexFactory, { type Knex } from 'knex'
import type { Trx } from '../../../src/core/types'
import { getConfigForEnv } from '../../../src/knexfile'
import { openState } from '../../../src/resolver/state'
import { readRecord, recordBlock, sqlView } from '../../../src/resolver/stream'
import { worldDbName } from '../../helper/world_seed'
import { type Snapshot, type State, startWorldApi } from './_contract'
import { addSchema, baseline, DID, mkEvaluation, mkService, snapshot, T, timeline, vtj, withProbe } from './_world'

jest.setTimeout(120_000)

const ECS8 = 'did:web:ecs8.test'
const MOVE: Snapshot['events'][number] = {
  module: 'ec',
  type: 'update_ecosystem',
  txHash: '00'.repeat(32),
  attrs: { ecosystem_id: '1' },
}

const before = (): State => {
  const s = baseline()
  s.services.push(mkService('8', '1', ECS8))
  return s
}

// ecosystem 1 moves from entry 1 to entry 8 at block 100, its window open until T(200); none when `until` is null
const moved = (until: number | null): State => {
  const s = before()
  s.ecosystems[0].vsId = '8'
  s.ecosystems[0].vsHistory = [
    { vsId: '1', fromHeight: 5, untilHeight: 100, transitionUntil: until === null ? null : T(until) },
    { vsId: '8', fromHeight: 100, untilHeight: null, transitionUntil: null },
  ]
  return s
}

interface Stored {
  did: string
  vsId: string
  channels: string[]
  triggers: string[]
}

// The pairs of block 100 as stored, and as recomputed from the stored rows of blocks 99 and 100
async function block(tag: string, prev: State, cur: State, events: Snapshot['events'], fetches: string[]) {
  const api = await startWorldApi(
    timeline([snapshot(99, prev), snapshot(100, cur, events, fetches)], { head: 100 }),
    tag
  )
  const base = getConfigForEnv('test')
  const db: Knex = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: worldDbName(tag) },
    pool: { min: 0, max: 2 },
  })
  try {
    const shape = (pairs: Awaited<ReturnType<typeof readRecord>>['pairs']): Stored[] =>
      pairs.map((p) => ({
        did: p.did,
        vsId: p.vsId,
        channels: Object.keys(p.bits).sort(),
        triggers: p.triggers.map((t) =>
          t.kind === 'FETCH' ? `FETCH ${t.did} [${t.bits.sort()}]` : `${t.kind} ${t.event?.type} [${t.bits.sort()}]`
        ),
      }))
    const stored = shape((await readRecord(db, 100)).pairs)
    const trx = db as unknown as Trx
    const previous = await openState(trx, 99)
    const current = await openState(trx, 100, { beyondProcessed: true })
    const replayed = await recordBlock(
      sqlView(trx, previous.point, previous.context),
      sqlView(trx, current.point, current.context),
      { events, fetches }
    )
    return { stored, replayed: shape(replayed.pairs) }
  } finally {
    await db.destroy()
    await api.close()
  }
}

const pairOf = (list: Stored[], did: string, vsId: string): Stored | undefined =>
  list.find((p) => p.did === did && p.vsId === vsId)

describe('the fetches that are a source of presentations on an Ecosystem DID', () => {
  it('only the fetch whose material references the record that changed', async () => {
    const cur = withProbe()
    vtj(cur, '3').digestSri = 'sha384-changed'
    const out = await block('fs_one', withProbe(), cur, [], [DID.a, DID.c])
    const ecs = pairOf(out.stored, DID.ecs, '1')
    expect(ecs?.channels).toEqual(['presentations'])
    expect(ecs?.triggers).toEqual([`FETCH ${DID.c} [presentations]`])
    expect(out.replayed).toEqual(out.stored)
  })

  it('no fetch of a DID that does not reference the record: nothing is a source', async () => {
    const cur = withProbe()
    vtj(cur, '3').digestSri = 'sha384-changed'
    const out = await block('fs_none', withProbe(), cur, [], [DID.a])
    expect(pairOf(out.stored, DID.ecs, '1')).toBeUndefined()
    expect(out.replayed).toEqual(out.stored)
  })

  it('every fetch that reads the record that changed', async () => {
    const cur = before()
    vtj(cur, '1').digestSri = 'sha384-changed'
    const out = await block('fs_all', before(), cur, [], [DID.a, DID.b, DID.c])
    expect(pairOf(out.stored, DID.ecs, '1')?.triggers).toEqual([
      `FETCH ${DID.a} [presentations]`,
      `FETCH ${DID.b} [presentations]`,
      `FETCH ${DID.c} [presentations]`,
    ])
    expect(out.replayed).toEqual(out.stored)
  })

  it('the fetch of the Ecosystem DID a record names only after the change reads nothing of it', async () => {
    const two = (): State => {
      const s = before()
      const vsHistory = [{ vsId: '8', fromHeight: 5, untilHeight: null, transitionUntil: null }]
      s.ecosystems.push({ ...structuredClone(s.ecosystems[0]), id: '2', vsId: '8', vsHistory })
      addSchema(s, '6', { ecosystemId: '2' })
      s.evaluations.push(mkEvaluation(ECS8, []))
      return s
    }
    const cur = two()
    // the record now names a schema of ecosystem 2 and is signed by its DID
    const signed = JSON.parse(JSON.stringify(vtj(cur, '1')).replaceAll(DID.ecs, ECS8))
    Object.assign(vtj(cur, '1'), signed, { vprRef: vtj(cur, '6').vprRef })
    const out = await block('fs_other', two(), cur, [], [DID.a, ECS8])
    expect(pairOf(out.stored, DID.ecs, '1')?.triggers).toEqual([`FETCH ${DID.a} [presentations]`])
    // its own fetch reads its own presentations
    expect(pairOf(out.stored, ECS8, '8')?.triggers).toEqual([
      `FETCH ${DID.a} [presentations]`,
      `FETCH ${ECS8} [presentations]`,
    ])
    expect(out.replayed).toEqual(out.stored)
  })

  it.each([
    ['with a window', 200],
    ['without a window', null],
  ])('a move of the ecosystem with the fetch it causes %s: ecosystems of the former Ecosystem DID, not presentations', async (_label, until) => {
    const out = await block(`fs_move_${until}`, before(), moved(until), [MOVE], [ECS8])
    const former = pairOf(out.stored, DID.ecs, '1')
    expect(former?.channels).toEqual(['ecosystems'])
    expect(former?.triggers).toEqual(['EVENT update_ecosystem [ecosystems]'])
    expect(pairOf(out.stored, ECS8, '8')?.channels).toContain('ecosystems')
    expect(out.replayed).toEqual(out.stored)
  })

  it('a move with a record that changed at the block: presentations of the former Ecosystem DID, from the fetches that read it', async () => {
    const cur = moved(200)
    vtj(cur, '1').digestSri = 'sha384-changed'
    const out = await block('fs_move_record', before(), cur, [MOVE], [DID.a, ECS8])
    const former = pairOf(out.stored, DID.ecs, '1')
    expect(former?.channels).toEqual(['ecosystems', 'presentations'])
    expect(former?.triggers).toEqual([
      'EVENT update_ecosystem [ecosystems]',
      `FETCH ${DID.a} [presentations]`,
      `FETCH ${ECS8} [presentations]`,
    ])
    expect(out.replayed).toEqual(out.stored)
  })

  it('the fetch of the new Ecosystem DID that re-reads a record: presentations of the former one', async () => {
    const cur = moved(200)
    vtj(cur, '4').digestSri = 'sha384-changed'
    const out = await block('fs_move_reread', before(), cur, [MOVE], [ECS8])
    const former = pairOf(out.stored, DID.ecs, '1')
    expect(former?.channels).toEqual(['ecosystems', 'presentations'])
    expect(former?.triggers).toEqual(['EVENT update_ecosystem [ecosystems]', `FETCH ${ECS8} [presentations]`])
    expect(out.replayed).toEqual(out.stored)
  })
})
