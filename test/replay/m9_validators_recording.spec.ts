import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../src/knexfile'
import { syncRecording } from '../helper/api_harness'
import { M9_DIR } from '../helper/recordings'

const FILE = `${M9_DIR}/validators.jsonl.gz`
const NAME = `${(getConfigForEnv('test').connection as { database: string }).database}_m1b_m9_validators`

// Live recording of three seated validators that are jailed by x/slashing at BeginBlock and unjailed by group proposals
describe('validator jailing from slash events and MsgUnjail', () => {
  let db: Knex

  beforeAll(async () => {
    await syncRecording(NAME, FILE)
    const base = getConfigForEnv('test')
    db = knexFactory({
      ...base,
      connection: { ...(base.connection as object), database: NAME },
      pool: { min: 0, max: 2 },
    })
  }, 600_000)

  afterAll(async () => {
    await db.destroy()
  })

  const history = async (entry: number): Promise<string[]> =>
    (
      (await db('validator_seat_v')
        .where({ entry_id: entry })
        .orderBy('valid_from')
        .select('status', 'jailed', 'valid_from')) as { status: string; jailed: boolean; valid_from: string }[]
    ).map((r) => `${r.valid_from} ${r.status} ${r.jailed}`)

  test('a slash event jails the validator of its consensus address, an unjail clears it', async () => {
    expect(await history(5)).toEqual([
      '12913 SEATED false',
      '12970 SEATED true',
      '13050 SEATED false',
      '13175 UNBONDING false',
      '13230 UNBONDED false',
    ])
    expect(await history(4)).toEqual([
      '12855 SEATED false',
      '13073 SEATED true',
      '13109 SEATED false',
      '13189 UNBONDING false',
      '13248 UNBONDED false',
    ])
  })

  test('a validator jailed and then removed keeps the jail', async () => {
    const rows = await history(3)
    expect(rows.slice(-3)).toEqual(['13133 SEATED true', '13144 UNBONDING true', '13189 UNBONDED true'])
  })

  test('the activity rows carry the origin of the slash and of the unjail', async () => {
    const rows = (await db('activity_items')
      .where({ entity_type: 'VALIDATOR' })
      .whereRaw(`jsonb_exists(changes, 'jailed') AND NOT jsonb_exists(changes, 'status')`)
      .orderBy('height')
      .select('height', 'origin', 'event_module', 'event_type', 'changes')) as {
      height: string
      origin: string
      event_module: string | null
      event_type: string | null
      changes: { jailed: boolean }
    }[]
    expect(rows.map((r) => [r.height, r.origin, r.event_module, r.event_type, r.changes.jailed])).toEqual([
      ['12970', 'END_BLOCK', 'slashing', 'slash', true],
      ['13050', 'PROPOSAL', null, null, false],
      ['13073', 'END_BLOCK', 'slashing', 'slash', true],
      ['13109', 'PROPOSAL', null, null, false],
      ['13133', 'END_BLOCK', 'slashing', 'slash', true],
    ])
  })
})
