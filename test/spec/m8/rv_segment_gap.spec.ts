// biome-ignore-all lint/suspicious/noExplicitAny: probe
import knexFactory from 'knex'
import { getConfigForEnv } from '../../../src/knexfile'
import { worldDbName } from '../../helper/world_seed'
import { startWorldApi } from './_contract'
import { CHANGES, get } from './_http'
import { timelineUpTo } from './_scenario'
import { DID } from './_world'

jest.setTimeout(180_000)

// The first block of a segment that starts above the last block of the one before: block 92 is not indexed
it('List Changes with a selector over the first block of a segment that follows a gap', async () => {
  const api = await startWorldApi(timelineUpTo(3), 'segment_gap')
  const base = getConfigForEnv('test')
  const db = knexFactory({
    ...base,
    connection: { ...(base.connection as object), database: worldDbName('segment_gap') },
  })
  try {
    const first = await db('segments').first('*')
    await db('segments').where('seq', first.seq).update({ last_height: '91' })
    await db('segments').insert({
      ...first,
      seq: Number(first.seq) + 1,
      kind: 'EXPORTED',
      initial_height: '93',
      last_height: null,
    })
    await db('blocks').where('height', '92').delete()
    await db('blocks')
      .where('height', '93')
      .update({ segment: Number(first.seq) + 1 })
    const res = await get(api, `${CHANGES}?fromBlock=93&dids=${DID.a}&channels=trust`)
    expect({ status: res.status, blocks: res.json?.blocks?.map((b: any) => b.block) }).toEqual({
      status: 200,
      blocks: ['93'],
    })
  } finally {
    await db.destroy()
    await api.close()
  }
})
