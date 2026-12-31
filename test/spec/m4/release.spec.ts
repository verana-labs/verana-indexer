// The read snapshot of a list is closed before the node answers, so a slow node holds no database connection
import type { IncomingMessage, ServerResponse } from 'node:http'
import { afterAll, beforeAll, describe, expect, it, jest } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { getConfigForEnv } from '../../../src/knexfile'
import { get } from '../m1b/_http'
import { DeFakeNode } from './_fake_node'
import { type Api, dbName, startApi, syncRecording } from './_harness'
import { NodeAnswers } from './_proxy'
import { DATASETS } from './_recording'
import { worldOf } from './_worlds'

jest.setTimeout(300_000)

class GatedNode extends DeFakeNode {
  gate: Promise<void> = Promise.resolve()
  asked = 0
  protected override handle(req: IncomingMessage, res: ServerResponse): void {
    this.asked += 1
    void this.gate.then(() => super.handle(req, res))
  }
}

const open = async (db: Knex): Promise<number> =>
  Number(
    (
      await db.raw(
        `SELECT count(*) AS n FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'`
      )
    ).rows[0].n
  )

describe('a list waiting for the node holds no transaction', () => {
  const ds = DATASETS.find((d) => d.name === 'm4')!
  const name = dbName('release')
  let node: GatedNode
  let api: Api
  let db: Knex

  beforeAll(async () => {
    for (const f of ds.files) await syncRecording(name, f)
    node = new GatedNode(worldOf(ds))
    await node.start()
    node.proxy = new NodeAnswers(worldOf(ds))
    api = await startApi(name, { proxy: node })
    const base = getConfigForEnv('test')
    db = knexFactory({
      ...base,
      connection: { ...(base.connection as object), database: name },
      pool: { min: 0, max: 2 },
    })
  })
  afterAll(async () => {
    await db?.destroy()
    await api?.close()
    await node?.stop()
  })

  it.each([
    ['DE-QRY-1', '/v5/delegation/delegate-authorizations'],
    ['DE-QRY-3', '/v5/delegation/fee-grants'],
    ['DE-QRY-5', '/v5/delegation/sponsorships'],
  ])('%s asks the node with the snapshot already closed', async (_id, path) => {
    let open_: () => void = () => undefined
    node.gate = new Promise((resolve) => {
      open_ = resolve
    })
    node.asked = 0
    const pending = get(api, path, {})
    while (node.asked === 0) await new Promise((r) => setTimeout(r, 5))
    // the node stays held: the snapshot must still close
    let n = await open(db)
    for (let i = 0; n > 0 && i < 200; i++) {
      await new Promise((r) => setTimeout(r, 10))
      n = await open(db)
    }
    expect(n).toBe(0)
    open_()
    const res = await pending
    expect(res.status).toBe(200)
  })
})
