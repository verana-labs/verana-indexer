import knexFactory from 'knex'
import { Applier } from '../../../../src/core/apply/applier'
import { getConfigForEnv } from '../../../../src/knexfile'
import { decode } from '../../../fixtures/core/apply/blocks'
import { fxRegistry } from './helpers'
import { killSource } from './kill_script'

// The applier in its own process: it stops forever in phase 2 of the first block with resolver work
const schema = process.argv[2]
const db = knexFactory({ ...getConfigForEnv('test'), searchPath: [schema], pool: { min: 0, max: 4 } })
const applier = new Applier({
  db,
  registry: fxRegistry(),
  source: killSource(),
  decode,
  partitionStep: 1000,
  commitBlocks: 2,
  phase2: {
    prepare: async () => undefined,
    commit: async (_trx, height) => {
      process.stdout.write(`PHASE2 ${height}\n`)
      await new Promise<void>(() => undefined)
    },
  },
})
await applier.run()
process.stdout.write('DONE\n')
await db.destroy()
