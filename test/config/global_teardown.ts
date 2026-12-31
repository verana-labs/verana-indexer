import knexFactory from 'knex'
import knex from '../../src/common/utils/db_connection'
import { getConfigForEnv } from '../../src/knexfile'

type Connection = { database?: string; password?: string }

// The spec suite gives each scenario a database named <test database>_m1b_<tag>
async function dropScenarioDatabases(): Promise<void> {
  const base = getConfigForEnv('test')
  const connection = base.connection as Connection
  const prefix = `${connection.database}_m1b_`
  // knex hides the password from spreads of the shared config, so it is copied by name
  const admin = knexFactory({
    client: base.client,
    connection: { ...connection, password: connection.password, database: 'postgres' },
    pool: { min: 0, max: 1 },
  })
  try {
    const rows = (
      await admin.raw('SELECT datname FROM pg_database WHERE left(datname, ?) = ?', [prefix.length, prefix])
    ).rows as { datname: string }[]
    for (const { datname } of rows) await admin.raw('DROP DATABASE IF EXISTS ?? WITH (FORCE)', [datname])
  } finally {
    await admin.destroy()
  }
}

export default async function tearDown(_globalConfig: unknown, _projectConfig: unknown) {
  await dropScenarioDatabases()
  knex.destroy()
}
