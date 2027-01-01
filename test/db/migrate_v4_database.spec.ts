import { spawnSync } from 'node:child_process'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { afterAll, beforeAll, describe, expect, test } from '@jest/globals'
import knexFactory, { type Knex } from 'knex'
import { buildTestConnection } from '../../src/knexfile'

const connection = buildTestConnection()
const database = `${connection.database}_v4guard`
const client = (name: string): Knex =>
  knexFactory({ client: 'pg', connection: { ...connection, database: name }, pool: { min: 0, max: 1 } })

function migrate() {
  const tsx = pathToFileURL(require.resolve('tsx')).href
  return spawnSync(process.execPath, ['--import', tsx, path.resolve('src/scripts/migrate-if-needed.ts')], {
    encoding: 'utf8',
    env: {
      ...process.env,
      NODE_ENV: 'development',
      NODE_OPTIONS: '',
      POSTGRES_HOST: String(connection.host),
      POSTGRES_PORT: String(connection.port),
      POSTGRES_USER: String(connection.user),
      POSTGRES_PASSWORD: String(connection.password),
      POSTGRES_DB: database,
    },
  })
}

describe('migration of an existing database', () => {
  const admin = client('postgres')
  let db: Knex

  const recreate = async () => {
    await db?.destroy()
    await admin.raw('DROP DATABASE IF EXISTS ??', [database])
    await admin.raw('CREATE DATABASE ??', [database])
    db = client(database)
  }
  const tables = async () =>
    (await db('information_schema.tables').where('table_schema', 'public').orderBy('table_name')).map(
      (row) => row.table_name
    )

  beforeAll(recreate)
  afterAll(async () => {
    await db.destroy()
    await admin.raw('DROP DATABASE IF EXISTS ??', [database])
    await admin.destroy()
  })

  test('a v4 database stops with its cause and stays as it was', async () => {
    await db.schema.createTable('knex_migrations', (t) => {
      t.increments('id')
      t.string('name')
      t.integer('batch')
      t.timestamp('migration_time')
    })
    await db('knex_migrations').insert({ name: '20230301021633_init_horoscope_layer_1_model.js', batch: 1 })

    const run = migrate()

    expect(run.status).toBe(1)
    expect(run.stderr).toContain('this database holds a v4 indexer, and v5 starts from an empty one')
    expect(await tables()).toEqual(['knex_migrations'])
    expect(await db('knex_migrations').pluck('name')).toEqual(['20230301021633_init_horoscope_layer_1_model.js'])
  }, 120_000)

  test('unrelated tables are migrated around, and a second run applies nothing', async () => {
    await recreate()
    await db.schema.createTable('unrelated', (t) => t.integer('id'))

    const first = migrate()
    expect(first.status).toBe(0)
    expect(first.stdout).toMatch(/Migrations: batch 1, [1-9]\d* applied\./)

    const second = migrate()
    expect(second.status).toBe(0)
    expect(second.stdout).toContain(' 0 applied.')
    expect(await tables()).toContain('unrelated')
  }, 120_000)
})
