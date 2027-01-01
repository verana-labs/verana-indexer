import { existsSync } from 'node:fs'
import * as dotenv from 'dotenv'
import knex, { Knex } from 'knex'
import { loadEnvFiles } from '../common/utils/loadEnv'
import { assertMigrationNames, listMigrationFiles } from '../common/utils/migrations'
import { LAYOUT_HINT } from '../core/registry'
import { getConfigForEnv, migrationLayout } from '../knexfile'

loadEnvFiles()
dotenv.config()

// the first migration of every v4 database
const V4_MIGRATION = '20230301021633_init_horoscope_layer_1_model'

async function assertNotV4(db: Knex): Promise<void> {
  if (!(await db.schema.hasTable('knex_migrations'))) return
  const v4 = await db('knex_migrations')
    .whereIn('name', [`${V4_MIGRATION}.js`, `${V4_MIGRATION}.ts`])
    .first()
  if (v4) {
    throw new Error(
      'this database holds a v4 indexer, and v5 starts from an empty one; nothing was changed (see "Upgrading from v4" in charts/README.md)'
    )
  }
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

async function waitForDatabase(config: Knex.Config, maxRetries = 30, delayMs = 2000): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    const probe = knex({
      client: config.client,
      connection: config.connection,
      pool: { min: 0, max: 1, acquireTimeoutMillis: 10000, createTimeoutMillis: 10000 },
    })
    try {
      await probe.raw('SELECT 1')
      return
    } catch (error: any) {
      if (attempt >= maxRetries) throw new Error(`Database not ready after ${maxRetries} attempts: ${error?.message}`)
      console.log(`Waiting for database... (attempt ${attempt}/${maxRetries})`)
      await sleep(delayMs)
    } finally {
      await probe.destroy().catch(() => undefined)
    }
  }
}

;(async function runMigrations(): Promise<void> {
  process.env.NODE_ENV = process.env.NODE_ENV || 'production'
  process.env.MIGRATION_MODE = 'lightweight'

  const config = getConfigForEnv()
  const directory = (config.migrations as { directory?: string } | undefined)?.directory ?? ''
  if (!existsSync(directory)) throw new Error(`no migrations in ${directory}: ${LAYOUT_HINT}`)

  assertMigrationNames(
    listMigrationFiles(migrationLayout.directory, migrationLayout.extension),
    migrationLayout.extension
  )

  await waitForDatabase(config)
  const db = knex(config)
  try {
    await assertNotV4(db)
    const [batch, applied] = await db.migrate.latest()
    console.log(`Migrations: batch ${batch}, ${applied.length} applied.`)
  } finally {
    await db.destroy().catch(() => undefined)
  }
})().catch((error) => {
  console.error('Migration failed:', error)
  process.exit(1)
})
